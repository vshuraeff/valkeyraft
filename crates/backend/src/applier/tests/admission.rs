use valkeyraft_cmd::{
    BlockCmd, Route, ScriptCmd,
    acl::acl_write,
    admission_fixtures::{
        arguments, historical_helpers, option_forms, registered, registered_native,
        spop_with_candidates,
    },
    blocking, normalize, route, route_queued,
};
use valkeyraft_proto::{ACL_LOG_KEY, Boundary, EntryId, Mode};

use super::*;

fn entry(kind: EntryKind, db: u8, commands: &[Vec<Bytes>]) -> Entry {
    let mut entry = Entry {
        id: EntryId {
            origin: 0,
            incarnation: 1,
            seq: 0,
        },
        ts_ms: 1000,
        seed: 1,
        db,
        kind,
        mode: Mode::Quorum,
        keys: Vec::new(),
        cmds: Vec::new(),
        boundaries: Vec::new(),
        watch: Vec::new(),
        touches: Vec::new(),
    };
    for (i, argv) in commands.iter().enumerate() {
        let normalized = normalize(argv, entry.ts_ms, entry.seed + i as u64, db)
            .unwrap_or_else(|_| panic!("could not normalize fixture for {:?}", argv.first()));
        if !entry.cmds.is_empty() && !normalized.keys.is_empty() {
            entry.boundaries.push(Boundary {
                at: u32::try_from(entry.cmds.len()).unwrap(),
                keys: normalized.keys.clone(),
            });
        }
        entry.keys.extend(normalized.keys);
        entry.cmds.extend(normalized.cmds);
        entry.touches.extend(normalized.touches);
    }
    entry.keys.sort_unstable();
    entry.keys.dedup();
    entry
}

fn approved_shapes(entry: &Entry) -> bool {
    entry.cmds.iter().all(|argv| {
        registered_native(argv)
            || matches!(unused_reply(argv), UnusedReply::Helper(_))
            // the planner validates SELECT as part of an entire generated FLUSHALL expansion.
            || argv.first().is_some_and(|name| name.as_ref() == b"SELECT")
    })
}

fn silent(entry: &Entry, name: &str) {
    assert!(approved_shapes(entry), "{name} emitted an unaudited shape");
    assert!(
        SilentPlan::new(entry, None, entry.ts_ms, "admission", true, true, None).is_ok(),
        "{name} has no silent apply plan",
    );
}

fn native_acl(entry: Entry, name: &str) {
    let value = Value::Entry(entry.into());
    let item = ApplyItem {
        slot: 1,
        value: &value,
        reply_resp3: None,
        watch_aborted: false,
        mark: None,
    };
    assert!(!needs_silence(&item), "{name} must use the native verifier");
    let Value::Entry(entry) = &value else {
        unreachable!();
    };
    let [mutation, select, append, restore] = entry.cmds.as_slice() else {
        panic!("{name} must emit the mutation followed by its log sequence");
    };
    assert!(
        acl_write(mutation),
        "{name} must emit a recognized ACL write"
    );
    assert_eq!(
        select.as_slice(),
        [b"SELECT".as_slice(), STATE_DB.to_string().as_bytes()]
    );
    assert_eq!(
        restore.as_slice(),
        [b"SELECT".as_slice(), entry.db.to_string().as_bytes()]
    );
    let mut logged = BytesMut::new();
    encode::command(&mut logged, mutation);
    assert_eq!(
        append.as_slice(),
        [b"RPUSH".as_slice(), ACL_LOG_KEY.as_bytes(), logged.as_ref()],
        "{name} must log the normalized mutation in the state database",
    );
    let mut output = BytesMut::new();
    let plan = encode_entry(&mut output, entry, entry.ts_ms, &item, None, false);
    assert!(
        matches!(
            plan.steps.as_slice(),
            [
                Step::Exact(OK),
                Step::AclSet | Step::AclDelete,
                Step::Command,
                Step::Command,
                Step::Command,
            ]
        ),
        "{name} must verify the ACL mutation and include its log commands",
    );
    let mut expected = BytesMut::new();
    for command in &entry.cmds {
        encode::command(&mut expected, command);
    }
    assert!(
        output
            .windows(expected.len())
            .any(|part| part == expected.as_ref()),
        "{name} must keep the ordered ACL commands together",
    );
}

fn check(name: &str, route_kind: Route, argv: Vec<Bytes>) {
    assert_eq!(route_queued(&argv), route_kind, "{name} queued route");
    let direct = route(&argv);
    for db in [0, 5] {
        if route_kind == Route::Write {
            let mut single = entry(EntryKind::Cmd, db, std::slice::from_ref(&argv));
            match direct {
                Route::Block(BlockCmd::Pop) => {
                    let spec = blocking(&argv, single.ts_ms).unwrap();
                    assert_eq!(spec.error, None, "{name}");
                    let served = spec.pop(&argv, vec![spec.keys[0].clone()]);
                    single.keys = served.keys;
                    single.cmds = served.cmds;
                    assert_eq!(unused_reply(&single.cmds[0]), UnusedReply::Bulk);
                }
                Route::Block(BlockCmd::Wait) => {}
                _ => assert_eq!(direct, Route::Write, "{name} direct route"),
            }
            if acl_write(&argv) {
                // server's an_acl_write_is_alone_in_its_transaction covers origin isolation.
                native_acl(single, name);
                native_acl(entry(EntryKind::Txn, db, std::slice::from_ref(&argv)), name);
                continue;
            }
            silent(&single, name);
        }
        let mixed = entry(
            EntryKind::Txn,
            db,
            &[arguments("SET prefix value XX GET"), argv.clone()],
        );
        assert_eq!(unused_reply(&mixed.cmds[0]), UnusedReply::Bulk);
        silent(&mixed, name);
    }
}

#[test]
fn origin_routes_have_receiver_free_apply_plans() {
    let mut writes = 0;
    let mut reads = 0;
    let mut scripts = 0;
    for (name, kind, argv) in registered() {
        match kind {
            Route::Write => writes += 1,
            Route::Read => reads += 1,
            Route::Script(cmd) => {
                check_script(&name, cmd, argv);
                scripts += 1;
                continue;
            }
            _ => unreachable!(),
        }
        check(&name, kind, argv);
    }
    assert!(writes > 0 && reads > 0 && scripts > 0);

    let mut extra = 0;
    for (name, argv) in option_forms() {
        let kind = route_queued(&argv);
        if matches!(kind, Route::Write | Route::Read) {
            check(name, kind, argv);
            extra += 1;
        }
    }
    assert!(extra > 0);
    for sample in ["SPOP set", "SPOP set 3", "XADD stream * f v"] {
        check(sample, Route::Write, arguments(sample));
        extra += 1;
    }
    eprintln!(
        "{writes} write routes, {reads} queued read routes, {scripts} script routes, {extra} option and helper samples"
    );
}

fn check_script(name: &str, cmd: ScriptCmd, argv: Vec<Bytes>) {
    use valkeyraft_cmd::script as origin;
    use valkeyraft_proto::script::{self as wire, Call, Source};

    assert_eq!(route(&argv), Route::Script(cmd), "{name} direct route");
    assert_eq!(
        route_queued(&argv),
        Route::Script(cmd),
        "{name} queued route"
    );
    let body = Bytes::from_static(b"return 1");
    let code = origin::prepared_code(
        body.clone(),
        Bytes::from_static(b"function(...) return function() return 1 end end"),
    )
    .unwrap();
    let guard = wire::guard(Bytes::from_static(origin::guard_preamble().as_bytes())).unwrap();
    let install = || {
        vec![
            guard.clone(),
            code.operation(false),
            wire::activate(&code.id),
        ]
    };
    let invoke = |source, read_only| {
        Call {
            id: &code.id,
            source,
            read_only,
            seed: 1,
            numkeys: 0,
            input: &[],
        }
        .operation()
    };
    let mut registry = Registry::default();
    let prepared = match cmd {
        ScriptCmd::Load => vec![origin::prepared_command(install())],
        ScriptCmd::Flush => vec![origin::prepared_command(vec![wire::flush()])],
        ScriptCmd::Show => vec![origin::observe_show(Some(body))],
        ScriptCmd::Exists => vec![origin::observe_exists(std::iter::once(true))],
        ScriptCmd::Help => vec![argv],
        ScriptCmd::Eval => {
            let mut fresh = install();
            fresh.push(invoke(Source::Eval, false));
            vec![origin::prepared_command(fresh)]
        }
        ScriptCmd::EvalRo => {
            vec![origin::prepared_command(vec![
                guard,
                code.operation(false),
                invoke(Source::Temporary, true),
            ])]
        }
        ScriptCmd::EvalSha | ScriptCmd::EvalShaRo => {
            let prior = entry(EntryKind::Cmd, 5, &[origin::prepared_command(install())]);
            let plan = script::Plan::prepare(&prior, &registry).unwrap().unwrap();
            plan.commit(&mut registry);
            vec![origin::prepared_command(vec![invoke(
                Source::Sha,
                cmd == ScriptCmd::EvalShaRo,
            )])]
        }
    };
    for (i, argv) in prepared.iter().enumerate() {
        let mut e = entry(
            EntryKind::Txn,
            5,
            &[arguments("SET prefix value XX GET"), argv.clone()],
        );
        // the helpers of this build and of older ones have their place beside a script
        e.cmds
            .extend(historical_helpers().map(|(_, helper)| helper));
        for pop in ["SPOP set", "SPOP set 3"] {
            let members = ["m0", "m1", "m2"].map(Bytes::from);
            e.cmds.push(spop_with_candidates(&arguments(pop), &members));
        }
        assert!(script::unverified_native_script(&e).is_none(), "{name}");
        let script_plan = script::Plan::prepare(&e, &registry).unwrap().unwrap();
        let scripting = e.cmds.iter().any(|argv| argv[0].as_ref() == wire::OP);
        let steps = scripting.then_some(script_plan.steps.as_slice());
        assert!(
            SilentPlan::new(
                &e,
                None,
                e.ts_ms,
                "script-admission",
                true,
                true,
                steps.map(|steps| (i as Slot + 1, steps))
            )
            .is_ok(),
            "{name}"
        );
        let value = Value::Entry(e.clone().into());
        for resp3 in [false, true] {
            let item = ApplyItem {
                slot: i as Slot + 1,
                value: &value,
                reply_resp3: Some(resp3),
                watch_aborted: false,
                mark: None,
            };
            let mut output = BytesMut::new();
            let plan = encode_entry(&mut output, &e, e.ts_ms, &item, steps, false);
            assert!(plan.capture, "{name}");
        }
    }
}

/// the origin adds the candidates after it normalized the command. the plan hands them to the helper in
/// their order, with the values of the receipt behind them
#[test]
fn a_pop_with_candidates_has_a_receiver_free_apply_plan() {
    for (line, asked) in [("SPOP set", 4), ("SPOP set 3", 6)] {
        let members: Vec<_> = (0..asked).map(|i| Bytes::from(format!("m{i}"))).collect();
        let argv = arguments(line);
        let helper = spop_with_candidates(&argv, &members);
        assert_eq!(helper.len(), 6 + asked, "{line}");
        assert_eq!(
            unused_reply(&helper),
            UnusedReply::Helper(ReplyHelper::Spop)
        );
        let mut popped = entry(EntryKind::Cmd, 5, &[argv]);
        popped.cmds = vec![helper.clone()];
        silent(&popped, line);
        // beside a pop that a client waited for, as a transaction and the served form hold it
        let served = blocking(&arguments("BLPOP list 1"), 1000).unwrap();
        let served = served.pop(&arguments("BLPOP list 1"), vec!["list".into()]);
        let mut beside = entry(EntryKind::Txn, 5, &[arguments("BLPOP list 1")]);
        assert_eq!(beside.cmds, served.cmds);
        beside.cmds.push(helper.clone());
        beside.keys.push("set".into());
        silent(&beside, line);

        let plan = SilentPlan::new(&popped, None, 1000, "admission", false, false, None).unwrap();
        let mut wire = &plan.wire[..];
        let mut calls = Vec::new();
        while let Some((argv, encoded)) = valkeyraft_resp::parse_request(wire).unwrap() {
            calls.push(argv);
            wire = &wire[encoded..];
        }
        // MULTI, a reap, the helper
        let sent = &calls[2][3..];
        let receipt = ["admission", "1"].map(Bytes::from);
        assert_eq!(sent[..2], [Bytes::from("set"), APPLY_RECEIPTS_KEY.into()]);
        assert_eq!(sent[2..], [&helper[4..], &receipt].concat(), "{line}");

        let value = Value::Entry(popped.into());
        let item = ApplyItem {
            slot: 1,
            value: &value,
            reply_resp3: None,
            watch_aborted: false,
            mark: None,
        };
        assert!(needs_silence(&item), "{line} would send its members back");
    }
}

#[test]
fn historical_generated_helpers_have_receiver_free_apply_plans() {
    let mut recorded = entry(EntryKind::Txn, 5, &[]);
    for (helper, argv) in historical_helpers() {
        assert_eq!(unused_reply(&argv), UnusedReply::Helper(helper));
        recorded.cmds.push(argv);
    }
    // the persisted expansion selects and flushes sixteen client databases, then restores db 5.
    for db in 0..16 {
        recorded.cmds.push(vec![
            Bytes::from_static(b"SELECT"),
            Bytes::from(db.to_string()),
        ]);
        recorded.cmds.push(arguments("FLUSHDB"));
    }
    recorded.cmds.push(arguments("SELECT 5"));
    silent(&recorded, "historical helpers and FLUSHALL");

    let mut wrong_helper = recorded.clone();
    wrong_helper.cmds[1][1] = Bytes::from_static(b"return 1");
    assert!(!approved_shapes(&wrong_helper));
    assert!(SilentPlan::new(&wrong_helper, None, 1000, "fixture", false, true, None).is_err());
    wrong_helper.cmds[1] = arguments("unregistered-fixture-command");
    assert!(!approved_shapes(&wrong_helper));

    recorded.cmds.pop();
    assert!(SilentPlan::new(&recorded, None, 1000, "fixture", false, true, None).is_err());
}
