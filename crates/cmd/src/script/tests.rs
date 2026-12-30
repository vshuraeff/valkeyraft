use super::*;
use valkeyraft_proto::script::{Operation, Source};

#[test]
fn source_limit_is_checked_before_preparation() {
    let at_limit = Bytes::from(vec![b' '; wire::MAX_SOURCE]);
    assert!(prepare_code(&at_limit).is_ok());
    let over_limit = Bytes::from(vec![b' '; wire::MAX_SOURCE + 1]);
    assert_eq!(
        prepare_code(&over_limit).unwrap_err().0,
        "ERR script source exceeds 64 KiB"
    );
    assert!(prepare_code(&b("")).is_ok());
    assert!(prepare_code(&b("#!lua flags=\nreturn 1")).is_err());
}

#[test]
fn prepared_calls_keep_the_keys_and_reply_position() {
    let body = b("return redis.call('GET', KEYS[1])");
    let code = prepared_code(body, b("function(...) return function() end end")).unwrap();
    let argv = prepared_command(vec![
        wire::guard(Bytes::from_static(guard_preamble().as_bytes())).unwrap(),
        code.operation(false),
        wire::activate(&code.id),
        wire::Call {
            id: &code.id,
            source: Source::Eval,
            read_only: false,
            seed: 1,
            numkeys: 1,
            input: &[b("k")],
        }
        .operation(),
    ]);
    let command = normalize_resolved(&argv, 5).unwrap().unwrap();
    assert_eq!(command.keys, vec![b("k")]);
    assert!(matches!(command.reply, ReplyPick::Index(3)));
    match Operation::parse(&command.cmds[3]).unwrap() {
        Some(Operation::Call(call)) => assert_eq!(call.seed, 6),
        _ => panic!("missing prepared call"),
    }
    assert!(may_publish(&argv));
    assert_eq!(prepared_invocation(&argv), Some((false, 1)));
}

#[test]
fn prepared_registry_observations_are_internal_to_exec() {
    for observed in [
        observe_show(Some(b("return 1"))),
        observe_exists(std::iter::once(true)),
    ] {
        let normalized = normalize_resolved(&observed, 1).unwrap().unwrap();
        assert!(!normalized.writes);
        assert!(is_prepared_lookup(&normalized.cmds[0]));
    }
    assert!(!is_prepared_lookup(&[b("EVAL_RO"), b("return 1"), b("0")]));
}

#[test]
fn wait_counts_registry_writes_and_uses_the_resolved_call_flags() {
    let code = prepared_code(b("return 1"), b("function() end")).unwrap();
    for source in [Source::Eval, Source::Sha, Source::Temporary] {
        for read_only in [false, true] {
            let call = wire::Call {
                id: &code.id,
                source,
                read_only,
                seed: 1,
                numkeys: 0,
                input: &[],
            };
            let form = prepared_command(vec![code.operation(false), call.operation()]);
            assert_eq!(
                normalize_resolved(&form, 1).unwrap().unwrap().writes,
                !read_only
            );
        }
    }
    for step in [wire::activate(&code.id), wire::flush()] {
        assert!(
            normalize_resolved(&prepared_command(vec![step]), 1)
                .unwrap()
                .unwrap()
                .writes
        );
    }
    assert!(
        !normalize(ScriptCmd::Help, &[b("SCRIPT"), b("HELP")])
            .unwrap()
            .writes
    );
    assert!(
        normalize_resolved(&prepare_error(NOSCRIPT), 1)
            .unwrap()
            .is_err()
    );
}

/// a client meets the guard through these texts, so docs/scripts.md has all of them
#[test]
fn every_refusal_of_the_guard_is_documented() {
    let docs = include_str!("../../../../docs/scripts.md");
    let guard = guard_preamble();
    // a text can be joined from pieces: each one is a literal of its own
    let quotes = ['\'', '"'];
    let pieces = guard.match_indices("ValkeyRaft").map(|(at, _)| {
        let from = guard[..at].rfind(quotes).unwrap() + 1;
        let to = at + guard[at..].find(quotes).unwrap();
        guard[from..to].trim_start_matches("ERR ")
    });
    // refuse_string adds "ERR " and " in a ValkeyRaft script"
    let refused = guard
        .split("refuse_string('")
        .skip(1)
        .map(|rest| rest.split('\'').next().unwrap());
    // no reply of a script: the applier takes it for a failed allocation of the backend
    let internal = "OOM ValkeyRaft Lua allocation failed";
    let texts: Vec<_> = pieces
        .chain(refused)
        .filter(|text| *text != internal)
        .collect();
    assert!(texts.len() > 25, "{texts:?}");
    let missing: Vec<_> = texts.iter().filter(|text| !docs.contains(**text)).collect();
    assert!(missing.is_empty(), "{missing:?}");
}

#[test]
fn local_observability_is_outside_the_script_inventory() {
    let (specs, _) = lua_tables();
    for family in ["slowlog", "commandlog", "object", "memory"] {
        assert!(!specs.contains(&format!("[\"{family}\"]")), "{family}");
        assert!(!specs.contains(&format!("[\"{family}|")), "{family}");
    }
}
