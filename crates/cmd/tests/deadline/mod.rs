mod forms;
mod script_forms;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use valkeyraft_cmd::{
    DeadlineEffect, Route, command_lists_markdown, deadline_effect, normalize, route,
};
use valkeyraft_proto::STATE_DB;

use super::{Conn, Reply, Valkey, enabled};
use DeadlineEffect::{None as NoDeadline, Sets, Unknown};
use forms::{FORMS, HELPERS, SEED_COMMANDS, TS_MS, argv};

#[test]
fn every_write_has_a_deadline_form() {
    let markdown = command_lists_markdown();
    let replicated = markdown
        .split_once("## Replicated")
        .unwrap()
        .1
        .split_once("## Served locally")
        .unwrap()
        .0;
    let origins: BTreeSet<_> = replicated
        .lines()
        .filter_map(|line| {
            line.strip_prefix("| `")?
                .split_once('`')
                .map(|(name, _)| name)
        })
        .filter(|name| !matches!(route(&super::argv(name)), Route::Txn(_)))
        .collect();
    assert!(!origins.is_empty());
    let mut covered = BTreeSet::new();
    for &(text, expected) in FORMS {
        let mut words = text.split(' ');
        let name = match words.next().unwrap() {
            "ACL" => format!("ACL {}", words.next().unwrap()),
            name => name.to_owned(),
        };
        covered.insert(name);
        let args = argv(text, &Bytes::new());
        let normalized =
            normalize(&args, TS_MS, 1, 0).unwrap_or_else(|err| panic!("{text}: {err}"));
        let effects: Vec<_> = normalized
            .cmds
            .iter()
            .map(|cmd| deadline_effect(cmd))
            .collect();
        if effects.len() == 1 {
            assert_eq!(effects[0], expected, "{text}");
        } else {
            assert_eq!(expected, Unknown, "{text}");
            assert!(effects.contains(&Unknown), "{text}: {effects:?}");
        }
    }
    let code =
        valkeyraft_cmd::script::prepared_code(script_forms::BODY.into(), "function() end".into())
            .unwrap();
    for (name, form, _) in script_forms::forms(&code) {
        let logged = normalize(&form, TS_MS, 1, script_forms::DB).unwrap();
        assert!(
            !logged.cmds.is_empty()
                && logged
                    .cmds
                    .iter()
                    .all(|cmd| deadline_effect(cmd) == Unknown),
            "{name}"
        );
        covered.insert(name.to_owned());
    }
    for name in origins {
        assert!(covered.contains(name), "missing deadline form for {name}");
    }
}

#[test]
fn deadlines_are_signed_and_checked() {
    for (text, expected) in [
        ("PEXPIREAT s -9223372036854775808", Sets(0)),
        ("PEXPIREAT s -5", Sets(0)),
        ("PEXPIREAT s 0", Sets(0)),
        ("PEXPIREAT s 9223372036854775807", Sets(i64::MAX)),
        ("PEXPIREAT s 9223372036854775808", Unknown),
        ("EXPIREAT s -1", Sets(0)),
        ("EXPIREAT s 0", Sets(0)),
        (
            "EXPIREAT s 9223372036854775",
            Sets(9_223_372_036_854_775_000),
        ),
        ("EXPIREAT s 9223372036854776", Unknown),
        ("EXPIREAT s -9223372036854776", Unknown),
        ("EXPIREAT s 9223372036854775807", Unknown),
        ("EXPIREAT s later", Unknown),
        ("SET s v PXAT 9223372036854775807", Sets(i64::MAX)),
        ("GETEX s EXAT 9223372036854776", Unknown),
        ("PEXPIRE s 10", Unknown),
        ("RESTORE s 10 DUMP_PAYLOAD", Unknown),
        ("RESTORE s invalid DUMP_PAYLOAD ABSTTL", Unknown),
    ] {
        assert_eq!(deadline_effect(&super::argv(text)), expected, "{text}");
    }
}

#[test]
fn deadline_options_use_the_normalizer_grammar() {
    assert_eq!(deadline_effect(&[]), Unknown);
    for (text, expected) in [
        ("INCREX n BYFLOAT 1.5 LBOUND ex", NoDeadline),
        ("INCREX n BYFLOAT 1.5 LBOUND ex PXAT 20", Sets(20)),
        ("INCREX n BYINT 1 PERSIST", NoDeadline),
        ("SET s v IFEQ pxat", NoDeadline),
        ("SET s pxat IFEQ ex EXAT 1", Sets(1_000)),
        ("MSETEX 2 PXAT exat ex px  PXAT 20", Unknown),
        ("MSETEX 2 PXAT exat ex px PXAT 20", Sets(20)),
        ("MSETEX 2 PXAT exat ex px", NoDeadline),
        ("MSETEX 1 s v PXAT ignored PXAT 20", Sets(20)),
        ("SET s v PXAT ignored PXAT 20", Sets(20)),
        ("GETEX s PXAT ignored PXAT 20", Sets(20)),
        ("SET s v EX 20", Unknown),
        ("GETEX s PXAT", Unknown),
        ("GETEX s PXAT\0hidden 20", Unknown),
        ("GETEX s PXAT 20 PERSIST", Unknown),
        ("INCREX n PXAT 20 PXAT 21", Unknown),
        ("MSETEX 2 s v", Unknown),
        ("MSETEX invalid s v", Unknown),
        ("RESTORE", Unknown),
        ("RESTORE s", Unknown),
        ("RESTORE s 0", Unknown),
        ("RESTORE s 10 DUMP_PAYLOAD IDLETIME ABSTTL", Unknown),
        ("COPY s dst DB invalid", Unknown),
        ("COPY s dst DB -1 REPLACE", Unknown),
        ("COPY s dst DB 1 DB invalid", Unknown),
        ("COPY s dst REPLACE", NoDeadline),
        ("GET s", NoDeadline),
        ("OBJECT ENCODING s", NoDeadline),
        ("SELECT 0", Unknown),
        ("EVAL return 0", Unknown),
        ("EVAL_RO return 0", Unknown),
        ("FCALL f 0", Unknown),
        ("FUNCTION FLUSH", Unknown),
        ("FUTUREWRITE key", Unknown),
        ("", Unknown),
    ] {
        assert_eq!(deadline_effect(&super::argv(text)), expected, "{text}");
    }
    let malformed = super::argv("COPY s dst DB 1 DB invalid");
    assert_eq!(route(&malformed), Route::Write);
    let normalized = normalize(&malformed, TS_MS, 1, 0).unwrap();
    assert_eq!(normalized.cmds, vec![malformed]);
    assert!(normalized.touches.is_empty());
    for text in ["SPOP set", "XADD stream * f v"] {
        let normalized = normalize(&super::argv(text), TS_MS, 1, 0).unwrap();
        let mut helper = normalized.cmds.into_iter().next().unwrap();
        assert_eq!(deadline_effect(&helper), NoDeadline, "{text}");
        let mut changed = helper[1].to_vec();
        changed.push(b' ');
        helper[1] = Bytes::from(changed);
        assert_eq!(deadline_effect(&helper), Unknown, "{text}");
    }
}

#[test]
fn the_logged_helpers_of_spop_set_no_deadline_on_their_one_key() {
    for (form, helper) in HELPERS {
        let mut helper: Vec<_> = helper.iter().copied().map(Bytes::from).collect();
        assert_eq!(deadline_effect(&helper), NoDeadline, "{form}");
        helper[2] = "2".into();
        assert_eq!(deadline_effect(&helper), Unknown, "{form}");
    }
}

type Deadlines = BTreeMap<Bytes, i64>;

fn checked(conn: &mut Conn, cmd: &[impl AsRef<[u8]>], form: &str) {
    let reply = conn.call(cmd);
    assert!(!matches!(reply, Reply::Error(_)), "{form}: {reply:?}");
}

fn select(conn: &mut Conn, db: u8) {
    assert_eq!(
        conn.call(&["SELECT", &db.to_string()]),
        Reply::Status("OK".into())
    );
}

fn keys(conn: &mut Conn) -> Vec<Bytes> {
    conn.call(&["KEYS", "*"])
        .items()
        .iter()
        .map(|key| match key {
            Reply::Bulk(Some(key)) => Bytes::copy_from_slice(key),
            other => panic!("KEYS returned {other:?}"),
        })
        .collect()
}

fn snapshot(conn: &mut Conn) -> Vec<Deadlines> {
    (0..=STATE_DB)
        .map(|db| {
            select(conn, db);
            keys(conn)
                .into_iter()
                .filter_map(|key| match conn.call(&[&b"PEXPIRETIME"[..], &key]) {
                    Reply::Int(-1) => None,
                    Reply::Int(ms) if ms >= 0 => Some((key, ms)),
                    other => panic!("PEXPIRETIME in database {db} for {key:?}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

#[test]
#[ignore = "needs docker and valkey 9.2.2 (VR_VALKEY_TEST=1)"]
fn each_command_alone() {
    if !enabled() {
        return;
    }
    let valkey = Valkey::start();
    let mut conn = valkey.conn();
    conn.0
        .get_mut()
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    conn.0
        .get_mut()
        .set_write_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(
        conn.call(&["CLIENT", "IMPORT-SOURCE", "ON"]),
        Reply::Status("OK".into()),
    );
    let sent = FORMS.iter().map(|&(text, _)| (text, None));
    let logged = HELPERS.iter().map(|&(text, helper)| (text, Some(helper)));
    for (text, helper) in sent.chain(logged) {
        for expiring in 0..4 {
            checked(&mut conn, &["FLUSHALL", "SYNC"], text);
            for db in 0..2 {
                select(&mut conn, db);
                for seed in SEED_COMMANDS {
                    checked(&mut conn, &super::argv(seed), seed);
                }
                if db == 0 {
                    checked(&mut conn, &["SET", "move", "x"], text);
                }
                if expiring & (1 << db) != 0 {
                    let mut keys = keys(&mut conn);
                    keys.sort_unstable();
                    for (i, key) in keys.iter().enumerate() {
                        let at = (30_000 + 10_000 * usize::from(db) + i).to_string();
                        assert_eq!(
                            conn.call(&[&b"PEXPIREAT"[..], key, at.as_bytes()]),
                            Reply::Int(1),
                        );
                    }
                }
            }
            select(&mut conn, 0);
            let Reply::Bulk(Some(dump)) = conn.call(&["DUMP", "s"]) else {
                panic!("DUMP s failed for {text}");
            };
            let command = argv(helper.map_or(text, |_| "SPOP set"), &Bytes::from(dump));
            let mut normalized =
                normalize(&command, TS_MS, 1, 0).unwrap_or_else(|err| panic!("{text}: {err}"));
            if let Some(helper) = helper {
                normalized.cmds = vec![helper.iter().copied().map(Bytes::from).collect()];
            }
            let before = snapshot(&mut conn);
            select(&mut conn, 0);
            for cmd in &normalized.cmds {
                if matches!(route(cmd), Route::Block(_)) {
                    checked(&mut conn, &["MULTI"], text);
                    checked(&mut conn, cmd, text);
                    let result = conn.call(&["EXEC"]);
                    assert!(
                        matches!(result.items(), [r] if !matches!(r, Reply::Error(_))),
                        "{text}: {result:?}"
                    );
                } else {
                    checked(&mut conn, cmd, text);
                }
            }
            let after = snapshot(&mut conn);

            for db in 1..before.len() {
                assert!(
                    before[db] == after[db] || !normalized.touches.is_empty(),
                    "{text} with mask {expiring}: changed deadlines in database {db} without touches",
                );
            }

            let [cmd] = normalized.cmds.as_slice() else {
                continue;
            };
            let effect = deadline_effect(cmd);
            if effect == Unknown {
                continue;
            }
            for db in 1..before.len() {
                assert_eq!(
                    before[db], after[db],
                    "{text} with mask {expiring}: {effect:?} changed deadlines in database {db}",
                );
            }
            for (key, &ms) in &after[0] {
                if before[0].get(key) == Some(&ms) {
                    continue;
                }
                assert!(
                    normalized.keys.contains(key)
                        && (effect == Sets(ms)
                            || normalized
                                .keys
                                .iter()
                                .any(|source| before[0].get(source) == Some(&ms))),
                    "{text} with mask {expiring}: {effect:?} gave {key:?} deadline {ms}",
                );
            }
            if normalized.touches.is_empty() {
                for key in before[0].keys() {
                    assert!(
                        after[0].contains_key(key) || normalized.keys.contains(key),
                        "{text} with mask {expiring}: {effect:?} removed an undeclared deadline from {key:?}",
                    );
                }
            }
        }
    }
}
