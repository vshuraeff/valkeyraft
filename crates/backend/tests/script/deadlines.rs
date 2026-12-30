use std::collections::BTreeMap;

use valkeyraft_cmd::{normalize, script};
use valkeyraft_proto::STATE_DB;
use valkeyraft_resp::{parse_bulk, parse_int};

use super::*;

#[path = "../../../cmd/tests/deadline/script_forms.rs"]
mod script_forms;

async fn deadlines(raw: &mut TcpStream) -> BTreeMap<(u8, Bytes), i64> {
    let mut result = BTreeMap::new();
    for db in 0..=STATE_DB {
        assert_eq!(command(raw, &["SELECT", &db.to_string()]).await, "+OK\r\n");
        let keys = command(raw, &["KEYS", "*"]).await;
        for key in split_array(&keys).unwrap() {
            let key = parse_bulk(key).unwrap();
            let at = parse_int(&command(raw, &[&b"PEXPIRETIME"[..], key]).await).unwrap();
            assert!(at >= -1, "database {db}, key {key:?}: {at}");
            if at >= 0 {
                result.insert((db, keys.slice_ref(key)), at);
            }
        }
    }
    result
}

#[tokio::test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
async fn each_script_write_alone() {
    use script_forms::{BODY, DB};

    let backend = backend();
    let reads = ReadPool::connect(&backend.addr, 1).await.unwrap();
    let request = script::prepare_code(&Bytes::from_static(BODY.as_bytes())).unwrap();
    let function = reads.exec(0, false, &request).await.unwrap();
    let code = script::prepared_code(
        BODY.into(),
        function.slice_ref(parse_bulk(&function).unwrap()),
    )
    .unwrap();
    let mut raw = dial(&backend.addr).await.unwrap();
    assert_eq!(
        command(&mut raw, &["CLIENT", "IMPORT-SOURCE", "ON"]).await,
        "+OK\r\n"
    );

    for mask in 0..4 {
        let mut applier = rebuilt(&backend.addr).await;
        for (i, db) in [0, DB].into_iter().enumerate() {
            assert_eq!(
                command(&mut raw, &["SELECT", &db.to_string()]).await,
                "+OK\r\n"
            );
            for key in ["target", "other"] {
                assert_eq!(command(&mut raw, &["SET", key, "seed"]).await, "+OK\r\n");
                if mask & (1 << i) != 0 {
                    assert_eq!(
                        command(&mut raw, &["PEXPIREAT", key, "4102444800000"]).await,
                        ":1\r\n"
                    );
                }
            }
        }
        for (slot, (name, form, at)) in script_forms::forms(&code).into_iter().enumerate() {
            let mut expected = deadlines(&mut raw).await;
            let slot = slot as u64;
            let ts = now_ms();
            let normalized = normalize(&form, ts, 1, DB).unwrap();
            let mut value = entry(EntryKind::Cmd, slot, ts, DB, &[], &[]);
            let Value::Entry(e) = &mut value else {
                unreachable!()
            };
            e.keys = normalized.keys;
            e.cmds = normalized.cmds;
            e.touches = normalized.touches;
            let item = ApplyItem {
                slot,
                value: &value,
                reply_resp3: Some(false),
                watch_aborted: false,
                mark: None,
            };
            let applied = applier
                .apply_script(item, || true, async || {})
                .await
                .unwrap();
            let [ApplyOutcome::Applied { replies, .. }] = applied.as_slice() else {
                panic!("{name} did not apply")
            };
            let reply = replies.last().unwrap();
            if name == "SCRIPT LOAD" {
                assert_eq!(parse_bulk(reply), Some(code.sha.as_ref()));
            } else {
                assert_eq!(reply, "+OK\r\n", "{name}");
            }
            if let Some(at) = at {
                expected.insert((DB, Bytes::from_static(b"target")), at);
            }
            assert_eq!(
                deadlines(&mut raw).await,
                expected,
                "{name} with mask {mask}"
            );
        }
    }
}
