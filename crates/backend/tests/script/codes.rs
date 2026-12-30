//! a script's own error with a code that means a backend fault at its position (docs/decisions.md B3)

use valkeyraft_proto::INFRA_ERRORS;
use valkeyraft_proto::script::Code;

use super::spop::scripts::{eval, prepared, scripted};
use super::*;

/// ARGV[1] is the form, ARGV[2] the code. every form writes first, so that a node without a receiver
/// runs it, too. KEYS[2] holds no number
const BODY: &str = "redis.call('INCR', KEYS[1]) \
    local form, text = ARGV[1], ARGV[2] .. ' raised by the script' \
    if form == 'error_reply' then return redis.error_reply(text) end \
    if form == 'table' then return {err = text} end \
    if form == 'handed on' then \
        local r = redis.pcall('INCR', KEYS[2]) r.err = text return r end \
    if form == 'raised table' then error({err = text}) end \
    if form == 'raised text' then error(text) end \
    if form == 'raised bare' then error(text, 0) end \
    if form == 'raised in return' then return error(text) end \
    if form == 'nested table' then return {1, {err = text}} end \
    if form == 'nested error_reply' then return {1, redis.error_reply(text)} end";

/// the forms whose reply is the script's own error, and then those that hold it in an array
const OWN: [&str; 3] = ["error_reply", "table", "handed on"];
const RAISED: [&str; 4] = [
    "raised table",
    "raised text",
    "raised bare",
    "raised in return",
];
const NESTED: [&str; 2] = ["nested table", "nested error_reply"];

fn script(code: &Code, carried: bool, slot: Slot, ts: u64, form: &str, error: &str) -> Value {
    let call = eval(code, carried, &["n", "s"], &[form, error]);
    let mut value = entry(EntryKind::Cmd, slot, ts, 0, &["n", "s"], &[]);
    let Value::Entry(e) = &mut value else {
        unreachable!()
    };
    e.cmds = scripted(call, ts);
    value
}

fn item(slot: Slot, value: &Value, resp3: Option<bool>) -> ApplyItem<'_> {
    let mut item = unreceived(std::slice::from_ref(value), slot).remove(0);
    item.reply_resp3 = resp3;
    item
}

/// the counters of the codes, which a script's own errors leave alone
async fn counters(raw: &mut TcpStream, codes: &[&str]) -> Vec<String> {
    let info = command(raw, &["INFO", "errorstats"]).await;
    let info = String::from_utf8_lossy(&info);
    let line = |code: &&str| {
        let name = format!("errorstat_{code}:");
        info.lines()
            .find(|line| line.starts_with(&name))
            .map_or(name.clone(), str::to_owned)
    };
    codes.iter().map(line).collect()
}

#[tokio::test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
async fn a_script_error_with_the_code_of_a_backend_fault_is_committed() {
    let c = backend();
    let mut applier = rebuilt(&c.addr).await;
    let mut raw = dial(&c.addr).await.unwrap();
    let code = prepared(&c.addr, BODY).await;
    let codes: Vec<&str> = INFRA_ERRORS
        .into_iter()
        .chain([b"VRFAULT".as_slice()])
        .map(|code| std::str::from_utf8(code).unwrap())
        .collect();
    let t0 = now_ms();
    let seed = entry(EntryKind::Cmd, 0, t0, 0, &["s"], &[&["SET", "s", "x"]]);
    applier.apply_batch(&[item(0, &seed, None)]).await.unwrap();
    // carries the body; the applier seeds the counters at its first entry without a receiver
    let first = script(&code, true, 1, t0 + 1, "table", "ERR");
    applier.apply_batch(&[item(1, &first, None)]).await.unwrap();
    let before = counters(&mut raw, &codes).await;

    let mut slot = 1;
    for error in &codes {
        for form in OWN.into_iter().chain(RAISED).chain(NESTED) {
            for resp3 in [Some(false), None] {
                slot += 1;
                let case = format!("{error}, {form}, receiver {}", resp3.is_some());
                let value = script(&code, false, slot, t0 + slot, form, error);
                let out = applier
                    .apply_batch(&[item(slot, &value, resp3)])
                    .await
                    .unwrap_or_else(|e| panic!("{case}: {e}"));
                assert_eq!(slots(&out), [(slot, true)], "{case}");
                if resp3.is_some() {
                    let got = replies(&out[0]).pop().unwrap();
                    let text = format!("{error} raised by the script");
                    if NESTED.contains(&form) {
                        assert_eq!(got, format!("*2\r\n:1\r\n-{text}\r\n"), "{case}");
                    } else if RAISED.contains(&form) {
                        // valkey adds where the script stopped
                        assert!(got.starts_with("-ERR "), "{case}: {got}");
                        assert!(got.contains(&text), "{case}: {got}");
                    } else {
                        assert_eq!(got, format!("-ERR {text}\r\n"), "{case}");
                    }
                }
                assert_eq!(applier.marker(), Some((slot, t0 + slot)), "{case}");
                let count = command(&mut raw, &["GET", "n"]).await;
                assert_eq!(count, bulk(&slot.to_string()), "{case}");
            }
        }
    }
    // one applier for all, never rebuilt, and what the first entry wrote is still there
    assert_eq!(command(&mut raw, &["GET", "s"]).await, bulk("x"));
    assert_eq!(counters(&mut raw, &codes).await, before);
    drop(applier);

    // the control: the backend itself refuses the script at its position, with a code of the list
    for (resp3, reason) in [(Some(false), "NOSCRIPT"), (None, "errorstats")] {
        let mut applier = rebuilt(&c.addr).await;
        let value = script(&code, true, 0, t0, "table", "ERR");
        let refused = applier
            .apply_script(
                item(0, &value, resp3),
                || true,
                async || assert_eq!(command(&mut raw, &["SCRIPT", "FLUSH"]).await, "+OK\r\n"),
            )
            .await;
        match refused {
            Err(e) => assert!(e.to_string().contains(reason), "{e}"),
            Ok(out) => panic!(
                "a refused script was taken for applied: {:?}",
                replies(&out[0])
            ),
        }
        assert!(matches!(
            applier.apply_batch(&[]).await,
            Err(Error::Poisoned)
        ));
    }
}
