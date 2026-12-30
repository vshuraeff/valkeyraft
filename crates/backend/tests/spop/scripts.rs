//! entries that hold pops of a client and guarded scripts (docs/decisions.md section 4 and B3)

use valkeyraft_backend::ScriptRejection;
use valkeyraft_cmd::admission_fixtures::spop_with_candidates;
use valkeyraft_cmd::script;
use valkeyraft_proto::Boundary;
use valkeyraft_proto::script::{self as wire, Call, Code, Source};
use valkeyraft_resp::parse_bulk;

use super::*;

pub(crate) async fn prepared(addr: &str, body: &str) -> Code {
    let body = Bytes::copy_from_slice(body.as_bytes());
    let reads = ReadPool::connect(addr, 1).await.unwrap();
    let request = script::prepare_code(&body).unwrap();
    let function = reads.exec(0, false, &request).await.unwrap();
    script::prepared_code(body, function.slice_ref(parse_bulk(&function).unwrap())).unwrap()
}

/// the call of a body, with its record or by its identity alone
pub(crate) fn eval(code: &Code, carried: bool, keys: &[&str], args: &[&str]) -> Vec<Bytes> {
    let input = argv(&[keys, args].concat());
    let call = Call {
        id: &code.id,
        source: Source::Eval,
        read_only: false,
        seed: 7,
        numkeys: keys.len(),
        input: &input,
    };
    let mut steps = Vec::new();
    if carried {
        let guard = Bytes::from_static(script::guard_preamble().as_bytes());
        steps.push(wire::guard(guard).unwrap());
        steps.push(code.operation(false));
        steps.push(wire::activate(&code.id));
    }
    steps.push(call.operation());
    script::prepared_command(steps)
}

fn pop(line: &str, candidates: &[&str]) -> Vec<Vec<Bytes>> {
    let line: Vec<_> = line.split(' ').collect();
    if candidates.is_empty() {
        return normalize(&argv(&line), 1, 2, 0).unwrap().cmds;
    }
    vec![spop_with_candidates(&argv(&line), &argv(candidates))]
}

/// a transaction whose every element names all of `keys`
fn txn(slot: Slot, ts: u64, keys: &[&str], elements: Vec<Vec<Vec<Bytes>>>) -> Value {
    let mut value = entry(EntryKind::Txn, slot, ts, 0, keys, &[]);
    let Value::Entry(e) = &mut value else {
        unreachable!()
    };
    let e: &mut valkeyraft_proto::Entry = e;
    for cmds in elements {
        if !e.cmds.is_empty() {
            e.boundaries.push(Boundary {
                at: e.cmds.len() as u32,
                keys: e.keys.clone(),
            });
        }
        e.cmds.extend(cmds);
    }
    value
}

pub(crate) fn scripted(call: Vec<Bytes>, ts: u64) -> Vec<Vec<Bytes>> {
    normalize(&call, ts, 1, 0).unwrap().cmds
}

/// two nodes whose client waits, and one without a receiver
struct Nodes {
    backends: [Backend; 3],
    appliers: Vec<Applier>,
    conns: Vec<TcpStream>,
}

impl Nodes {
    async fn start() -> Nodes {
        let backends = [backend(), backend(), backend()];
        let (mut appliers, mut conns) = (Vec::new(), Vec::new());
        for c in &backends {
            appliers.push(Applier::connect(&c.addr, true).await.unwrap());
            conns.push(dial(&c.addr).await.unwrap());
        }
        Nodes {
            backends,
            appliers,
            conns,
        }
    }

    /// what each node says of an entry, and the digest that all of them have behind it
    async fn apply(&mut self, slot: Slot, value: &Value) -> ([ApplyOutcome; 3], Bytes) {
        let (mut outcomes, mut digests) = (Vec::new(), Vec::new());
        for (node, (applier, conn)) in self.appliers.iter_mut().zip(&mut self.conns).enumerate() {
            let mut items = unreceived(std::slice::from_ref(value), slot);
            items[0].reply_resp3 = (node < 2).then_some(false);
            outcomes.extend(applier.apply_batch(&items).await.unwrap());
            digests.push(command(conn, &["DEBUG", "DIGEST"]).await);
        }
        assert_eq!(digests[0], digests[1], "slot {slot}");
        assert_eq!(digests[0], digests[2], "slot {slot} without a receiver");
        (outcomes.try_into().unwrap(), digests.remove(0))
    }

    /// the replies of an entry that runs, equal wherever a client waits
    async fn ran(&mut self, slot: Slot, value: &Value) -> Vec<String> {
        let ([first, second, silent], _) = self.apply(slot, value).await;
        assert!(replies(&silent).is_empty(), "slot {slot}");
        assert_eq!(replies(&first), replies(&second), "slot {slot}");
        replies(&first)
    }

    async fn ask(&mut self, args: &[&str]) -> String {
        String::from_utf8(command(&mut self.conns[0], args).await.to_vec()).unwrap()
    }
}

/// the candidates of a pop are older than its entry, so a script of the same entry can take them out of
/// the set, put others in, and pop itself, before and after the pop
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn pops_and_scripts_of_one_entry_agree_everywhere() {
    let mut nodes = Nodes::start().await;
    let body = "if redis.call('SREM', KEYS[1], ARGV[1]) == 1 then \
                redis.call('SADD', KEYS[2], ARGV[1]) end \
                redis.call('SADD', KEYS[1], ARGV[2]) return redis.call('SPOP', KEYS[1], 3)";
    let code = prepared(&nodes.backends[0].addr, body).await;
    let t = now_ms();
    let keys = ["s", "removed"];
    let mut members: Vec<_> = (0..600).map(|i| format!("m{i}")).collect();
    let fill: Vec<_> = ["SADD", "s"]
        .into_iter()
        .chain(members.iter().map(String::as_str))
        .collect();
    let mut log = vec![entry(EntryKind::Cmd, 0, t, 0, &["s"], &[&fill])];
    // each script removes the first candidate of the pop beside it
    let run = |carried, removed: &str, added: &str| {
        scripted(eval(&code, carried, &keys, &[removed, added]), t)
    };
    let four = |from: usize| -> Vec<String> { (from..from + 8).map(|i| format!("m{i}")).collect() };
    let lists: Vec<_> = [100, 200, 300, 400].map(four).to_vec();
    let list = |at: usize| lists[at].iter().map(String::as_str).collect::<Vec<_>>();
    for elements in [
        vec![pop("SPOP s 4", &list(0)), run(true, "m100", "new1")],
        vec![run(false, "m200", "new2"), pop("SPOP s 4", &list(1))],
        vec![
            pop("SPOP s", &["m300", "m301"]),
            run(false, "m302", "new3"),
            pop("SPOP s 4", &list(2)),
            run(false, "m303", "new4"),
        ],
        // the pops of the script alone, and a pop of a client that reads the whole set
        vec![run(false, "m400", "new5")],
        vec![run(false, "m401", "new6"), pop("SPOP s 4", &[])],
    ] {
        log.push(txn(log.len() as Slot, t, &keys, elements));
    }
    members.extend((1..=6).map(|i| format!("new{i}")));

    let mut popped = String::new();
    for (slot, value) in (0..).zip(&log) {
        let answered = nodes.ran(slot, value).await;
        if slot == 1 {
            assert!(answered[0].contains(&bulk("m100")), "a candidate");
        }
        if slot == 2 {
            assert!(!answered[1].contains(&bulk("m200")), "the script had it");
            assert!(answered[1].contains(&bulk("m201")), "a candidate");
        }
        popped += &answered.concat();
    }
    let order = nodes.ask(&["SMEMBERS", "s"]).await;
    let removed = nodes.ask(&["SMEMBERS", "removed"]).await;
    for member in &members {
        let places = [&popped, &order, &removed].map(|text| text.matches(&bulk(member)).count());
        assert_eq!(places.iter().sum::<usize>(), 1, "{member}: {places:?}");
    }
    assert!(!removed.contains(&bulk("m100")), "the pop had it first");
    assert!(removed.contains(&bulk("m200")));
    let other = command(&mut nodes.conns[1], &["SMEMBERS", "s"]).await;
    assert_ne!(order.as_bytes(), &other[..], "the tables should differ");

    // the same log once more in one batch, on a node that starts empty
    let digest = command(&mut nodes.conns[0], &["DEBUG", "DIGEST"]).await;
    let mut replaying = rebuilt(&nodes.backends[2].addr).await;
    let mut items = unreceived(&log, 0);
    while !items.is_empty() {
        let out = replaying.apply_batch(&items).await.unwrap();
        assert!(out.iter().all(|out| replies(out).is_empty()));
        items.drain(..out.len());
    }
    let replayed = command(&mut nodes.conns[2], &["DEBUG", "DIGEST"]).await;
    assert_eq!(replayed, digest, "after the replay");
}

/// what is left of the budget of the scripts is data. the helper of a pop takes nothing of it, whatever
/// it reads, and runs when nothing is left
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_pop_spends_nothing_of_the_budget_of_the_scripts() {
    let mut nodes = Nodes::start().await;
    let spend = "while true do redis.call('INCR', KEYS[1]) end";
    let spend = prepared(&nodes.backends[0].addr, spend).await;
    let small = "return redis.call('SPOP', KEYS[1])";
    let small = prepared(&nodes.backends[0].addr, small).await;
    let t = now_ms();
    let members: Vec<_> = (0..20_000).map(|i| i.to_string()).collect();
    let fill: Vec<_> = ["SADD", "s"]
        .into_iter()
        .chain(members.iter().map(String::as_str))
        .collect();
    let fill = entry(
        EntryKind::Cmd,
        0,
        t,
        0,
        &["s"],
        &[&fill, &["SADD", "few", "a", "b"]],
    );
    nodes.ran(0, &fill).await;

    let keys = ["s", "few", "count"];
    let all = || scripted(eval(&spend, true, &["count"], &[]), t);
    // more than the whole budget pays for in a script
    let whole = || pop("SPOP s 5000", &[]);
    let mut counts = Vec::new();
    for (slot, elements) in (1..).zip([
        vec![all()],
        vec![whole(), all()],
        vec![all(), whole()],
        vec![scripted(eval(&small, true, &["few"], &[]), t), all()],
    ]) {
        let popped = matches!(slot, 2 | 3);
        let answered = nodes.ran(slot, &txn(slot, t, &keys, elements)).await;
        let stopped = answered.iter().filter(|r| r.contains("budget exceeded"));
        assert_eq!(stopped.count(), 1, "slot {slot}: {answered:?}");
        assert_eq!(answered.iter().any(|r| r.starts_with("*5000")), popped);
        counts.push(nodes.ask(&["GETDEL", "count"]).await);
        for conn in &mut nodes.conns[1..] {
            command(conn, &["DEL", "count"]).await;
        }
    }
    assert_eq!(counts[0], counts[1], "a pop before the script");
    assert_eq!(counts[0], counts[2], "a pop after the budget was spent");
    assert_ne!(counts[0], counts[3], "a pop of a script is paid for");
}

/// a body that lost its record before the entry stops the whole entry, the pop with it. the origin
/// proposes it once more, with the record and with candidates of that moment
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn an_entry_whose_script_is_missing_pops_nothing() {
    let mut nodes = Nodes::start().await;
    let code = prepared(
        &nodes.backends[0].addr,
        "return redis.call('SPOP', KEYS[1])",
    )
    .await;
    let t = now_ms();
    let fill = entry(
        EntryKind::Cmd,
        0,
        t,
        0,
        &["s"],
        &[&["SADD", "s", "a", "b", "c", "d"]],
    );
    nodes.ran(0, &fill).await;
    let attempt = |slot, carried, candidates: &[&str]| {
        let call = scripted(eval(&code, carried, &["s"], &[]), t);
        txn(slot, t, &["s"], vec![pop("SPOP s", candidates), call])
    };
    let (outcomes, _) = nodes.apply(1, &attempt(1, false, &["a", "b"])).await;
    for outcome in &outcomes {
        assert!(matches!(
            outcome,
            ApplyOutcome::ScriptRejected {
                slot: 1,
                reason: ScriptRejection::RetryEval,
                ..
            }
        ));
    }
    assert_eq!(nodes.ask(&["SCARD", "s"]).await, ":4\r\n");
    let answered = nodes.ran(2, &attempt(2, true, &["c", "a"])).await;
    assert_eq!(answered[0], bulk("c"));
    assert_eq!(nodes.ask(&["SCARD", "s"]).await, ":2\r\n");
}
