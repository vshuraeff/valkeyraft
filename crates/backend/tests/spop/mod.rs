//! SPOP on real backends: the reads for its candidates, and entries of older builds
//! (docs/decisions.md section 4)

use std::collections::{BTreeMap, BTreeSet};

use valkeyraft_backend::{Draw, Drawn, Hints};
use valkeyraft_cmd::normalize;
use valkeyraft_cmd::spop::{Candidates, LUA, LUA_1, asks};

use super::*;

pub(super) mod scripts;

/// the log of a build without candidates: every set it pops from has a table, whose order differs
/// between two backends
fn old_log(t: u64) -> Vec<(Slot, Value, bool)> {
    let members: Vec<_> = (0..600).map(|i| format!("m{i}")).collect();
    let fill: Vec<_> = ["SADD", "s"]
        .into_iter()
        .chain(members.iter().map(String::as_str))
        .collect();
    let cmds: [&[&str]; 8] = [
        &fill,
        &["EVAL", LUA_1, "1", "s", "43"],
        &["EVAL", LUA_1, "1", "s", "44", "5"],
        &["EVAL", LUA_1, "1", "s", "45", "0"],
        &["EVAL", LUA_1, "1", "missing", "46"],
        &["SET", "string", "v"],
        &["EVAL", LUA_1, "1", "string", "47", "2"],
        &["EVAL", LUA_1, "1", "s", "48", "400"],
    ];
    let item = |(slot, cmd): (u64, &&[&str])| {
        let key = if cmd[0] == "EVAL" { cmd[3] } else { cmd[1] };
        let value = entry(EntryKind::Cmd, slot, t, 0, &[key], &[cmd]);
        (slot, value, false)
    };
    (0..).zip(&cmds).map(item).collect()
}

/// a WAL can hold entries with the old helper text: they replay under the old rule
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn an_old_log_pops_the_same_members_everywhere() {
    let backends = [backend(), backend()];
    let log = old_log(now_ms());
    let mut states = Vec::new();
    let mut orders = Vec::new();
    let silent = backend();
    let values: Vec<_> = log.iter().map(|(_, value, _)| value.clone()).collect();
    for c in &backends {
        let mut applier = Applier::connect(&c.addr, true).await.unwrap();
        let out = applier.apply_batch(&items(&log)).await.unwrap();
        let mut conn = dial(&c.addr).await.unwrap();
        let digest = command(&mut conn, &["DEBUG", "DIGEST"]).await;
        states.push((out.iter().map(replies).collect::<Vec<_>>(), digest));
        orders.push(command(&mut conn, &["SMEMBERS", "s"]).await);
        let left = command(&mut conn, &["SCARD", "s"]).await;
        assert_eq!(&left[..], b":194\r\n");
    }
    assert_eq!(states[0], states[1]);
    assert_ne!(orders[0], orders[1], "the tables should differ");

    // a node where no client waits for the replies
    let mut applier = Applier::connect(&silent.addr, true).await.unwrap();
    let mut sent = unreceived(&values, 0);
    while !sent.is_empty() {
        let out = applier.apply_batch(&sent).await.unwrap();
        assert!(out.iter().all(|out| replies(out).is_empty()));
        sent.drain(..out.len());
    }
    let mut conn = dial(&silent.addr).await.unwrap();
    let digest = command(&mut conn, &["DEBUG", "DIGEST"]).await;
    assert_eq!(digest, states[0].1, "without a receiver");

    let mut sorted: Vec<_> = (0..600).map(|i| format!("m{i}")).collect();
    sorted.sort();
    let popped: Vec<_> = states[0].0.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(popped[1], bulk(&sorted[43 * 48271 % 600]), "the old rule");
    assert_eq!(popped[3], "*0\r\n");
    assert_eq!(popped[4], "$-1\r\n");
    assert!(popped[6].starts_with("-WRONGTYPE"), "{}", popped[6]);
}

/// without a receiver the applier hands the helper two arguments behind its candidates, the text of the
/// attempt and a step. a set that holds these texts keeps them: they are gone before the helper reads
/// its candidates. so both helpers take the members that they answer where a receiver waits
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_values_of_a_receipt_are_no_candidates() {
    let (heard, silent) = (backend(), backend());
    let mut loud = Applier::connect(&heard.addr, true).await.unwrap();
    let mut quiet = Applier::connect(&silent.addr, true).await.unwrap();
    let mut loud_conn = dial(&heard.addr).await.unwrap();
    let mut quiet_conn = dial(&silent.addr).await.unwrap();
    let id = applier_id(&mut quiet_conn).await;
    let t = now_ms();
    let helpers: [(&str, &[&str]); 8] = [
        (LUA, &[""]),
        (LUA, &["2"]),
        (LUA, &["", "gone"]),
        (LUA, &["2", "gone", "a"]),
        (LUA, &["3", "b", "gone", "a"]),
        (LUA, &["1", "2", "gone"]),
        (LUA_1, &[]),
        (LUA_1, &["2"]),
    ];
    let pops = helpers
        .iter()
        .flat_map(|pop| ["43", "44", "45"].map(|seed| (pop, seed)));
    for (slot, ((script, args), seed)) in (0..).zip(pops) {
        // each window holds one entry, so it is one attempt
        let token = format!("{id}-{slot}-{}", slot + 1);
        let mut fill = vec!["SADD", "s", "a", "b", &token];
        fill.extend(["0", "1", "2", "3", "4", "5", "6"]);
        let mut pop = vec!["EVAL", script, "1", "s", seed];
        pop.extend(*args);
        let cmds: [&[&str]; 3] = [&["DEL", "s"], &fill, &pop];
        let values = [entry(EntryKind::Txn, slot, t, 0, &["s"], &cmds)];
        let mut received = unreceived(&values, slot);
        received[0].reply_resp3 = Some(false);
        let popped = replies(&loud.apply_batch(&received).await.unwrap()[0]).remove(2);
        let out = quiet.apply_batch(&unreceived(&values, slot)).await.unwrap();
        assert!(replies(&out[0]).is_empty());

        let left = command(&mut quiet_conn, &["SMEMBERS", "s"]).await;
        let left = String::from_utf8(left.to_vec()).unwrap();
        for member in &fill[2..] {
            let member = bulk(member);
            assert_ne!(
                popped.contains(&member),
                left.contains(&member),
                "{args:?} seed {seed}: {popped:?} and {left:?}"
            );
        }
        assert_eq!(
            command(&mut loud_conn, &["DEBUG", "DIGEST"]).await,
            command(&mut quiet_conn, &["DEBUG", "DIGEST"]).await
        );
    }

    // a pop that ends in an error, and one that finds nothing, are applied like any other
    let cmds: [&[&str]; 3] = [
        &["SET", "string", "v"],
        &["EVAL", LUA, "1", "string", "46", "2", "a"],
        &["EVAL", LUA, "1", "missing", "46", "", "a"],
    ];
    let values = [entry(
        EntryKind::Txn,
        24,
        t,
        0,
        &["string", "missing"],
        &cmds,
    )];
    let mut received = unreceived(&values, 24);
    received[0].reply_resp3 = Some(false);
    let answered = replies(&loud.apply_batch(&received).await.unwrap()[0]);
    assert!(answered[1].starts_with("-WRONGTYPE"), "{answered:?}");
    assert_eq!(answered[2], "$-1\r\n");
    let out = quiet.apply_batch(&unreceived(&values, 24)).await.unwrap();
    assert!(replies(&out[0]).is_empty());
    assert_eq!(quiet.marker(), Some((24, t)));
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn hints_read_random_members_and_nothing_else() {
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut conn = dial(&c.addr).await.unwrap();
    let large = ["1", "2", "3", "4"].map(|i| i.repeat(300_000));
    for args in [
        &["SELECT", "5"][..],
        &["SADD", "s", "a", "b", "c"],
        &["SADD", "large", &large[0], &large[1], &large[2], &large[3]],
        &["SET", "string", "v"],
        &["SELECT", "0"],
        &["SADD", "s", "another database"],
    ] {
        assert!(
            !command(&mut conn, args).await.starts_with(b"-"),
            "{args:?}"
        );
    }
    let before = command(&mut conn, &["DEBUG", "DIGEST"]).await;

    let hints = Hints::new(&c.addr);
    let keys = ["s", "string", "missing", "s", "large"].map(Bytes::from);
    let draw = |(key, needed)| Draw {
        key,
        needed,
        spares: 3,
    };
    let draws: Vec<_> = keys.iter().zip([1, 1, 1, 2, 1]).map(draw).collect();
    let keep = |found: &mut Vec<Drawn>, _, drawn| found.push(drawn);
    let found = hints.draw(5, &draws, keep).await;
    assert!(found.is_empty(), "no process is verified");
    hints.open(&applier.run_id().await.unwrap());
    let found = hints.draw(5, &draws, keep).await;
    let all: BTreeSet<_> = ["a", "b", "c"].map(Bytes::from).into();
    let lens: Vec<_> = (found.iter())
        .map(|drawn| (drawn.answered, drawn.members.len()))
        .collect();
    assert_eq!(lens, [(3, 3), (0, 0), (0, 0), (3, 3), (4, 4)]);
    for at in [0, 3] {
        assert_eq!(
            found[at].members.iter().cloned().collect::<BTreeSet<_>>(),
            all
        );
    }

    assert_eq!(command(&mut conn, &["DEBUG", "DIGEST"]).await, before);
    let clients = command(&mut conn, &["CLIENT", "LIST"]).await;
    let clients = String::from_utf8_lossy(&clients).into_owned();
    assert_eq!(clients.matches("name=valkeyraft-hints").count(), 1);
}

/// the entry of a command, which reads its candidates as a session does and gets them as a node does
async fn helper_of(hints: &Hints, command: &[&str], times: usize) -> Vec<Vec<Bytes>> {
    let commands = [argv(command)];
    let ask = &asks(&commands)[0];
    let draw = Draw {
        key: &ask.key,
        needed: ask.needed,
        spares: ask.spares,
    };
    let take = |entries: &mut Vec<_>, at: usize, drawn: Drawn| {
        let mut candidates = Candidates::default();
        candidates.add(ask, drawn.answered, drawn.members);
        let (mut lists, _) = candidates.fit(usize::MAX);
        let mut entry = normalize(&commands[0], 1, at as u64, 0).unwrap();
        lists.remove(0).join(&mut entry.cmds[0]);
        entries.push(entry.cmds.remove(0));
    };
    hints.draw(0, &vec![draw; times], take).await
}

/// the member that a SPOP pops is the first of its candidates, and no member is preferred there, however
/// the backend keeps the set and draws from it: in one block, in a table, as integers, and from a set
/// that the read takes whole or copies. the limit is that of spop_prefers_no_member in the tests of cmd
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_first_candidate_is_any_member() {
    const EACH: usize = 100;
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut conn = dial(&c.addr).await.unwrap();
    let hints = Hints::new(&c.addr);
    hints.open(&applier.run_id().await.unwrap());
    for (size, len, encoding) in [
        (4, 8, "listpack"),
        (10, 8, "listpack"),
        (100, 8, "listpack"),
        (700, 8, "hashtable"),
        (10, 80, "hashtable"),
        (100, 80, "hashtable"),
        (10, 0, "intset"),
        (300, 0, "intset"),
    ] {
        let member = |i: usize| match len {
            0 => i.to_string(),
            _ => format!("m{i:0>len$}"),
        };
        let members: Vec<_> = (0..size).map(member).collect();
        let mut add = vec!["SADD", "s"];
        add.extend(members.iter().map(String::as_str));
        command(&mut conn, &["DEL", "s"]).await;
        command(&mut conn, &add).await;
        let kept = command(&mut conn, &["OBJECT", "ENCODING", "s"]).await;
        assert_eq!(kept, bulk(encoding), "{size} members of {len} bytes");

        let mut times: BTreeMap<Bytes, usize> = BTreeMap::new();
        for _ in 0..EACH {
            for helper in helper_of(&hints, &["SPOP", "s"], size).await {
                *times.entry(helper[6].clone()).or_insert(0) += 1;
            }
        }
        assert_eq!(times.values().sum::<usize>(), EACH * size);
        assert_eq!(times.len(), size, "each member had its turn");
        let each = EACH as f64;
        let chi2: f64 = (times.values())
            .map(|n| (*n as f64 - each).powi(2) / each)
            .sum();
        let free = size as f64 - 1.0;
        let limit = free + 2.0 * (free * 20.0).sqrt() + 40.0;
        println!("{size} members of {len} bytes, {encoding}: chi2 {chi2:.1}, limit {limit:.1}");
        assert!(
            chi2 < limit,
            "{size} members of {len} bytes: {chi2} of {limit}"
        );
    }
}

/// no member is preferred for its size, although an entry cannot hold every member: SPOPs from a set of
/// four with one member of 1.1 MB, which each pop is given back to
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_large_member_is_popped_as_often_as_a_small_one() {
    const ROUNDS: usize = 400;
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut conn = dial(&c.addr).await.unwrap();
    let hints = Hints::new(&c.addr);
    hints.open(&applier.run_id().await.unwrap());
    let large = "x".repeat(1_100_000);
    for count in ["1", "2"] {
        let mut times = 0;
        for _ in 0..ROUNDS {
            command(&mut conn, &["SADD", "s", &large, "a", "b", "c"]).await;
            let helper = helper_of(&hints, &["SPOP", "s", count], 1).await.remove(0);
            let candidates = helper[6..].iter().map(Bytes::len).sum::<usize>();
            assert!(candidates < 200, "{candidates} bytes for the log");
            let helper: Vec<_> = (helper.iter())
                .map(|arg| std::str::from_utf8(arg).unwrap())
                .collect();
            let reply = command(&mut conn, &helper).await;
            let popped = split_array(&reply).unwrap();
            assert_eq!(popped.len().to_string(), count);
            times += popped.iter().filter(|m| m.len() > large.len()).count();
        }
        // of 400 rounds 100 with a standard deviation of 9, or 200 with one of 10
        let fair = ROUNDS * count.parse::<usize>().unwrap() / 4;
        println!("SPOP s {count}: the large member came {times} times of {ROUNDS}");
        assert!(times.abs_diff(fair) < 60, "{times} of {ROUNDS}");
    }
}
