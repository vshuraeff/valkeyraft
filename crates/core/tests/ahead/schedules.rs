//! r17: schedules of a node that gives way. every run has the oracles of the simulator, and I1 above all

#[cfg(not(debug_assertions))]
use crate::common::ahead::{MODE, Mode};
use crate::common::{Sim, changes};
use valkeyraft_core::{Ahead, WalRecord};
use valkeyraft_proto::{EntryId, Kind, NodeId, Op, Slot, Value};

/// the node that gives way
const G: NodeId = 2;
/// a quarter of it, the longest claim, is above a thousand
const LEAD: u64 = 4_096;
const SET: Ahead = Ahead {
    span_ms: 200,
    budget_per_s: 512,
};

fn cluster(n: u8, gives: Option<NodeId>) -> Sim {
    Sim::cluster(7, n, |cfg| {
        cfg.ahead = (Some(cfg.me) == gives).then_some(SET)
    })
}

/// a cluster whose table can change
fn changing(count: u8, gives: Option<NodeId>) -> Sim {
    let mut sim = Sim::changing(7, count, LEAD);
    if let Some(id) = gives {
        // a setting comes with a start of the process
        sim.cfgs[id as usize].ahead = Some(SET);
        sim.power_loss(id, 1);
    }
    sim.run_for(300);
    sim
}

/// one way delays of 40 ms to node 2 and of 10 ms between the others, and a tick each ms
fn far(sim: &mut Sim) {
    sim.tick_every = 1;
    (sim.faults.min_delay, sim.faults.max_delay) = (0, 0);
    for (a, b) in [(0, 1), (0, 2), (1, 2)] {
        let ms = if b == G { 40 } else { 10 };
        sim.slow.extend([((a, b), ms), ((b, a), ms)]);
    }
    sim.run_for(1000);
}

/// entries of these nodes in turn, one each `every` ms
fn write(sim: &mut Sim, nodes: &[NodeId], count: usize, every: u64) {
    for k in 0..count {
        sim.propose(nodes[k % nodes.len()]);
        sim.run_for(every);
    }
}

fn next_own(sim: &Sim, i: NodeId) -> Slot {
    sim.core(i).claims_ahead().expect("it gives way").next_own
}

fn settle(sim: &mut Sim) {
    sim.quiesce(30_000).expect("settled");
}

/// how long until the node has delivered all of these
fn delivered(sim: &mut Sim, at: NodeId, ids: &[EntryId]) -> u64 {
    let start = sim.now;
    while !ids
        .iter()
        .all(|id| sim.delivered_at.contains_key(&(at, *id)))
    {
        assert!(sim.now < start + 20_000, "{}", sim.describe("no answer"));
        sim.run_for(1);
    }
    sim.now - start
}

/// an order until it is in force on each voter that runs
fn order(sim: &mut Sim, at: NodeId, op: Op) {
    let (start, epoch) = (sim.now, sim.history().last().epoch);
    loop {
        let last = sim.history().last().clone();
        // it can be refused or lost, and the operator asks again
        if last.epoch == epoch && (sim.now - start).is_multiple_of(500) {
            sim.try_change(at, op.clone());
        }
        let there = |id: NodeId| !sim.is_up(id) || sim.core(id).table() == (&last, None);
        if last.epoch > epoch && changes::voters(&last).all(|m| there(m.id)) {
            return;
        }
        assert!(sim.now < start + 30_000, "{}", sim.describe("no change"));
        sim.run_for(1);
    }
}

fn add(sim: &mut Sim) -> NodeId {
    let id = sim.n() as NodeId;
    let (addr, kind) = (format!("new-{id}:7000"), Kind::Data);
    order(sim, 0, Op::Add { id, addr, kind });
    assert_eq!(sim.start_candidate(500 + u64::from(id)), id);
    sim.run_for(200);
    id
}

fn promote(sim: &mut Sim, id: NodeId) {
    let uid = 500 + u64::from(id);
    order(sim, 0, Op::Promote { id, uid });
}

/// a crash between the record of a longer claim and the next own proposal. it heard the entries of the others, and
/// none, one or both of them heard the claim. its log is cut or not. the next life proposes above the claim
#[test]
fn a_crash_behind_the_record_of_a_claim() {
    for (cut, heard) in [false, true]
        .into_iter()
        .flat_map(|cut| [0, 1, 2].map(|n| (cut, n)))
    {
        let mut sim = cluster(3, Some(G));
        sim.rotate_logs = cut;
        sim.run_for(300);
        sim.propose(G);
        write(&mut sim, &[0], 100, 2);
        for _ in 0..if cut { 2 } else { 0 } {
            // the log is cut to the older one of two files
            sim.take_base(G);
            write(&mut sim, &[0], 1, 20);
        }
        sim.lost = match heard {
            0 => Some(|from, _, _| from == G),
            1 => Some(|from, to, _| from == G && to == 0),
            _ => None,
        };
        let old = next_own(&sim, G);
        while next_own(&sim, G) == old {
            write(&mut sim, &[1], 1, 5);
        }
        if cut {
            sim.rotate(G);
            assert!(sim.core(G).base() > 0);
        }
        let claim = next_own(&sim, G);
        let last = sim.nodes[G as usize].wal.iter().rfind(|r| !r.learned());
        assert!(claim > sim.core(G).max_seen().unwrap() + 3);
        assert!(!matches!(last, Some(WalRecord::Accept { owner: G, .. })));
        sim.power_loss(G, 20);
        write(&mut sim, &[0, 1], 4, 10);
        assert!(next_own(&sim, G) >= claim, "cut {cut}, heard by {heard}");
        sim.lost = None;
        let id = sim.propose(G).expect("up");
        settle(&mut sim);
        let slot = sim.chosen_at.iter().find(|(_, chosen)| **chosen == id);
        assert!(slot.is_some_and(|(slot, _)| *slot >= claim), "{slot:?}");
    }
}

/// the log with the claim is lost for ever, and one peer never heard the last of it. a new id takes the place
#[test]
fn a_new_id_in_the_place_of_a_lost_log() {
    for one_peer in [false, true] {
        let mut sim = changing(3, Some(G));
        if one_peer {
            sim.slow.insert((G, 0), 400);
        }
        write(&mut sim, &[0], 200, 1);
        sim.run_for(30);
        assert!(next_own(&sim, G) > sim.core(1).max_seen().unwrap() + 100);
        sim.lose(G);
        sim.slow.clear();
        let id = add(&mut sim);
        order(&mut sim, 0, Op::Remove { id: G });
        promote(&mut sim, id);
        write(&mut sim, &[0, 1, id], 9, 20);
        settle(&mut sim);
    }
}

/// another log is lost under the longest claim, and then the node that gives way stops too. the writes go on
#[test]
fn the_others_need_no_node_that_gives_way() {
    let mut sim = changing(3, Some(G));
    far(&mut sim);
    for _ in 0..150 {
        write(&mut sim, &[0], 10, 0);
        sim.run_for(1);
    }
    sim.run_for(50);
    assert_eq!(sim.claims.longest, LEAD / 4);
    sim.lose(1);
    let id = add(&mut sim);
    order(&mut sim, 0, Op::Remove { id: 1 });
    promote(&mut sim, id);
    sim.power_loss(G, u64::MAX);
    for _ in 0..50 {
        let write = sim.propose(0).expect("up");
        delivered(&mut sim, 0, &[write]);
        delivered(&mut sim, id, &[write]);
    }
}

/// a15: node 2 proposes early, and a power loss takes its accept. both others hold the entry. its next life hears them,
/// and they do not hear it. it claims nothing from that slot on, also when it stops again right after it has written a
/// decided entry above it
#[test]
fn an_uncertain_slot_ends_the_claim() {
    for (gives, again) in [
        (None, false),
        (Some(G), false),
        (None, true),
        (Some(G), true),
    ] {
        let mut sim = cluster(3, gives);
        sim.run_for(300);
        write(&mut sim, &[G, 0, 1, 0, 1], 5, 20);
        sim.nodes[G as usize].power_armed = true;
        let id = sim.propose(G).expect("up");
        assert!(!sim.is_up(G), "its power is off");
        sim.nodes[G as usize].down_until = sim.now + 20;
        sim.run_for(10);
        let mut held = sim.core(0).decided(0);
        let slot = held.find(|(_, v)| matches!(v, Value::Entry(e) if e.id == id));
        let slot = slot.expect("chosen").0;
        drop(held);
        sim.lost = Some(|from, _, _| from == G);
        sim.run_for(40);
        if again {
            sim.claims.torn = Some((G, slot));
        }
        for k in 0..12 {
            sim.propose(k % 2);
            sim.run_for(10);
        }
        assert_eq!(sim.claims.torn, None);
        if again {
            sim.nodes[G as usize].down_until = 0;
            sim.run_for(60);
        }
        let own = sim.nodes[G as usize].uncertain;
        assert!(
            own.is_some_and(|(lo, hi)| lo <= slot && slot < hi),
            "{own:?}"
        );
        sim.lost = None;
        settle(&mut sim);
        assert!(sim.nodes[G as usize].delivered_ids.contains(&id));
    }
}

/// a change of the ring is decided under a long claim. its start lies above, and the seal closes what is between
#[test]
fn a_ring_change_under_a_long_claim() {
    let run = |gives, op: Op| {
        let mut sim = changing(5, gives);
        write(&mut sim, &[0], 300, 1);
        let start = sim.now;
        order(&mut sim, 0, op);
        let write = sim.propose(0).expect("up");
        delivered(&mut sim, 0, &[write]);
        let took = sim.now - start;
        sim.run_for(1_000);
        sim.check_changes();
        took
    };
    let addr = "moved:7000".to_owned();
    for op in [Op::SetAddr { id: 1, addr }, Op::Remove { id: 1 }] {
        let (without, with) = (run(None, op.clone()), run(Some(G), op.clone()));
        assert!(with <= without + 500, "{op:?}: {without} ms and {with} ms");
    }
}

/// the peers have a base above the claim. it goes on above that base, and claims nothing below
#[test]
fn an_install_above_the_claim() {
    let mut sim = cluster(3, Some(G));
    sim.run_for(300);
    write(&mut sim, &[0], 50, 2);
    let claim = next_own(&sim, G);
    sim.partition(&[G]);
    write(&mut sim, &[0], 400, 2);
    sim.run_for(2_000);
    for _ in 0..2 {
        sim.take_base(0);
        sim.take_base(1);
        write(&mut sim, &[0], 1, 2_000);
    }
    let base = sim.core(0).base().min(sim.core(1).base());
    assert!(claim < base);
    sim.clear_cut();
    sim.run_for(3_000);
    assert!(sim.installs > 0 && next_own(&sim, G) >= base);
    sim.propose(G);
    settle(&mut sim);
}

/// each budget holds, also when several nodes give way and all write: the slots of a time have a bound that follows from
/// the settings and the writes alone
#[test]
fn several_nodes_that_give_way_keep_their_budgets() {
    const N: u64 = 5;
    for givers in [2, 4] {
        let mut sim = Sim::cluster(7, N as u8, |cfg| {
            cfg.lead_override = Some(LEAD);
            cfg.ahead = (u64::from(cfg.me) < givers).then_some(SET);
        });
        sim.run_for(300);
        let (writes, every) = (1_000, 10);
        let seen = |sim: &Sim| sim.core(0).max_seen().unwrap_or(0);
        let first = seen(&sim);
        write(&mut sim, &[0, 1, 2, 3, 4], writes as usize, every);
        let used = seen(&sim) - first;
        // a full bucket, the budget of the time, and a period for each write of another node
        let bucket = (2 * SET.budget_per_s).max(2 * (LEAD / 4) + 64);
        let passed =
            bucket + SET.budget_per_s * (writes * every / 1_000) + writes * (N - 1) / N * N;
        let most = writes * N + givers * passed;
        assert!(used <= most, "{givers}: {used} slots, at most {most}");
    }
}

/// the oracles let the noops of a claim ahead pass, each in a slot that its owner claims, and no other noop
#[test]
fn a_stray_noop_turns_each_oracle_red() {
    let mut sim = changing(3, Some(G));
    write(&mut sim, &[0], 30, 5);
    settle(&mut sim);
    let end = sim.core(0).cursor();
    let claimed = (end..next_own(&sim, G)).filter(|slot| sim.ledger.owner(*slot) == G);
    let claimed: Vec<Slot> = claimed.collect();
    assert!(!claimed.is_empty() && sim.nothing_above(end));
    let reserved = 3;
    let runs = sim.only_reserved(end, end + reserved, reserved);
    assert!(runs, "each slot may be a reserved one");
    sim.check_changes();
    // of an owner that claimed nothing ahead, and of the one that did, above its claim
    let last = next_own(&sim, G);
    let of = |owner: NodeId, from: Slot| (from..).find(|slot| sim.ledger.owner(*slot) == owner);
    for slot in [of(0, end + reserved), of(G, last)] {
        let slot = slot.expect("an own slot");
        sim.ledger.decided.insert(slot, Value::Noop);
        assert!(!sim.nothing_above(end), "{slot}");
        assert!(!sim.only_reserved(end, slot + 1, reserved), "{slot}");
        let check = std::panic::AssertUnwindSafe(|| sim.check_changes());
        assert!(std::panic::catch_unwind(check).is_err(), "{slot}");
        sim.ledger.decided.remove(&slot);
    }
    sim.check_changes();
}

/// its slot is open at the cursor after a pause: it asks no more than without the setting
#[test]
fn a_write_after_a_pause_asks_for_one_range() {
    let run = |gives| {
        let mut sim = Sim::cluster(1, 3, |cfg| {
            cfg.revoke_window = Some(3);
            cfg.ahead = (Some(cfg.me) == gives).then_some(SET);
        });
        far(&mut sim);
        for _ in 0..20 {
            write(&mut sim, &[0], 200, 1);
            sim.run_for(100);
            write(&mut sim, &[1], 1, 1_000);
            write(&mut sim, &[G], 1, 500);
        }
        sim.kinds.get("prepare").copied().unwrap_or(0)
    };
    assert!(run(Some(G)) <= run(None));
}

/// seeds with nodes that give way. those without bursts took over a minute while each noop of an answer had the room of a
/// value
#[test]
#[cfg(not(debug_assertions))]
fn seeds_with_nodes_that_give_way() {
    let bursts = (0..16).map(|i| (Mode::Bursts, if i < 12 { 3 } else { 5 }, i % 12));
    let long = [
        (3, 511),
        (3, 1407),
        (3, 5615),
        (3, 9455),
        (5, 95),
        (5, 1663),
    ];
    for (mode, n, seed) in bursts.chain(long.map(|(n, seed)| (Mode::Draw, n, seed))) {
        MODE.set(Some(mode));
        let stats = crate::run_seed(seed, n);
        let took = stats
            .unwrap_or_else(|e| panic!("n={n} seed {seed}: {e}"))
            .settle_ms;
        assert!(
            mode == Mode::Bursts || took < 10_000,
            "n={n} seed {seed}: {took} ms"
        );
    }
}
