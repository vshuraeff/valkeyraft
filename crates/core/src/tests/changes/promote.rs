//! a learner becomes a voter

use super::learner::{add, table};
use super::*;
use crate::config::NoMajority;
use crate::peers::Refusal;

const NEW: NodeId = 901;

/// a window that a test can walk through
pub(super) fn near(cfg: &mut CoreConfig) {
    cfg.lead_override = Some(64);
}

pub(super) fn core(net: &mut Net, id: NodeId) -> &mut Core {
    net.cores.get_mut(&id).expect("member")
}

/// a process without a table
pub(super) fn enlist(net: &mut Net, id: NodeId) {
    let mut cfg = CoreConfig::candidate(id, id.into());
    (cfg.lead_override, cfg.pair_first) = (Some(64), true);
    net.cores.insert(id, Core::new(cfg));
}

/// these voters, and NEW as a learner that has applied all
fn with_learner(voters: &[NodeId]) -> Net {
    let mut net = Net::of(&state(voters, &[]), near);
    if let [only] = voters {
        // an offline command begins such a cluster
        let birth = birth(&net.cores[only].cfg.first_state());
        core(&mut net, *only).cfg.lineage = Some(birth.lineage(""));
        net.notes.insert(*only, vec![PeerRecord::Birth(birth)]);
        net.restart(*only, vec![WalRecord::joined(0, 0), WalRecord::Born]);
    }
    net.run(500);
    enlist(&mut net, NEW);
    order(&mut net, voters[0], add(NEW));
    net.link(NEW);
    net.run(1_000);
    assert_eq!(net.cores[&NEW].role(), Role::Learner);
    applied(&mut net);
    net
}

/// orders a change at the epoch of now
pub(super) fn ask_for(net: &mut Net, at: NodeId, op: Op) -> Result<(), ConfigRefusal> {
    let now = net.now;
    let core = core(net, at);
    let epoch = core.table.newest().config.epoch;
    core.propose_config(now, change(epoch.into(), epoch, op))
}

pub(super) fn order(net: &mut Net, at: NodeId, op: Op) {
    ask_for(net, at, op).expect("it fits");
    net.run(200);
}

/// every backend has all that is delivered
pub(super) fn applied(net: &mut Net) {
    for core in net.cores.values_mut().filter(|core| !core.arbiter()) {
        if let Some(last) = core.cursor().checked_sub(1) {
            core.on_local_applied(last);
        }
    }
    net.run(100);
}

fn promote(uid: u64) -> Op {
    Op::Promote { id: NEW, uid }
}

#[test]
fn a_recovered_voter_adds_a_learner_which_needs_a_file_before_promotion() {
    let mut net = Net::of(&state(&[70], &[]), near);
    let old = birth(&net.cores[&70].cfg.first_state()).lineage("");
    core(&mut net, 70).cfg.lineage = Some(old);
    let recovery = Recovery {
        old,
        uid: 70,
        next: 1,
        origin: [9; 16],
    };
    let records = vec![
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Decided {
            values: vec![(0, Value::Noop)],
        },
        WalRecord::Recovery(recovery),
    ];
    net.restart(70, records);
    net.run(500);
    enlist(&mut net, NEW);
    order(&mut net, 70, add(NEW));
    net.link(NEW);
    net.run(1_000);
    assert_eq!(net.cores[&NEW].role(), Role::Candidate);
    assert_eq!(
        net.cores[&NEW].table_wait(),
        Some(NoTable::Cut { peer: 70, base: 1 })
    );
    assert_eq!(
        net.cores[&NEW].life().lineage,
        net.cores[&70].life().lineage
    );
    assert_ne!(net.cores[&NEW].life().lineage, Some(old));
    let now = net.now;
    let life = net.cores[&70].life();
    let foreign = Life {
        lineage: Some(old),
        ..life
    };
    assert!(core(&mut net, NEW).on_hello(now, 70, foreign).is_err());
    let another = Recovery {
        origin: [8; 16],
        ..recovery
    };
    let other = another
        .birth(Some(old), 70, 70, 1, &state(&[70], &[]))
        .unwrap();
    let foreign = Life {
        first: Some(other.first),
        lineage: Some(other.lineage("")),
        ..life
    };
    assert!(core(&mut net, NEW).on_hello(now, 70, foreign).is_err());
    net.link(NEW);
    let at = net.cores[&70].cursor();
    let file = net.cores[&70].config_at(at);
    let mut of_before = ConfigBase {
        at: 0,
        ..file.clone()
    };
    of_before.current.start = 0;
    let refused = net.cores[&NEW].takes_base(&of_before).unwrap_err();
    assert!(refused.contains("below slot 1"), "{refused}");
    let now = net.now;
    core(&mut net, NEW).install(now, file, Some(0));
    net.run(500);
    applied(&mut net);
    order(&mut net, 70, promote(NEW.into()));
    net.run(3_000);
    assert_eq!(net.cores[&NEW].role(), Role::Member);
}

/// promotion from one voter, where the origin has no majority without the new one
#[test]
fn a_learner_becomes_a_voter_at_one_slot_on_every_node() {
    for voters in [&[70][..], &[70, 200], &IDS] {
        let mut net = with_learner(voters);
        order(&mut net, 70, promote(NEW.into()));
        let start = net.cores[&70].table.newest().config.start;
        let joined = WalRecord::joined(start, 0);
        let wal = &net.wals[&NEW];
        let at = |record: &WalRecord| wal.iter().position(|r| r == record);
        assert!(at(&joined).is_some(), "{wal:?}");
        let votes =
            |r: &WalRecord| matches!(r, WalRecord::Accept { .. } | WalRecord::Promise { .. });
        assert!(!wal[..at(&joined).unwrap()].iter().any(votes));
        net.run(3_000);
        for core in net.cores.values() {
            let (state, pending) = core.table();
            assert_eq!((state.start, pending), (start, None));
            assert!(core.cursor() >= start && core.has_quorum(net.now));
        }
        let before = net.entries().len();
        for &id in voters.iter().chain(&[NEW]) {
            net.propose(id);
        }
        assert_eq!(net.entries().len(), before + voters.len() + 1);
        assert!(net.wals[&NEW].iter().any(votes));
    }
}

/// a crash between any two records of the promoted node. what it has not written is judged again
#[test]
fn a_promotion_outlives_a_crash_after_each_record() {
    // it stops before anybody has heard that it joined: after that word a shorter log is an older copy
    let mute = |from, _: NodeId, _: &Msg| from == NEW;
    let mut net = with_learner(&[70, 200]);
    let learned = net.wals[&NEW].len();
    net.lost = mute;
    order(&mut net, 70, promote(NEW.into()));
    net.run(3_000);
    let (wal, start) = (net.wals[&NEW].clone(), net.cores[&70].table().0.start);
    for cut in learned..=wal.len() {
        let mut net = with_learner(&[70, 200]);
        net.lost = mute;
        order(&mut net, 70, promote(NEW.into()));
        net.run(3_000);
        assert_eq!(net.wals[&NEW], wal);
        net.lost = |_, _, _| false;
        net.restart(NEW, wal[..cut].to_vec());
        net.run(3_000);
        let promoted = &net.cores[&NEW];
        assert_eq!(promoted.fence(), Some(start), "{cut}");
        assert!(!promoted.silent(), "{cut}");
        net.propose(NEW);
        assert!(net.entries().iter().any(|(_, origin)| *origin == NEW));
    }
}

#[test]
fn the_origin_refuses_a_change_that_the_cluster_cannot_carry() {
    let mut net = with_learner(&IDS);
    let refused = |net: &mut Net, op| ask_for(net, 70, op).expect_err("no order");
    let voter = Op::Promote { id: 200, uid: 200 };
    assert_eq!(refused(&mut net, voter), ConfigRefusal::NotLearner);
    for uid in [0, 5] {
        assert_eq!(refused(&mut net, promote(uid)), ConfigRefusal::NotConnected);
    }
    // half of the window is 32 slots
    let origin = core(&mut net, 70);
    let applied = origin.peers[&NEW].applied;
    origin.cursor += 31;
    assert_eq!(origin.may_promote(NEW, NEW.into()), Ok(()));
    origin.cursor += 1;
    let behind = Err(ConfigRefusal::Behind(32));
    assert_eq!(origin.may_promote(NEW, NEW.into()), behind);
    origin.cursor -= 32;
    assert_eq!(applied, Some(origin.cursor - 1));
    // a voter whose fence is far above the cursor counts: it votes on what the new ring decides
    for id in [200, 900] {
        let word = origin.peers.get_mut(&id).unwrap().word.as_mut().unwrap();
        word.1.fence = Some(10_000);
    }
    let leave = change(0, origin.table().0.epoch, remove(70));
    assert_eq!(origin.judge_order(&leave), Ok(()));

    net.stopped.insert(900);
    net.run(600);
    let few = NoMajority {
        alive: 1,
        voters: 2,
        needed: 2,
    };
    // also when it is the origin that goes
    for id in [70, 200] {
        assert_eq!(
            refused(&mut net, remove(id)),
            ConfigRefusal::NoMajority(few)
        );
    }
    // the learner counts, and it takes the place of the dead voter
    order(&mut net, 70, promote(NEW.into()));
    net.run(2_000);
    order(&mut net, 70, remove(900));
    net.run(2_000);
    net.propose(NEW);
    assert_eq!(net.cores[&NEW].table().0.voters().count(), 3);
    assert_eq!(net.entries().last().map(|(_, origin)| *origin), Some(NEW));
}

/// the addition of NEW at slot 0, and at slot 1 the promotion that names the uid 5
fn promotion() -> Msg {
    let values = [add(NEW), promote(5)].into_iter().zip(0..);
    let values = values.map(|(op, s)| (s, Value::Config(change(s, s as u32, op))));
    explicit(values.collect())
}

/// node 70 of IDS with a promotion delivered at 100 ms, in a message that came at 0 ms. the new ring of four
/// needs three
fn promoting() -> Core {
    let mut core = small(70, &[]);
    core.on_message_at(100, 0, 200, promotion());
    assert_eq!(core.pending_start(), Some(11));
    core
}

/// the promoted learner counts for the lease by its uid until it has joined, and not for long
#[test]
fn the_lease_counts_a_learner_that_is_being_promoted() {
    let says = |fence: Option<Slot>, uid| Heartbeat {
        uid,
        ..beat(0, fence)
    };
    for (uid, fence, at, leased) in [
        (5, None, 1_600, true),
        (5, None, 1_601, false),
        (6, None, 100, false),
        // the record of its promotion
        (5, Some(11), 1_601, true),
        (5, Some(12), 1_601, false),
    ] {
        let mut core = promoting();
        hear(&mut core, at, 200, beat(2, Some(0)));
        hear(&mut core, at, NEW, says(fence, uid));
        assert_eq!(core.has_quorum(at), leased, "{uid} {fence:?} {at}");
    }
}

/// the time of the learner begins at the delivery and not at a start. node 900 is down, and the log of
/// node 70 holds the promotion, with its state or as a decision alone. each start has fresh heartbeats
#[test]
fn a_restart_counts_a_promoted_learner_by_its_join_alone() {
    let mut first = small(70, &[]);
    first.on_message_at(100, 0, 200, promotion());
    let whole = written(&first.drain());
    let state = |r: &WalRecord| matches!(r, WalRecord::Epoch(_));
    let torn: Vec<WalRecord> = whole.iter().filter(|r| !state(r)).cloned().collect();
    assert_eq!(whole.len(), torn.len() + 2);
    for mut log in [whole, torn] {
        for start in [1, 2] {
            let mut core = small(70, &log);
            assert_eq!(core.pending_start(), Some(11));
            hear(&mut core, 10, 200, beat(2, Some(0)));
            for (fence, leased) in [(None, false), (Some(11), true)] {
                let word = Heartbeat {
                    uid: 5,
                    ..beat(2, fence)
                };
                hear(&mut core, 10, NEW, word);
                assert_eq!(core.has_quorum(10), leased, "start {start}, {fence:?}");
                let votes = (core.quorum_votes(10), core.newest_votes(10));
                assert_eq!(votes, (2, 2 + usize::from(leased)));
            }
            log.extend(written(&core.drain()));
        }
    }
}

/// a node that is behind a change which its peers know of is fenced after lease_ms
#[test]
fn a_change_that_does_not_arrive_ends_the_lease() {
    let mut core = small(200, &[]);
    let news = Heartbeat {
        config_seen: Some(4),
        ..beat(0, Some(0))
    };
    hear(&mut core, 0, 900, news);
    // it says no more of it, and the slot was used all the same
    hear(&mut core, 1_400, 900, beat(0, Some(0)));
    assert!(core.has_quorum(1_500) && !core.has_quorum(1_501));
    let noops = |to| explicit((0..to).map(|s| (s, Value::Noop)).collect());
    core.on_message(1_501, 900, noops(4));
    assert!(!core.has_quorum(1_501));
    core.on_message(1_501, 900, noops(5));
    assert!(core.has_quorum(1_501));
}

/// b2: the promotion names one wal of the learner. another one of the same id never votes, and gives itself up
/// when it delivers that promotion
#[test]
fn a_promotion_that_names_another_wal_ends_this_one() {
    for uid in [5, 6] {
        let first = WalRecord::Base {
            base: 0,
            t_eff: Some(0),
            config: Some(table().log),
        };
        let mut core = Core::rebuild(CoreConfig::candidate(NEW, uid), None, [first]);
        core.on_message(0, 70, promotion());
        assert_eq!(core.role(), Role::Member);
        let start = core.table.newest().config.start;
        assert_eq!(core.fence(), (uid == 5).then_some(start));
        let lost = PeerRecord::Lost {
            peer: NEW,
            named: 5,
        };
        assert_eq!(core.stopped(), (uid == 6).then_some(&lost));
        assert_eq!(core.silent(), uid == 6);
    }
}

/// what one wal of the id said of its disk is not said of the one that a promotion names, whatever its
/// link does. what the named one said before it went stays
#[test]
fn a_ring_waits_for_the_disk_of_the_wal_that_a_promotion_names() {
    for (uid, linked) in [(6, true), (6, false), (5, true), (5, false)] {
        let mut core = small(200, &[]);
        let holds = |upto, uid, fence| Heartbeat {
            durable: upto,
            uid,
            ..beat(12, fence)
        };
        let noops = (2..12).map(|s| (s, Value::Noop));
        let ops = [add(NEW), remove(70)].into_iter().zip(0..);
        let ops = ops.map(|(op, s)| (s, Value::Config(change(s, s as u32, op))));
        core.on_message(0, 900, explicit(ops.chain(noops).collect()));
        core.on_hello(0, NEW, Life { uid, ..EMPTY })
            .expect("no name yet");
        hear(&mut core, 0, NEW, holds(12, uid, None));
        core.drain();
        core.wal_durable();
        core.tick(50);
        // node 900 has the log, and not yet on its disk
        assert_eq!((core.cursor(), core.retiring()), (12, vec![(70, false)]));
        if !linked {
            core.on_link_down(NEW);
        }
        let promoted = Value::Config(change(12, 2, promote(5)));
        core.on_message(60, 900, explicit(vec![(12, promoted)]));
        assert_eq!(core.named_uid(NEW), Some(5));
        hear(&mut core, 60, 900, holds(12, 0, Some(0)));
        assert_eq!(core.retiring(), [(70, uid == 5)], "{uid} {linked}");
        // the word of the named one is what the ring waits for
        core.on_hello(70, NEW, Life { uid: 5, ..EMPTY })
            .expect("the named one");
        hear(&mut core, 70, NEW, holds(12, 5, None));
        assert_eq!(core.retiring(), [(70, true)]);
    }
}

/// r6: a promotion takes the reports of the other wal away, and not that it stopped. what its last link
/// still brings is no sign of life
#[test]
fn a_promotion_of_another_wal_brings_back_no_node_that_left() {
    let mut core = small(70, &[]);
    core.on_message(0, 200, decided(0, add(NEW)));
    core.on_hello(1, NEW, Life { uid: 6, ..EMPTY })
        .expect("no name yet");
    core.heard(NEW, 1);
    core.on_message(2, NEW, Msg::Leaving);
    core.on_message(3, 200, promotion());
    core.heard(NEW, 4);
    core.tick(5);
    assert!(!core.view().contains(&NEW));
}

/// the addition, the first dial, the history of the new node and its promotion in each order, with and
/// without a lease. an open link always has a place and a life, and what comes behind a refusal counts for nothing.
/// so the promotion ends a link to another wal, and no link joins two histories
#[test]
fn a_link_has_its_place_and_its_life_in_each_order() {
    let orders = "adhp adph ahdp ahpd apdh aphd dahp daph dhap hadp hapd hdap";
    let cases = (0..16).flat_map(|leases| [(5, true), (6, true), (5, false)].map(|c| (leases, c)));
    let cases = orders
        .split(' ')
        .flat_map(|o| cases.clone().map(move |c| (o, c)));
    for (order, (leases, (uid, same))) in cases {
        let mut core = small(70, &[]);
        core.cfg.lineage = Some(history());
        let other = birth(&state(&FIVE, &[])).lineage("");
        let theirs = if same { history() } else { other };
        let mut life = Life { uid, ..EMPTY };
        let mut open = false;
        for (i, step) in order.char_indices() {
            let now = 5_000 * (i as u64 + 1);
            core.tick(now);
            for id in [200, 900].into_iter().filter(|_| leases >> i & 1 == 1) {
                hear(&mut core, now, id, beat(0, Some(0)));
            }
            let done = |step| order[..=i].contains(step);
            match step {
                'a' => core.on_message(now, 200, decided(0, add(NEW))),
                'p' => core.on_message(now, 200, promotion()),
                // it closes its links, and says it in its next hello
                'h' => {
                    life.lineage = Some(theirs);
                    core.on_link_down(NEW);
                    open = false;
                }
                _ => {}
            }
            let refused = |out: &Output| matches!(out, Output::Refused { peer: NEW, .. });
            open &= !core.drain().iter().any(refused);
            let at = format!("{order} {leases:04b} {uid} {same}, step {i}");
            // the owner of the links drops what comes behind an end, and the core what comes behind a refusal
            if order[..i].contains('d') && step != 'h' {
                let word = Heartbeat {
                    uid,
                    ..beat(1, None)
                };
                hear(&mut core, now, NEW, word);
                let counts = open && life.lineage == Some(history());
                assert_eq!(core.progress(NEW).is_some(), counts, "{at}");
            }
            if done('d') && !open {
                let expected = match () {
                    _ if !done('a') && core.has_quorum(now) => Err("unknown_id"),
                    _ if done('h') && !same => Err("lineage"),
                    _ if done('p') && uid == 6 => Err("lost_log"),
                    _ => Ok(()),
                };
                let verdict = core.on_hello(now, NEW, life);
                assert_eq!(verdict.map_err(|r| r.word()), expected, "{at}");
                open = verdict.is_ok();
            }
            let shown = core.link(NEW).life;
            assert_eq!(shown, open.then_some(life), "{at}");
        }
        assert_eq!(open, uid == 5 && same);
    }
}

/// b2: the open link of the id can lead to another wal than the promotion names. b7: a voter that retires keeps
/// the name of its wal, also when a trim has taken the states that had it
#[test]
fn a_link_to_a_wal_that_the_table_does_not_name_ends() {
    let mut core = small(70, &[]);
    let life = |uid| Life { uid, ..EMPTY };
    core.on_message(0, 200, decided(0, add(NEW)));
    core.on_hello(1, NEW, life(6)).expect("no name yet");
    let mut log = written(&core.drain());
    core.on_message(2, 200, promotion());
    let refusal = Refusal::LostLog {
        named: 5,
        born: None,
    };
    let refused = Output::Refused { peer: NEW, refusal };
    let out = core.drain();
    assert!(out.contains(&refused));
    log.extend(written(&out));
    let still = |core: &mut Core| {
        assert_eq!(core.on_hello(3, NEW, life(6)), Err(refusal));
        assert_eq!(core.on_hello(3, NEW, life(5)), Ok(()));
    };
    still(&mut core);

    let noops = |slots: std::ops::Range<Slot>| explicit(slots.map(|s| (s, Value::Noop)).collect());
    core.on_message(4, 200, noops(2..12));
    let gone = Value::Config(change(12, 2, remove(NEW)));
    core.on_message(4, 200, explicit(vec![(12, gone)]));
    core.on_message(4, 200, noops(13..23));
    assert_eq!(core.retiring(), [(NEW, false)]);
    log.extend(written(&core.drain()));
    core.synced();
    core.trim(23, Some(0));
    still(&mut core);
    // and from the log alone, also when its first part is gone
    log.extend(written(&core.drain()));
    let (head, states, open) = core.checkpoint();
    let mut whole = small(70, &log);
    let mut rest = Core::rebuild(core.cfg.clone(), Some((head, states)), open);
    for again in [&mut whole, &mut rest] {
        assert_eq!(again.retiring(), [(NEW, false)]);
        still(again);
    }

    // the voters that stay hold all of its slots, so nobody links to it any more
    let holds = Heartbeat {
        durable: 23,
        ..beat(23, Some(0))
    };
    for id in [200, 900] {
        hear(&mut core, 3, id, holds.clone());
    }
    core.wal_durable();
    core.tick(1_000);
    assert_eq!(core.retiring(), [(NEW, true)]);
    core.on_message(1_000, 200, noops(23..24));
    core.trim(24, Some(0));
    assert_eq!((core.table.states.len(), core.named_uid(NEW)), (1, None));
}

/// r7: node 3 of four leaves, and node 0 hears only node 1. two are a majority of the new ring and none of
/// the old one, which decides until the new one begins
#[test]
fn the_margin_is_that_of_the_ring_with_the_fewest_votes_to_spare() {
    let log = [WalRecord::joined(0, 0), WalRecord::Born];
    let mut core = Core::rebuild(config(0, state(&[0, 1, 2, 3], &[])), None, log);
    core.on_message(0, 1, decided(0, remove(3)));
    assert!(core.pending_start().is_some());
    for (now, heard, quorum, margin) in [
        (0, [1, 2, 3].as_slice(), true, (1, 0)),
        (10_000, &[1], false, (-1, 2)),
        (20_000, &[1, 2], true, (0, 1)),
    ] {
        for peer in heard {
            hear(&mut core, now, *peer, beat(1, Some(0)));
        }
        let found = (core.has_quorum(now), core.quorum_margin(now));
        assert_eq!(found, (quorum, margin), "{heard:?}");
        assert_eq!(core.newest_votes(now), heard.len().min(2) + 1);
    }
}
