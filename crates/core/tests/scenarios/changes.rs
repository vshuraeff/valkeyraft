//! membership, 12.1. time is virtual, a link takes one millisecond each way.
use super::*;
use valkeyraft_core::ConfigRefusal;
use valkeyraft_core::config::Void;
use valkeyraft_proto::{ChangeId, ConfigChange, Kind, Op};

fn ring(n: u8, lead: u64) -> Sim {
    let mut s = Sim::changing(7, n, lead);
    s.run_for(200);
    s
}

fn address(id: NodeId) -> Op {
    Op::SetAddr {
        id,
        addr: format!("node-{id}:7700"),
    }
}

fn until(s: &mut Sim, ms: u64, what: &str, done: impl Fn(&Sim) -> bool) {
    let end = s.now + ms;
    while !done(s) {
        assert!(s.now < end, "{}", s.describe(what));
        s.run_for(1);
    }
}

#[test]
fn s3_dead_owner_on_an_idle_ring() {
    for lead in [8u64, 64, 512, 16_384] {
        let mut s = ring(3, lead);
        s.power_loss(2, u64::MAX);
        s.run_for(500);
        let start = s.now;
        s.change(0, Op::Remove { id: 2 }).unwrap();
        // one period per range, 256 in flight, two round trips a round.
        // allow a heartbeat for the start and one for the last claims
        let rounds = lead.div_ceil(3).div_ceil(256);
        let budget = 2 * 50 + rounds * 4 + 10;
        until(&mut s, budget, "S3: idle seal", |s| {
            (0..2).all(|i| s.core(i).cursor() >= lead)
        });
        let sealed = s.now;
        assert_eq!(s.history().last().ring_start, lead);
        let id = s.propose(0).unwrap();
        until(&mut s, 2 * 50 + 5, "S3: first write", |s| {
            s.chosen.contains_key(&id)
        });
        eprintln!(
            "S3 lead={lead} seal={} ms first chosen={} ms",
            sealed - start,
            s.now - start
        );
        s.run_for(150);
        s.check_changes();
    }
}

/// 8.3: node 2 is lost for ever, and node 0 settles its slots when it is told to go. the ring {1, 2} would have
/// one living voter, and nothing brings it back
#[test]
fn a_node_that_settles_does_not_leave_a_ring_without_a_majority() {
    let mut s = ring(3, 64);
    s.propose(0).unwrap();
    s.run_for(100);
    s.power_loss(2, u64::MAX);
    s.run_for(1_000);
    s.power_loss(0, 10);
    until(&mut s, 200, "a lease after the restart", |s| {
        s.is_up(0) && s.core(0).has_quorum(s.now)
    });
    assert!(s.nodes[0].uncertain.is_some());
    let order = s.change(0, Op::Remove { id: 0 });
    s.run_for(3_000);
    let last = s.history().last();
    assert_eq!(last.epoch, 0, "one voter of {:?} lives", last.members);
    assert!(matches!(order, Err(ConfigRefusal::NoMajority(few)) if few.alive == 1));
    for i in [0, 1] {
        let id = s.propose(i).unwrap();
        s.run_for(200);
        assert!(s.chosen.contains_key(&id));
    }
    // the lost one goes first
    s.change(0, Op::Remove { id: 2 }).unwrap();
    s.run_for(1_000);
    s.check_changes();
}

#[test]
fn s4_concurrent_changes_have_one_winner_on_every_node() {
    let mut s = ring(3, 8);
    s.change(0, address(1)).unwrap();
    s.change(1, address(2)).unwrap();
    s.run_for(500);
    for node in &s.nodes {
        assert_eq!(node.verdicts.len(), 2);
        assert!(node.verdicts[&0].is_ok());
        assert_eq!(node.verdicts[&1], Err(Void::Superseded));
    }
    s.check_changes();
}

#[test]
fn s9_a_used_id_is_invalid_and_a_removed_id_has_no_claim_in_the_new_ring() {
    let mut s = ring(3, 8);
    // get the votes on the wire before injecting the decision to add an id already in use
    let change = ConfigChange {
        id: ChangeId {
            origin: 0,
            incarnation: 1,
            seq: 100,
        },
        expects: 0,
        op: Op::Add {
            id: 1,
            addr: "again".into(),
            kind: Kind::Data,
        },
    };
    // include the owner's own record. without it the slot is free on that node
    s.hold(
        0,
        vec![Output::Persist(WalRecord::Accept {
            ballot: Ballot::implicit(0),
            owner: 0,
            from: 0,
            to: 1,
            values: vec![(0, Value::Config(change.clone()))],
        })],
    );
    s.process(0);
    s.power_loss(0, u64::MAX);
    for i in [1, 2] {
        s.inject(
            i,
            0,
            Msg::Propose {
                slot: 0,
                value: Value::Config(change.clone()),
                skip_from: 0,
                ring: 0,
            },
        );
        s.process(i);
    }
    assert!(s.ledger.majorities(0).next().is_some());
    s.restart(0);
    s.inject(
        0,
        1,
        Msg::Entries {
            entries: vec![(0, Value::Config(change))],
            noops: vec![],
        },
    );
    s.process(0);
    s.run_for(300);
    for node in &s.nodes {
        assert_eq!(node.verdicts[&0], Err(Void::Invalid));
    }
    s.change(0, Op::Remove { id: 2 }).unwrap();
    s.run_for(600);
    let end = s.history().last().ring_start;
    assert!(end > 0);
    let slot = s.core(0).cursor().max(end);
    let beat = Heartbeat {
        skip: Skip::new(slot, slot + 12),
        ..Default::default()
    };
    s.inject(0, 2, Msg::Heartbeat(beat));
    s.process(0);
    assert_eq!(s.core(0).cursor(), slot);
    assert!(s.ledger.decided.range(slot..).next().is_none());
    s.check_changes();
}

#[test]
fn a_removed_voter_drops_a_decision_that_arrived_before_its_removal() {
    let mut s = ring(3, 8);
    s.partition(&[2]);
    s.run_for(500);
    s.change(0, Op::Remove { id: 2 }).unwrap();
    s.run_for(500);
    let end = s.history().last().ring_start;
    assert_eq!(end, 8);
    let id = s.propose(0).unwrap();
    s.run_for(50);
    assert_eq!(s.chosen_at[&end], id);
    // reorder two real decisions. a vote above the window would be illegal,
    // but an explicit decision can be learned there
    for (step, slot) in [end, 0, end].into_iter().enumerate() {
        s.inject(
            2,
            0,
            Msg::Entries {
                entries: vec![(slot, s.ledger.decided[&slot].clone())],
                noops: vec![],
            },
        );
        s.process(2);
        if step == 0 {
            assert_eq!(s.core(2).highest_held_slot(), Some(end));
        }
    }
    assert_eq!(s.nodes[2].verdicts[&0], Ok(s.history().last().clone()));
    s.power_loss(2, 0);
    s.restart(2);
    s.process(2);
    s.check_changes();
}

#[test]
fn s17_a_stale_leave_returns_the_id_to_the_origin() {
    let mut s = ring(3, 8);
    s.change(0, address(1)).unwrap();
    s.run_for(200);
    let id = ChangeId {
        origin: 0,
        incarnation: 1,
        seq: 80,
    };
    s.inject(2, 0, Msg::Leave { id, expects: 0 });
    s.process(2);
    s.run_for(50);
    assert_eq!(
        s.history().refusals,
        [(2, 0, id, valkeyraft_core::LeaveRefusal::Superseded)]
    );
    let write = s.propose(2).unwrap();
    s.run_for(200);
    assert!(s.chosen.contains_key(&write));
    s.check_changes();
}

#[test]
fn s17_leave_drains_admitted_writes_and_a_cut_rejects_the_queue() {
    for cut in [false, true] {
        let mut s = ring(3, 8);
        if cut {
            s.partition(&[2]);
        }
        let ids: Vec<_> = (0..24).map(|_| s.propose(2).unwrap()).collect();
        let waiting = cut.then(|| s.change(2, address(1)).unwrap());
        if cut {
            s.run_for(500);
        }
        let change = s.change(0, Op::Remove { id: 2 }).unwrap();
        s.run_for(2000);
        assert_eq!(s.history().last().members.len(), 2);
        if cut {
            assert!(s.history().leaves.is_empty());
            // an assigned slot can have been chosen, so the hello says nothing about it
            let queued: Vec<_> = ids
                .iter()
                .filter(|id| !s.proposed.contains_key(id))
                .collect();
            assert!(!queued.is_empty() && queued.len() < ids.len());
            s.nodes[2].core.as_mut().unwrap().on_removed(s.now);
            s.process(2);
            assert!(s.history().unplaced.contains(&waiting.unwrap()));
            for id in ids {
                assert_eq!(
                    s.history().removed.contains(&id),
                    !s.proposed.contains_key(&id)
                );
            }
        } else {
            assert!(s.history().leaves.contains(&(2, change)));
            assert!(
                ids.iter()
                    .all(|id| s.chosen.contains_key(id) && s.history().left.contains(id))
            );
        }
        s.check_changes();
    }
}

#[test]
fn s19_a_revoker_keeps_the_config_accepted_by_a_majority() {
    let mut s = ring(3, 8);
    s.prepared = Some(Vec::new());
    s.lost = Some(|_, _, msg| matches!(msg, Msg::Accepted { .. }));
    s.change(0, address(1)).unwrap();
    s.run_for(1);
    s.lost = None;
    // both other voters have written, but the votes have not arrived
    assert!(s.ledger.majorities(0).next().is_some());
    assert_eq!(s.core(1).cursor(), 0);
    s.power_loss(0, u64::MAX);
    s.run_for(2000);
    assert!(
        s.prepared
            .as_ref()
            .unwrap()
            .iter()
            .any(|p| p.owner == 0 && p.from == 0)
    );
    assert!(s.ledger.majorities(0).any(|(b, _)| b.round > 0));
    assert!(matches!(s.ledger.decided[&0], Value::Config(_)));
    s.restart(0);
    s.run_for(1000);
    // fill the gap below the idle revocations of the restarted owner
    let write = s.propose(0).unwrap();
    s.run_for(500);
    assert!(s.chosen.contains_key(&write));
    s.check_changes();
}

#[test]
fn s20_an_address_takes_one_slot_with_a_dead_owner() {
    let mut s = ring(3, 16_384);
    s.power_loss(2, u64::MAX);
    s.run_for(500);
    // the missing owner's slot has already been revoked
    assert_eq!(s.ledger.decided[&2], Value::Noop);
    s.change(0, address(2)).unwrap();
    let id = s.propose(1).unwrap();
    s.run_for(10);
    let state = s.history().last();
    assert_eq!((state.epoch, state.start, state.ring), (1, 1, 0));
    assert_eq!(s.chosen_at.get(&1), Some(&id));
    assert_eq!(s.core(0).cursor(), 3);
}

/// let the lagging voter hear the head and send its claims, but keep the gap
fn behind(count: u8, lag: NodeId, writer: NodeId) -> Sim {
    let mut s = ring(count, 8);
    s.partition(&[lag]);
    s.run_for(500);
    for _ in 0..8 {
        s.propose(writer);
        s.run_for(100);
    }
    s.hold_entries.insert(lag);
    s.clear_cut();
    s.run_for(150);
    assert!(s.core(lag).cursor() + 8 < s.core(writer).cursor());
    s
}

#[test]
fn s18_a_voter_far_behind_votes_only_in_a_ring_it_knows() {
    let mut s = behind(3, 2, 0);
    s.power_loss(1, u64::MAX);
    let id = s.propose(0).unwrap();
    s.run_for(10);
    assert!(s.chosen.contains_key(&id));
    assert!(s.core(2).cursor() + 8 < s.core(0).cursor());
    // the fourth voter lets the change pass 8.3 with one voter behind
    let mut s = behind(4, 3, 0);
    s.change(0, Op::Remove { id: 2 }).unwrap();
    s.run_for(500);
    let end = s.history().last().ring_start;
    assert!(end > 0 && s.core(0).cursor() >= end);
    assert_eq!(s.core(3).table().0.epoch, 0);
    s.power_loss(1, u64::MAX);
    let id = s.propose(0).unwrap();
    s.run_for(100);
    assert!(s.proposed.contains_key(&id) && !s.chosen.contains_key(&id));
    let slot = s.nodes[0].own[&id];
    // a removed voter can still have a link. its bit must not decide this entry
    s.inject(
        0,
        2,
        Msg::Accepted {
            slot,
            ballot: Ballot::implicit(0),
            skip: Skip::default(),
        },
    );
    s.process(0);
    assert!(!s.chosen.contains_key(&id));
    // the lagging node must also refuse a prepare above its window in the new ring
    s.inject(
        3,
        0,
        Msg::Prepare {
            ballot: Ballot {
                round: 100,
                node: 0,
            },
            owner: 1,
            from: slot,
            to: slot + 3,
            ring: s.history().last().ring,
        },
    );
    s.process(3);
    s.hold_entries.clear();
    s.run_for(3000);
    assert!(s.chosen.contains_key(&id));
    assert_eq!(s.core(3).table().0.epoch, 1);
}

#[test]
fn s23_the_seal_uses_the_claim_of_a_voter_that_has_not_caught_up() {
    for lag in [0, 3] {
        let mut s = behind(4, lag, 1);
        // 40 ms one way, as in 7.3. the four round trips start at delivery
        s.faults.min_delay = 40;
        s.faults.max_delay = 40;
        s.change(1, Op::Remove { id: 2 }).unwrap();
        until(&mut s, 3000, "S23: removal", |s| {
            s.core(1).table().1.is_some()
        });
        let end = s.history().last().ring_start;
        let start = s.now;
        until(&mut s, 4 * 80, "S23: four round trips", |s| {
            (0..4)
                .filter(|i| *i != lag && *i != 2)
                .all(|i| s.core(i).cursor() >= end)
        });
        assert_eq!(s.core(lag).table().0.epoch, 0);
        assert!(s.core(lag).table().1.is_none());
        eprintln!("S23 lag={lag} seal={} ms", s.now - start);
        s.hold_entries.clear();
        s.run_for(3000);
        s.check_changes();
    }
}

#[test]
fn s24_a_lost_claim_gets_a_grace_period_then_the_entry_gets_another_slot() {
    let mut s = ring(3, 64);
    s.prepared = Some(Vec::new());
    // node 2 alone has its proposal for slot 2. the other two voters can settle it as noop
    s.lost = Some(|from, _, _| from == 2);
    let id = s.propose(2).unwrap();
    s.change(0, Op::Remove { id: 1 }).unwrap();
    until(&mut s, 100, "S24: removal", |s| {
        s.core(0).table().1.is_some()
    });
    let end = s.history().last().ring_start;
    let start = s.now;
    let asked = |s: &Sim| {
        s.prepared
            .as_ref()
            .unwrap()
            .iter()
            .any(|p| p.owner == 2 && p.from <= 2 && p.to > 2)
    };
    until(&mut s, 250, "S24: active owner not revoked", asked);
    assert!(s.now >= start + 200, "revoked before SEAL_GRACE");
    until(&mut s, 30, "S24: no decision", |s| {
        s.ledger.decided.contains_key(&2)
    });
    assert_eq!(s.ledger.decided[&2], Value::Noop);
    s.lost = None;
    s.run_for(3000);
    let slots: Vec<_> = s
        .ledger
        .entries()
        .filter(|(_, e)| e.id == id)
        .map(|(slot, _)| slot)
        .collect();
    assert_eq!(slots.len(), 1);
    assert!(slots[0] >= end && s.chosen.contains_key(&id));
    s.check_changes();
}
