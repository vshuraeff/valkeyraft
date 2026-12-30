mod split;

use super::*;
use valkeyraft_core::config::{Base, Birth, First, Member, Role, Void};
use valkeyraft_core::peers::{Dial, Life, Links, PeerRecord, Refusal, Side};
use valkeyraft_core::{Core, CoreConfig, Heartbeat, WalRecord};
use valkeyraft_proto::{ChangeId, ConfigChange, Kind, Lineage, Op, Slot};

fn add(id: NodeId) -> Op {
    Op::Add {
        id,
        addr: format!("learner-{id}:7000"),
        kind: Kind::Data,
    }
}

fn cluster(seed: u64, count: u8, lead: u64) -> Sim {
    let mut s = Sim::changing(seed, count, lead);
    s.run_for(400);
    assert!((0..NodeId::from(count)).all(|i| s.core(i).has_quorum(s.now)));
    s
}

fn until(s: &mut Sim, what: &str, predicate: impl Fn(&Sim) -> bool) {
    let deadline = s.now + 12_000;
    while !predicate(s) && s.now < deadline {
        s.run_for(10);
    }
    assert!(predicate(s), "{}", s.describe(what));
}

fn voters_reach(s: &mut Sim, voters: &[NodeId], slot: Slot) {
    until(s, "O8: a voter is behind", |s| {
        voters
            .iter()
            .all(|&i| s.core(i).cursor() > slot && s.applied(i) > slot)
    });
}

fn write(s: &mut Sim, origin: NodeId, voters: &[NodeId]) -> Slot {
    let id = s.propose(origin).unwrap();
    until(s, "O8: write did not complete", |s| {
        s.chosen.contains_key(&id)
    });
    let slot = s
        .chosen_at
        .iter()
        .find(|(_, entry)| **entry == id)
        .unwrap()
        .0;
    let slot = *slot;
    voters_reach(s, voters, slot);
    slot
}

fn ordered(s: &mut Sim, request: ChangeId) -> Slot {
    until(s, "membership change did not complete", |s| {
        s.history().slot_of(request).is_some_and(|slot| {
            s.nodes[request.origin as usize]
                .verdicts
                .get(&slot)
                .is_some_and(Result::is_ok)
        })
    });
    s.history().slot_of(request).unwrap()
}

pub(super) fn walk(seed: u64, count: u8) {
    let mut s = cluster(seed, count, 8);
    let learner = NodeId::from(count);
    let origin = s.rng.below(u64::from(count)) as NodeId;
    let lost = (origin + 1) % learner;
    let remove = (origin + 2) % learner;
    let before = s.rng.below(2) == 0;
    // no node has the first slots any more, so the new one needs a file
    if Rng::new(seed ^ 0x0004_711b).below(2) == 0 {
        for i in [0, 1].into_iter().cycle().take(4) {
            write(&mut s, i, &(0..learner).collect::<Vec<_>>());
            for node in 0..learner {
                s.take_base(node);
            }
        }
        assert!((0..learner).all(|i| s.core(i).base() > 0));
    }
    let add_in_flight = seed.is_multiple_of(3) || (count == 3 && seed % 3 == 1);
    let start_in = 5 + s.rng.below(100);
    if before {
        s.run_for(start_in);
        s.start_candidate(91);
    }
    let addition = s.change(origin, add(learner)).unwrap();
    let (request, out) = if add_in_flight {
        (addition, None)
    } else {
        let slot = ordered(&mut s, addition);
        let voters: Vec<_> = (0..learner).collect();
        voters_reach(&mut s, &voters, slot);
        if !before {
            s.run_for(start_in);
            s.start_candidate(91);
        }
        until(&mut s, "learner did not learn ADD", |s| {
            s.applied(learner) > slot
        });
        let (op, out) = if seed % 3 == 1 {
            s.power_loss(remove, u64::MAX);
            s.run_for(s.cfgs[0].suspect_ms + 50);
            (Op::Remove { id: remove }, Some(remove))
        } else {
            (
                Op::SetAddr {
                    id: origin,
                    addr: format!("changed-{seed}:7000"),
                },
                None,
            )
        };
        (s.change(origin, op).unwrap(), out)
    };
    assert!(
        s.history().slot_of(request).is_none(),
        "fault missed the open change"
    );
    s.faults = Faults {
        min_delay: 1,
        max_delay: 10,
        drop_ppm: 25_000,
        dup_ppm: 15_000,
        fifo: false,
    };
    // the write that ordered the change can leave before the receiver stops.
    s.power_loss(lost, 50);
    if add_in_flight && !before {
        s.run_for(start_in);
        s.start_candidate(91);
    }
    s.arm_crash(learner);
    s.run_for(300);
    s.heal();
    let slot = ordered(&mut s, request);
    let voters: Vec<_> = (0..learner).filter(|i| Some(*i) != out).collect();
    voters_reach(&mut s, &voters, slot);
    until(&mut s, "O8: a voter did not recover", |s| {
        s.core(lost).fence().is_some()
    });
    let tail = write(&mut s, origin, &voters);
    let live = || voters.iter().copied().chain([learner]);
    until(&mut s, "O8: live members did not quiesce", |s| {
        let cursor = s.core(origin).cursor();
        if cursor <= tail || !live().all(|i| s.core(i).cursor() == cursor && s.applied(i) == cursor)
        {
            return false;
        }
        // a common cursor can precede a decision or the fence of a promoted voter
        let mut later = s.ledger.decided.range(cursor..);
        later.clone().next().is_none()
            || live().all(|i| {
                let core = s.core(i);
                core.max_seen().is_none_or(|slot| slot < cursor)
                    && core.fence().is_none_or(|slot| slot <= cursor)
            }) && later.all(|(&slot, value)| slot > cursor && *value == Value::Noop)
    });
    let cursor = s.core(origin).cursor();
    assert_eq!(s.core(learner).role(), Role::Learner);
    s.check_changes_through(cursor);
}

#[test]
fn add_while_an_owner_is_dead_leaves_the_ring_open() {
    let mut s = cluster(11, 3, 8);
    let learner = s.start_candidate(100);
    assert!(s.core(learner).table_wait().is_some());
    s.power_loss(2, u64::MAX);
    s.cut_pair(0, 2);
    s.cut_pair(1, 2);
    let last = s.history().last().clone();
    let request = s.change(0, add(learner)).expect("S20: ADD admitted");
    until(&mut s, "S20: ADD did not reach both voters", |s| {
        s.history().slot_of(request).is_some_and(|slot| {
            [0, 1]
                .iter()
                .all(|&i| s.nodes[i].verdicts.get(&slot).is_some_and(Result::is_ok))
        })
    });
    let state = s.history().last();
    assert_eq!((state.ring, state.ring_start), (last.ring, last.ring_start));
    let slot = s.history().slot_of(request).unwrap();
    assert_eq!(state.start, slot + 1);
    let probe = write(&mut s, 1, &[0, 1]);
    assert!(probe > slot, "S20: expected a chosen probe after ADD");
    until(&mut s, "learner did not catch up", |s| {
        s.applied(learner) > probe
    });
    assert_eq!(s.core(learner).role(), Role::Learner);
    assert!(s.cfgs[learner as usize].lineage.is_some());
}

/// c5: node 2 misses the removal of node 1 and a change after it, and takes a file above both. node 3 is silent, so
/// node 1 has not retired when node 2 cuts its log
#[test]
fn a_trim_names_a_removed_voter_after_a_gap() {
    let mut s = cluster(7, 4, 10);
    let rest = [0, 3];
    s.partition(&[2]);
    let ops = [
        Op::Remove { id: 1 },
        Op::SetAddr {
            id: 0,
            addr: "elsewhere:7000".into(),
        },
    ];
    for op in ops {
        let request = s.change(0, op).unwrap();
        let slot = ordered(&mut s, request);
        voters_reach(&mut s, &rest, slot);
        until(&mut s, "the ring is pending", |s| {
            rest.iter().all(|i| s.core(*i).table().1.is_none())
        });
    }
    for _ in 0..2 {
        write(&mut s, 0, &rest);
        s.take_base(0);
    }
    s.power_loss(1, u64::MAX);
    s.power_loss(3, u64::MAX);
    // nothing that node 3 says of its disk is on the way to node 2
    s.partition(&[]);
    until(&mut s, "no file", |s| s.core(2).base() > 0);
    let installed = s.core(2).base();
    for _ in 0..2 {
        write(&mut s, 0, &[0, 2]);
        s.take_base(2);
    }
    assert!(s.core(2).base() > installed);
    assert_eq!(s.core(2).retiring(), [(1, false)]);
    let kept = s.core(2).checkpoint().1;
    let kept: Vec<_> = kept.iter().map(|state| state.epoch).collect();
    assert_eq!(kept, [0, 2]);
    s.crash(2, 50);
    until(&mut s, "node 2 is down", |s| s.is_up(2));
    s.rotate(2);
    s.restart(3);
    until(&mut s, "node 1 has not retired", |s| {
        s.core(2).retiring() == [(1, true)]
    });
}

/// a new master is not in the ring of the slot that it still needs, and it is in the pending one
#[test]
fn an_arbiter_keeps_its_votes_for_a_master_of_the_pending_ring() {
    let mut s = Sim::changing(0, DUAL, 64);
    let (arbiter, masters) = (0, [1, 2]);
    assert!(s.arbiter(arbiter));
    s.run_for(400);
    let new = s.start_candidate(100);
    let request = s.change(1, add(new)).unwrap();
    ordered(&mut s, request);
    let probe = write(&mut s, 1, &masters);
    until(&mut s, "the learner is behind", |s| s.applied(new) > probe);
    // its link ends, and until suspect_ms nobody knows that
    s.partition(&[new]);
    s.run_for(200);
    let from = write(&mut s, 1, &masters);
    let promote = Op::Promote { id: new, uid: 100 };
    let request = s.change(1, promote).unwrap();
    s.cut_pair(0, 2);
    s.cut_pair(1, 2);
    // the slots of node 2 wait for a revocation, in small steps because the old ring ends soon after the change
    let deadline = s.now + 12_000;
    while s.core(arbiter).table().1.is_none() {
        assert!(s.now < deadline, "{}", s.describe("no ring is pending"));
        s.run_for(1);
    }
    assert!(!s.core(arbiter).view().contains(&new));
    s.take_base(arbiter);
    let base = s.core(arbiter).base();
    assert!(0 < base && base <= from);
    s.heal();
    until(&mut s, "the new master does not vote", |s| {
        s.history()
            .slot_of(request)
            .is_some_and(|slot| s.core(new).cursor() > slot)
            && s.core(new).role() == Role::Member
    });
}

/// two masters whose link is cut, and an arbiter that hears both. it owns no slot, and it passes the slots of each one
/// on to the other. with Fetch alone, 512 slots in 400 ms, both end 2,500 slots behind the arbiter
#[test]
fn an_arbiter_passes_on_between_two_masters() {
    let mut s = Sim::changing(0, DUAL, 16_384);
    let (arbiter, masters) = (0, [1, 2]);
    assert!(s.arbiter(arbiter));
    s.run_for(400);
    s.cut_pair(1, 2);
    let near = masters.map(|i| [((arbiter, i), 199), ((i, arbiter), 199)]);
    s.slow.extend(near.concat());
    let count = |s: &Sim, kind| s.kinds.get(kind).copied().unwrap_or(0);
    let old = ["prepare", "decide"].map(|kind| count(&s, kind));
    let (end, start) = (s.now + 3_000, s.core(1).cursor());
    s.run_until(end, |s| {
        for i in masters.into_iter().cycle().take(10) {
            s.propose(i);
        }
    });
    let cursors = masters.map(|i| s.core(i).cursor());
    let ahead = s.core(arbiter).cursor();
    println!("{cursors:?} for {ahead} of the arbiter");
    assert!(
        cursors
            .iter()
            .all(|c| *c > start + 1_000 && ahead - c < 600)
    );
    assert!(count(&s, "prepare") == old[0] && count(&s, "decide") > old[1]);
    s.heal();
    s.quiesce(60_000).expect("one log");
    s.check_changes();
}

#[test]
fn writes_complete_with_a_far_behind_and_then_dead_learner() {
    let mut s = cluster(31, 3, 8);
    let learner = 3;
    let request = s
        .change(0, add(learner))
        .expect("ADD admitted before the learner starts");
    until(&mut s, "ADD did not complete", |s| {
        s.history().slot_of(request).is_some()
    });
    s.hold_entries.insert(learner);
    assert_eq!(s.start_candidate(177), learner);
    until(&mut s, "candidate did not take its table", |s| {
        s.core(learner).table_wait().is_none()
    });
    // the hold prevents Fetch answers from supplying the entries it lacks.
    let mut last = write(&mut s, 0, &[0, 1, 2]);
    while last.saturating_sub(s.core(learner).cursor()) <= 16 {
        last = write(&mut s, 0, &[0, 1, 2]);
        assert!(s.now < 12_000, "learner never stayed behind");
    }
    assert!(s.core(0).progress(learner).is_some());
    s.empty_learner(learner, 178);
    last = write(&mut s, 0, &[0, 1, 2]);
    s.hold_entries.remove(&learner);
    s.restart(learner);
    until(&mut s, "learner with another uid did not catch up", |s| {
        s.applied(learner) > last
            && s.core(0)
                .progress(learner)
                .is_some_and(|p| p.uid == s.cfgs[learner as usize].uid)
    });
    assert_eq!(s.core(learner).role(), Role::Learner);
    s.check_changes();
}

/// voters 0 and 1, and a learner that hears 1 alone. 1 passes the slots of 0 on. for those of 1 the learner sees one
/// vote of two, and only a question brings them: 512 slots in 400 ms. the log grows by 320 in that time
#[test]
fn a_learner_of_a_pair_follows_a_master_whose_votes_it_does_not_see() {
    let mut s = cluster(7, 2, 16_384);
    let request = s.change(0, add(2)).expect("ADD admitted");
    let slot = ordered(&mut s, request);
    s.start_candidate(177);
    until(&mut s, "the learner did not learn ADD", |s| {
        s.applied(2) > slot
    });
    s.cut_pair(0, 2);
    s.slow.extend([((1, 2), 199), ((2, 1), 199)]);
    let (end, start) = (s.now + 2_000, s.core(1).cursor());
    let passed = |s: &Sim| s.kinds.get("decide").copied().unwrap_or(0);
    let before = passed(&s);
    s.run_until(end, |s| {
        for _ in 0..2 {
            s.propose(1);
        }
    });
    let behind = s.core(1).cursor() - s.core(2).cursor();
    println!("{behind} slots behind at {}", s.core(1).cursor());
    assert!(behind < 320);
    assert!(s.core(1).cursor() > start + 1_000 && passed(&s) > before);
    s.heal();
    s.quiesce(60_000).expect("one log");
}

#[test]
fn two_adds_and_reuse_of_a_removed_id() {
    let mut s = cluster(17, 3, 8);
    let learner = 3;
    let a = s.change(0, add(learner)).expect("first ADD admitted");
    let b = s.change(1, add(learner)).expect("second ADD admitted");
    until(&mut s, "S9: both admitted ADDs must be decided", |s| {
        [a, b].iter().all(|id| s.history().slot_of(*id).is_some())
    });
    let slots = [
        s.history().slot_of(a).unwrap(),
        s.history().slot_of(b).unwrap(),
    ];
    voters_reach(&mut s, &[0, 1, 2], *slots.iter().max().unwrap());
    for node in &s.nodes {
        let ok = slots
            .iter()
            .filter(|slot| node.verdicts[slot].is_ok())
            .count();
        assert_eq!(ok, 1, "S9: one ADD must take effect");
    }
    let ring = s.history().last().ring;
    let r = s.change(0, Op::Remove { id: learner }).unwrap();
    until(&mut s, "dead learner was not removed", |s| {
        s.history()
            .slot_of(r)
            .is_some_and(|slot| s.nodes[0].verdicts.get(&slot).is_some_and(Result::is_ok))
    });
    let slot = s.history().slot_of(r).unwrap();
    voters_reach(&mut s, &[0, 1, 2], slot);
    assert_eq!(s.history().last().ring, ring);
    let request = s
        .change(1, add(learner))
        .expect("S9: ADD reaches the ordered verdict");
    until(&mut s, "S9: reused id did not reach a verdict", |s| {
        s.history()
            .slot_of(request)
            .is_some_and(|slot| s.nodes[0].verdicts.contains_key(&slot))
    });
    let slot = s.history().slot_of(request).unwrap();
    voters_reach(&mut s, &[0, 1, 2], slot);
    assert!(
        s.nodes
            .iter()
            .all(|node| node.verdicts[&slot] == Err(Void::Invalid))
    );
}

fn change_at(seq: u64, id: NodeId) -> ConfigChange {
    ConfigChange {
        id: ChangeId {
            origin: 0,
            incarnation: 1,
            seq,
        },
        expects: 0,
        op: add(id),
    }
}

fn request_page(sender: &mut Core, now: u64, peer: NodeId) -> Base {
    sender.on_message(now, peer, Msg::BaseReq);
    sender
        .drain()
        .into_iter()
        .find_map(|o| match o {
            Output::Send {
                to,
                msg: Msg::Base(base),
                ..
            } if to == peer => Some(*base),
            _ => None,
        })
        .expect("BaseReq was not answered")
}

/// the birth list of a first state, as if each of its voters had shown its wal
fn birth_of(cfg: &CoreConfig) -> Birth {
    let voters = cfg.base.current.voters();
    Birth {
        first: First::of(&cfg.first_state(), cfg.origin),
        uids: voters.map(|m| (m.id, 20 + u64::from(m.id))).collect(),
    }
}

/// the hello of a born voter of this first state
fn born_life(cfg: &CoreConfig, id: NodeId) -> Life {
    let birth = birth_of(cfg);
    Life {
        uid: birth.uid(id).unwrap(),
        joined: true,
        born: true,
        first: Some(birth.first),
        lineage: Some(birth.lineage(&cfg.cluster)),
    }
}

fn empty_life(uid: u64) -> Life {
    Life {
        uid,
        joined: false,
        born: false,
        first: None,
        lineage: None,
    }
}

/// voter 0 of three, whose cluster has added learner 3
fn sender() -> (Core, Life) {
    let mut cfg = CoreConfig::new(0, 3);
    let life = born_life(&cfg, 0);
    (cfg.uid, cfg.lineage) = (life.uid, life.lineage);
    let mut state = cfg.first_state();
    state.epoch = 1;
    state.start = 1;
    state.next_id = 4;
    state.members.push(Member {
        id: 3,
        kind: Kind::Data,
        addr: "learner-3:7000".into(),
        voting: false,
        uid: None,
    });
    let records = [
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Decided {
            values: vec![(0, Value::Config(change_at(0, 3)))],
        },
        WalRecord::Epoch(state),
    ];
    let mut sender = Core::recover(cfg.clone(), None, records);
    sender.restore_birth([PeerRecord::Birth(birth_of(&cfg))]);
    sender.on_hello(1, 3, empty_life(30)).unwrap();
    sender.drain();
    (sender, life)
}

/// the learner has taken its table
fn sender_with_learner() -> Core {
    let (mut core, donor) = sender();
    let life = Life {
        first: donor.first,
        lineage: donor.lineage,
        ..empty_life(30)
    };
    core.on_hello(2, 3, life).unwrap();
    core.drain();
    core
}

/// the candidate asks node 0 for its table
fn asks(core: &mut Core) -> bool {
    let outs = core.drain();
    outs.iter()
        .any(|o| matches!(o, Output::Send { to: 0, msg, .. } if *msg == Msg::BaseReq))
}

#[test]
fn one_live_link_for_two_processes_of_one_learner() {
    let (mut sender, donor) = sender();
    let mut links = Links::new(0);
    let dial = |run| Dial {
        run,
        dial: 1,
        votes: 0,
    };
    let mut first = Core::new(CoreConfig::candidate(3, 30));
    let mut next = Core::new(CoreConfig::candidate(3, 31));
    let judge = |l: &Links, uid, run| l.judge(3, Side::Dialed, empty_life(uid), dial(run), false);
    judge(&links, 30, 50).unwrap();
    links.opened(3, empty_life(30), dial(50));
    assert_eq!(
        judge(&links, 31, 51).unwrap_err(),
        Refusal::DuplicateId { run: 50 }
    );
    let learn = |core: &mut Core, sender: &mut Core, start| {
        core.on_hello(start, 0, donor).unwrap();
        core.on_message(
            start + 1,
            0,
            Msg::Heartbeat(Heartbeat {
                epoch: 1,
                uid: donor.uid,
                ..Heartbeat::default()
            }),
        );
        core.tick(start + 2);
        assert!(asks(core));
        let base = request_page(sender, start + 3, 3);
        core.on_message(start + 4, 0, Msg::Base(Box::new(base)));
        assert!(core.table_wait().is_none());
        assert!(core.fence().is_none());
        let lineage = donor.lineage.unwrap();
        assert!(core.drain().contains(&Output::Lineage(lineage)));
    };
    learn(&mut first, &mut sender, 10);
    assert!(next.table_wait().is_some());
    links.ended(3);
    sender.on_link_down(3);
    judge(&links, 31, 51).unwrap();
    links.opened(3, empty_life(31), dial(51));
    sender.on_hello(30, 3, empty_life(31)).unwrap();
    learn(&mut next, &mut sender, 31);
    assert_eq!(first.config_at(0), next.config_at(0));
}

#[test]
fn crash_after_each_record_of_the_candidate_log() {
    let mut s = cluster(29, 3, 8);
    let learner = s.start_candidate(52);
    let request = s.change(0, add(learner)).unwrap();
    ordered(&mut s, request);
    let tail = write(&mut s, 0, &[0, 1, 2]);
    until(&mut s, "learner did not reach the probe", |s| {
        s.applied(learner) > tail
    });
    s.sync_tail(learner);
    let wal = &s.nodes[learner as usize].wal;
    let mut cfg = s.cfgs[learner as usize].clone();
    assert!(cfg.base.current.members.is_empty());
    assert!(cfg.lineage.is_some());
    assert!(matches!(wal.first(), Some(WalRecord::Base { base: 0, .. })));
    assert!(wal.iter().any(|r| matches!(r, WalRecord::Epoch(_))));
    let mut known = std::collections::BTreeSet::new();
    for cut in 0..=wal.len() {
        match cut.checked_sub(1).map(|last| &wal[last]) {
            Some(WalRecord::Decided { values }) => {
                known.extend(values.iter().map(|(slot, _)| *slot))
            }
            Some(WalRecord::Noops { owner, from, to }) => {
                known.extend(s.ledger.owner_slots(*owner, *from, *to));
            }
            _ => {}
        }
        let expected = (0..).find(|slot| !known.contains(slot)).unwrap();
        let mut core = Core::recover(cfg.clone(), None, wal[..cut].iter().cloned());
        assert_eq!(core.table_wait().is_some(), cut == 0, "cut {cut}");
        assert!(
            core.fence().is_none(),
            "crash gave the learner a vote at cut {cut}"
        );
        assert_eq!(
            core.cursor(),
            expected,
            "learner recovery cursor at cut {cut}"
        );
        let seen: Vec<_> = core
            .drain()
            .into_iter()
            .filter_map(|out| match out {
                Output::Deliver { slot, value, .. } => Some((slot, value)),
                _ => None,
            })
            .collect();
        assert_eq!(
            seen.len() as Slot,
            expected,
            "learner replay length at cut {cut}"
        );
        for (at, (slot, value)) in seen.into_iter().enumerate() {
            assert_eq!(slot, at as Slot, "gap in learner replay at cut {cut}");
            assert_eq!(s.ledger.decided.get(&slot), Some(&value), "cut {cut}");
        }
    }
    cfg.lineage = None;
    let core = Core::recover(cfg, None, []);
    assert!(core.table_wait().is_some());
}

#[test]
fn candidate_refuses_a_foreign_birth_list() {
    let (mut member, donor) = sender();
    let base = request_page(&mut member, 10, 3);
    let other: Lineage = [24; 16];
    let spoils: [fn(&mut Base, Lineage); 3] = [
        |base, other| base.lineage = Some(other),
        |base, _| base.birth = None,
        |base, _| base.birth.as_mut().unwrap().uids[1].1 += 1,
    ];
    for spoil in spoils {
        let mut candidate = Core::new(CoreConfig::candidate(3, 30));
        candidate.on_hello(11, 0, donor).unwrap();
        let beat = Heartbeat {
            epoch: 1,
            uid: donor.uid,
            ..Heartbeat::default()
        };
        candidate.on_message(12, 0, Msg::Heartbeat(beat));
        candidate.tick(13);
        assert!(asks(&mut candidate));
        let mut bad = base.clone();
        spoil(&mut bad, other);
        candidate.on_message(14, 0, Msg::Base(Box::new(bad)));
        assert!(candidate.table_wait().is_some());
        assert!(candidate.drain().into_iter().all(|o| !matches!(
            o,
            Output::Lineage(_) | Output::Remember(_) | Output::Persist(WalRecord::Base { .. })
        )));
        candidate.tick(114);
        assert!(asks(&mut candidate));
        candidate.on_message(115, 0, Msg::Base(Box::new(base.clone())));
        assert!(candidate.table_wait().is_none());
        assert_eq!(candidate.config_at(0), base.log);
    }
}

#[test]
fn candidate_asks_another_member_after_its_donor_stops() {
    let mut s = cluster(71, 3, 8);
    let learner = s.start_candidate(90);
    s.lost = Some(|_, _, msg| matches!(msg, Msg::Base(_)));
    let request = s.change(0, add(learner)).unwrap();
    ordered(&mut s, request);
    until(&mut s, "candidate did not ask a member", |s| {
        s.base_requests.contains_key(&learner)
    });
    let donor = s.base_requests[&learner];
    assert!(s.core(learner).table_wait().is_some());
    s.power_loss(donor, u64::MAX);
    s.cut_pair(donor, learner);
    s.lost = None;
    let live: Vec<_> = (0..3).filter(|&i| i != donor).collect();
    let tail = write(&mut s, live[0], &live);
    until(
        &mut s,
        "learner did not catch up from another member",
        |s| s.applied(learner) > tail,
    );
    assert_ne!(s.base_requests[&learner], donor);
    s.clear_cut();
    s.restart(donor);
    until(&mut s, "former donor did not recover", |s| {
        s.core(donor).fence().is_some() && s.applied(donor) > tail
    });
}

fn retiring_voter() -> (Core, CoreConfig) {
    let mut cfg = CoreConfig {
        lead_override: Some(8),
        ..CoreConfig::new(0, 4)
    };
    let life = born_life(&cfg, 0);
    (cfg.uid, cfg.lineage) = (life.uid, life.lineage);
    let mut next = cfg.first_state();
    next.members.pop();
    next.epoch = 1;
    next.ring = 1;
    next.start = 8;
    next.ring_start = 8;
    let remove = ConfigChange {
        op: Op::Remove { id: 3 },
        ..change_at(1, 3)
    };
    let values = std::iter::once((0, Value::Config(remove)))
        .chain((1..8).map(|s| (s, Value::Noop)))
        .collect();
    let mut core = Core::recover(
        cfg.clone(),
        None,
        [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Decided { values },
            WalRecord::Epoch(next),
        ],
    );
    core.restore_birth([PeerRecord::Birth(birth_of(&cfg))]);
    core.drain();
    core.wal_durable();
    core.tick(10);
    for id in [1, 2] {
        core.on_hello(11, id, born_life(&cfg, id)).unwrap();
    }
    core.drain();
    assert_eq!(core.retiring(), [(3, false)]);
    (core, cfg)
}

fn durable_beat(core: &mut Core, at: u64, from: NodeId, durable: Slot) {
    core.on_message(
        at,
        from,
        Msg::Heartbeat(Heartbeat {
            durable,
            cursor: 8,
            joined: true,
            born: true,
            fence: Some(0),
            epoch: 1,
            uid: 20 + u64::from(from),
            ..Heartbeat::default()
        }),
    );
}

#[test]
fn retirement_uses_the_durable_report_across_a_link_end() {
    let (mut core, _) = retiring_voter();
    durable_beat(&mut core, 20, 1, 8);
    core.on_link_down(1);
    durable_beat(&mut core, 21, 2, 8);
    assert_eq!(core.retiring(), [(3, true)]);
}

#[test]
fn retirement_waits_for_a_new_report_after_the_hello() {
    let (mut core, cfg) = retiring_voter();
    durable_beat(&mut core, 20, 1, 8);
    core.on_link_down(1);
    core.on_hello(21, 1, born_life(&cfg, 1)).unwrap();
    durable_beat(&mut core, 22, 2, 8);
    assert_eq!(core.retiring(), [(3, false)]);
    durable_beat(&mut core, 23, 1, 8);
    assert_eq!(core.retiring(), [(3, true)]);
}

#[test]
fn another_digest_at_the_same_epoch_ends_the_link() {
    let mut member = sender_with_learner();
    let (_, pending) = member.table();
    assert!(pending.is_none());
    let config = member.table().0;
    member.on_message(
        10,
        3,
        Msg::Heartbeat(Heartbeat {
            epoch: config.epoch,
            digest: config.digest() ^ 1,
            uid: 30,
            ..Heartbeat::default()
        }),
    );
    assert!(
        member
            .drain()
            .into_iter()
            .any(|out| matches!(out, Output::OtherTable { peer: 3, epoch: 1 }))
    );
    assert_eq!(
        member.on_hello(11, 3, empty_life(30)),
        Err(Refusal::OtherTable { epoch: 1 })
    );
    assert!(member.progress(3).is_none());
}

#[test]
fn a_learner_that_reports_a_fence_does_not_count_for_the_lease() {
    let mut member = sender_with_learner();
    let config = member.table().0;
    let beat = Heartbeat {
        cursor: 1,
        epoch: config.epoch,
        digest: config.digest(),
        joined: true,
        born: true,
        fence: Some(0),
        uid: 30,
        ..Heartbeat::default()
    };
    assert_eq!(member.quorum_votes(10), 1);
    member.on_message(10, 3, Msg::Heartbeat(beat.clone()));
    assert_eq!(member.quorum_votes(10), 1);
    assert!(!member.has_quorum(10));
    member.on_message(11, 1, Msg::Heartbeat(Heartbeat { uid: 21, ..beat }));
    assert!(member.has_quorum(11));
}
