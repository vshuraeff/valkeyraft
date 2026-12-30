//! the table of a base that an install, a cut or a restart brings

use super::learner::{add, asking, base, base_asked, participants, says};
use super::*;
use crate::learner::NoTable;

const NEW: NodeId = 901;

#[test]
fn a_repeated_claim_checks_only_new_owner_slots_in_the_window() {
    let mut core = small(70, &[]);
    let checks = |core: &mut Core, from, to| {
        OWNER_CHECKS.set(0);
        let skip = Skip::new(from, to);
        hear(
            core,
            1,
            200,
            Heartbeat {
                skip,
                ..beat(0, Some(0))
            },
        );
        OWNER_CHECKS.get()
    };
    // the owner has slots 1, 4 and 7. a single claim extends both ends, up to the window only.
    assert_eq!(checks(&mut core, 3, 6), 1);
    assert_eq!(checks(&mut core, 0, 15), 2);
    assert_eq!(checks(&mut core, 3, 6), 0);
    assert_eq!(checks(&mut core, 0, 15), 0);
    assert!(!core.settled(10));
    core.decide_explicit(vec![(0, Value::Noop)]);
    assert_eq!(checks(&mut core, 0, 15), 1);
    assert!(core.settled(10));

    // no decision of the middle slot follows from two separate claims
    for (first, second) in [(1, 7), (7, 1)] {
        let mut core = small(70, &[]);
        assert_eq!(checks(&mut core, first, first + 1), 1);
        assert_eq!(checks(&mut core, second, second + 1), 1);
        assert!(!core.settled(4));
        checks(&mut core, 1, 8);
        assert!(core.settled(4));
    }
}

#[test]
fn a_new_wal_or_base_or_ring_starts_a_new_scan() {
    let mut core = small(70, &[]);
    core.peers.get_mut(&200).unwrap().is_of(1);
    core.learn_claim(200, Skip::new(1, 6));
    assert_eq!(core.peers[&200].scanned, 1..6);
    core.peers.get_mut(&200).unwrap().is_of(2);
    assert!(core.peers[&200].scanned.is_empty());

    core.learn_claim(200, Skip::new(1, 6));
    core.decide_explicit((0..7).map(|s| (s, Value::Noop)).collect());
    assert_eq!(core.peers[&200].scanned, 1..6);
    core.trim(7, core.t_eff_at(6));
    assert!(core.peers[&200].scanned.is_empty());
    core.learn_claim(200, Skip::new(7, 11));
    assert_eq!(core.peers[&200].scanned, 7..11);
    core.install(1, table_at(&states(&[]), 20), Some(0));
    assert!(core.peers[&200].scanned.is_empty());

    let mut core = small(900, &[]);
    core.on_message(0, 200, decided(0, remove(70)));
    core.learn_claim(200, Skip::new(1, 10));
    assert_eq!(core.peers[&200].scanned, 1..10);
    core.on_message(1, 200, slots(&[], 1, 10));
    assert_eq!(core.cursor(), 10);
    assert!(core.peers[&200].scanned.is_empty());
    core.learn_claim(200, Skip::new(1, 15));
    assert!(core.settled(10) && core.settled(12) && core.settled(14));
}

fn set_addr(id: NodeId) -> Op {
    let addr = "elsewhere".into();
    Op::SetAddr { id, addr }
}

/// the states of a cluster of IDS with windows of 10 slots, whose slots hold these changes
fn states(ops: &[(Slot, Op)]) -> Vec<ConfigState> {
    let mut all = vec![small(70, &[]).cfg.first_state()];
    for (slot, op) in ops {
        let last = all.last().expect("the first one");
        let next = last.change(*slot, &change(*slot, last.epoch, op.clone()));
        all.push(next.expect("it fits"));
    }
    all
}

/// the slots of a history from `from` on, below `to`
fn slots(ops: &[(Slot, Op)], from: Slot, to: Slot) -> Msg {
    let value = |s| {
        let i = ops.iter().position(|(at, _)| *at == s)?;
        Some(Value::Config(change(s, i as u32, ops[i].1.clone())))
    };
    let values = (from..to).map(|s| (s, value(s).unwrap_or(Value::Noop)));
    explicit(values.collect())
}

fn epochs(core: &Core) -> Vec<u32> {
    let states = core.table.states.iter();
    states.map(|state| state.config.epoch).collect()
}

/// a checkpoint uses the owners at delivery, even after a change of ring
#[test]
fn a_checkpoint_searches_only_above_the_gap() {
    let entry = |s| (s, Value::Entry(numbered(200, s).into()));
    let mut values = vec![
        (0, Value::Config(change(0, 0, remove(70)))),
        entry(1),
        entry(2),
    ];
    values.extend((3..1024).map(|s| (s, Value::Noop)));
    let records = [WalRecord::Decided { values }];
    // recovery walks from the base. in the first ring node 200 owns slot 1, then it owns even slots.
    let mut core = small(200, &records);
    assert_eq!((core.owner(1), core.owner(1024)), (200, 200));
    assert_eq!(core.cursor(), 1024);
    assert_eq!(core.checkpoint_tail(None).count(), 0);
    assert_eq!(core.checkpoint_tail(Some(core.window_end())).count(), 0);
    let head = core.checkpoint().0;
    assert_eq!((head.noop_from, head.max_seen), (2, Some(2)));

    // a trim clears each mark only when its slot goes
    core.trim(2, core.t_eff_at(1));
    assert_eq!((core.after_own, core.last_delivered), (0, Some(2)));
    core.trim(3, core.t_eff_at(2));
    core.drain();
    assert_eq!(core.checkpoint().0.max_seen, None);

    // the higher decision counts for max_seen, but is outside the known window of owners
    // stop before finish adds the local skip claims
    core.decide_explicit(vec![entry(1026), entry(1040)]);
    core.drain();
    assert_eq!(core.checkpoint_tail(None).count(), 2);
    assert_eq!(core.checkpoint_tail(Some(core.window_end())).count(), 1);
    let head = core.checkpoint().0;
    assert_eq!((head.noop_from, head.max_seen), (1027, Some(1040)));
    core.on_message(2, 900, noops(1024..1026));
    assert_eq!((core.after_own, core.last_delivered), (1027, Some(1026)));
    // an install passes both marks and the decision beyond the old window
    core.install(3, table_at(&states(&[(0, remove(70))]), 1050), Some(0));
    core.drain();
    assert_eq!((core.after_own, core.last_delivered), (0, None));
    assert_eq!(core.checkpoint().0.max_seen, None);
}

/// node 200 missed that node 70 left the ring at slot 10. each part of its log from the install on gives the
/// new table, and what it votes, claims and proposes there is by the owners of the new ring
#[test]
fn a_node_that_missed_a_removal_goes_on_in_the_new_ring() {
    let states = states(&[(0, remove(70))]);
    let mut core = small(200, &[]);
    hear(&mut core, 0, 900, beat(0, Some(0)));
    // a proposal and votes in the window of the old ring
    core.propose(0, numbered(200, 1));
    core.on_message(0, 900, propose(5, 0));
    core.on_message(0, 900, propose(8, 0));
    let out = core.drain();
    assert_eq!(placed(&out), [(1, 1)]);
    let mut wal = written(&out);
    core.synced();
    let of = table_at(&states, 12);
    core.install(1, of.clone(), Some(0));
    let out = core.drain();
    // node 70 can hold the only copy of an old slot, until the new ring has them all
    assert_eq!(participants(&out), [70, 900]);
    assert_eq!(core.retiring(), [(70, false)]);
    wal.extend(written(&out));
    let after_base = wal.len();
    let record = WalRecord::Base {
        base: 12,
        t_eff: Some(0),
        config: Some(of.clone()),
    };
    assert!(wal[..after_base].contains(&record));
    // it does not know what became of slot 1, nor who owned what below the base
    assert_eq!(core.claim().from, 12);
    wal.extend(written(&core.drain()));
    // slot 14 has another owner in the old ring
    core.on_message(1, 900, propose(14, 0));
    assert_eq!(answers(&core.drain(), 900), []);
    core.on_message(1, 900, propose(17, 1));
    core.on_message(1, 900, prepare(900, 18, 22, 1));
    core.propose(1, numbered(200, 2));
    let out = core.drain();
    assert_eq!(placed(&out), [(2, 18)]);
    wal.extend(written(&out));
    core.synced();
    core.on_message(1, 900, slots(&[], 12, 18));
    wal.extend(written(&core.drain()));

    let ring = |s: &Slot| (s - 10) % 2;
    for end in after_base..=wal.len() {
        let mut again = small(200, &wal[..end]);
        assert_eq!(
            (again.table(), epochs(&again)),
            ((&states[1], None), vec![0, 1])
        );
        assert_eq!(again.retiring(), [(70, false)]);
        let mut promised = again.slots.iter().filter(|(_, s)| s.promised.round == 9);
        assert!(promised.all(|(s, _)| ring(s) == 1), "of node 900");
        // an own slot that the log leaves out is a noop, and every one of them is of the new ring
        let own = again.decided.iter().filter(|(s, _)| **s >= 18);
        assert!(own.map(|(s, _)| ring(s)).all(|place| place == 0));
        hear(&mut again, 1, 900, beat(0, Some(0)));
        again.propose(1, numbered(200, 3));
        // none is free when the reservation reaches the end of the window
        let slots = placed(&again.drain());
        assert!(slots.iter().all(|(_, s)| *s >= 12 && ring(s) == 0));
        let reserved = |r: &WalRecord| matches!(r, WalRecord::Reserved(to) if *to > 12);
        assert!(!slots.is_empty() || wal[..end].iter().any(reserved));
    }
    assert!(small(200, &wal).checkpoint() == core.checkpoint());

    let closes = |core: &mut Core, durable| {
        let word = Heartbeat {
            durable,
            ..beat(0, Some(0))
        };
        hear(core, 2, 900, word);
        core.synced();
        core.wal_durable();
        core.tick(100);
        core.retiring() == [(70, true)]
    };
    assert_eq!(
        [9, 10].map(|durable| closes(&mut core, durable)),
        [false, true]
    );
    assert_eq!(participants(&core.drain()), [900]);
}

/// four changes between the base and the cursor, then a cut above all of them, with a ring change that is still
/// pending. the node that lived through them, and one that took a file there, hold the same two states from there
/// on
#[test]
fn a_cut_above_several_changes_leaves_the_table_there() {
    let promote = Op::Promote { id: NEW, uid: 5 };
    let ops = [
        (0, remove(70)),
        (12, set_addr(200)),
        (14, add(NEW)),
        (16, promote),
    ];
    let states = states(&ops);
    let mut lived = small(900, &[]);
    lived.on_message(0, 200, slots(&ops, 0, 10));
    lived.on_message(0, 200, slots(&ops, 10, 20));
    let mut log = written(&lived.drain());
    lived.synced();
    let again = small(900, &log);
    assert_eq!(
        (again.table(), epochs(&again)),
        (lived.table(), vec![0, 1, 2, 3, 4])
    );

    // node 200 holds all of the first ring, so node 70 has retired
    let holds = Heartbeat {
        durable: 20,
        ..beat(20, Some(0))
    };
    hear(&mut lived, 0, 200, holds.clone());
    let joined = Heartbeat { uid: 5, ..holds };
    hear(&mut lived, 0, NEW, joined);
    lived.wal_durable();
    lived.tick(50);
    lived.tick(100);
    assert_eq!(lived.retiring(), [(70, true)]);
    lived.trim(20, Some(0));
    log.extend(written(&lived.drain()));

    let mut came = small(900, &[]);
    came.install(0, table_at(&states, 20), Some(0));
    let file = written(&came.drain());
    let from = |log: &[WalRecord]| small(900, log);
    let (lived_again, came_again) = (from(&log), from(&file));
    // the one that took a file has no report of the others, so it still knows whom node 70 was
    for (core, older) in [
        (&mut lived, vec![]),
        (&mut came, vec![0]),
        (&mut { lived_again }, vec![]),
        (&mut { came_again }, vec![0]),
    ] {
        assert_eq!(
            (core.base(), epochs(core)),
            (20, [older, vec![3, 4]].concat())
        );
        assert_eq!(core.table(), (&states[3], Some(&states[4])));
        assert!(core.config_at(20) == table_at(&states, 20));
        // it votes by the ring that begins at slot 26, and its own first slot there is 27
        core.drain();
        core.on_message(100, NEW, propose(28, 2));
        core.on_message(100, 200, propose(26, 1));
        assert_eq!(answers(&core.drain(), 200), []);
        core.on_message(100, 200, slots(&[], 20, 26));
        assert_eq!(core.table(), (&states[4], None));
        assert_eq!([26, 27, 28].map(|s| core.owner(s)), [200, 900, NEW]);
    }
}

/// c5: the node knows the ring of the voter NEW, and misses its removal at slot 12 and a change at 24. it takes a
/// file at 27, so it knows epochs 2 and 4. for it the ring of that voter ends at 25 and not at 22. a trim keeps the
/// state that names the wal, by a slot at which the history has epoch 3
#[test]
fn a_trim_after_a_gap_keeps_the_state_that_names_a_removed_voter() {
    let promote = Op::Promote { id: NEW, uid: 5 };
    let ops = [
        (0, add(NEW)),
        (1, promote),
        (12, remove(NEW)),
        (24, set_addr(200)),
    ];
    let states = states(&ops);
    let mut core = small(900, &[]);
    core.on_message(0, 200, slots(&ops, 0, 10));
    core.on_message(0, 200, slots(&ops, 10, 12));
    core.install(0, table_at(&states, 27), Some(0));
    assert_eq!(epochs(&core), [0, 1, 2, 4]);
    core.on_message(0, 200, slots(&ops, 27, 28));
    let mut log = written(&core.drain());
    core.wal_durable();
    let mut now = 0;
    let mut closes = |core: &mut Core, durable| {
        for id in [70, 200] {
            let word = beat(28, Some(0));
            hear(core, now, id, Heartbeat { durable, ..word });
        }
        now += 100;
        core.tick(now);
        core.retiring() == [(NEW, true)]
    };
    // 22 is the end by the history
    for durable in [21, 22, 24] {
        assert!(!closes(&mut core, durable), "{durable}");
    }
    core.trim(28, Some(0));
    let records = written(&core.drain());
    let marker = ConfigBase {
        at: 24,
        current: states[2].clone(),
        pending: None,
    };
    let trim = WalRecord::Base {
        base: 28,
        t_eff: Some(0),
        config: Some(marker),
    };
    assert_eq!(records, [trim]);
    assert_eq!(table_at(&states, 24).current, states[3]);
    log.extend(records);

    let mut again = small(900, &log);
    again.drain();
    let (head, table, open) = group(&again.cfg, again.checkpoint()).expect("a group");
    let rotated = Core::rebuild(again.cfg.clone(), Some((head, table)), open);
    for core in [&mut core, &mut again, &mut { rotated }] {
        assert_eq!((core.base(), epochs(core)), (28, vec![2, 4]));
        assert_eq!(core.named_uid(NEW), Some(5));
        assert_eq!(core.retiring(), [(NEW, false)]);
        core.drain();
        core.wal_durable();
        assert!(!closes(core, 24) && closes(core, 25));
    }
}

/// c1: a file of another log, a damaged one, or one that knows less than this node
#[test]
fn an_install_refuses_a_table_that_does_not_go_on_from_the_own_one() {
    let ops = [(0, remove(70)), (12, set_addr(200))];
    let states = states(&ops);
    let install = |of: ConfigBase| {
        let mut core = small(900, &[]);
        core.on_message(0, 200, slots(&ops[..1], 0, 10));
        core.on_message(0, 200, slots(&ops[..1], 10, 12));
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            core.install(0, of, Some(0))
        }))
    };
    let good = table_at(&states, 14);
    assert!(install(good.clone()).is_ok());
    type Spoil = fn(&mut ConfigBase, &[ConfigState]);
    let cases: [Spoil; 6] = [
        |of, states| of.current = states[0].clone(),
        |of, states| {
            of.current = ConfigState {
                ring_start: 11,
                ..states[1].clone()
            }
        },
        |of, _| of.current.start = 15,
        |of, _| of.current.lead = 11,
        // a pending ring that nothing below the base decided, and one that is not the next
        |of, _| {
            of.pending = Some(ConfigState {
                epoch: 3,
                start: 24,
                ..of.current.clone()
            })
        },
        |of, _| {
            of.pending = Some(ConfigState {
                epoch: 4,
                start: 23,
                ..of.current.clone()
            })
        },
    ];
    for (case, spoil) in cases.into_iter().enumerate() {
        let mut of = good.clone();
        spoil(&mut of, &states);
        assert!(install(of).is_err(), "case {case}");
    }
}

/// a process with the id of a voter came first, and a node without a list keeps its link. the list of a cut log names
/// the wals, so that link ends. else the voter never gets it, and it can be the only one with a file
#[test]
fn the_list_of_a_cut_log_ends_the_link_of_another_wal() {
    let states = states(&[(0, set_addr(70)), (12, add(NEW))]);
    let birth = birth(&states[0]);
    let named = birth.uid(200).expect("a voter");
    let mut core = asking(None);
    let uid = named + 1;
    let stranger = Life { uid, ..EMPTY };
    core.on_hello(50, 200, stranger).expect("nothing names it");
    let answer = Base {
        log: table_at(&states, 20),
        now: table_at(&states, 24),
        birth: Some(birth.clone()),
        lineage: Some(birth.lineage("")),
    };
    let out = base(&mut core, 50, 70, answer);
    assert_eq!(core.table_wait(), Some(NoTable::Cut { peer: 70, base: 20 }));
    let refusal = Refusal::LostLog { named, born: None };
    assert!(
        out.contains(&Output::Refused { peer: 200, refusal }),
        "{out:?}"
    );
    assert!(core.link(200).life.is_none());
}

/// the log of the cluster begins at slot 20. the new node writes the history and the birth list first, says
/// nothing, and asks for a file. the file brings the table, and the promotion above it the votes
#[test]
fn a_new_node_takes_the_history_and_then_a_base_file() {
    let promote = Op::Promote { id: NEW, uid: 5 };
    let ops = [
        (0, set_addr(70)),
        (12, add(NEW)),
        (22, set_addr(200)),
        (26, promote),
    ];
    let states = states(&ops);
    let birth = birth(&states[0]);
    let lineage = birth.lineage("");
    let answer = Base {
        log: table_at(&states, 20),
        now: table_at(&states, 24),
        birth: Some(birth.clone()),
        lineage: Some(lineage),
    };
    let file = table_at(&states, 24);
    let mut core = asking(None);
    let has = Heartbeat {
        have: Some(24),
        ..beat(24, Some(0))
    };
    hear(&mut core, 50, 70, has.clone());
    let need = Output::NeedBase {
        lowest: 20,
        donors: vec![(70, 24)],
    };
    let history = [
        Output::Lineage(lineage),
        Output::Remember(PeerRecord::Birth(birth.clone())),
    ];
    let out = base(&mut core, 50, 70, answer.clone());
    let first = [&history[..], std::slice::from_ref(&need)].concat();
    assert!(out.starts_with(&first), "{out:?}");
    assert_eq!(core.table_wait(), Some(NoTable::Cut { peer: 70, base: 20 }));

    // one of these gives the file. a newer list takes the place of this one, also while the file comes
    assert_eq!(participants(&out), IDS);
    let later = self::states(&[&ops[..3], &[(24, add(902))]].concat());
    let all = [&IDS[..], &[902]].concat();
    for (from, at, want) in [(200, 25, Some(&all[..])), (70, 24, None), (200, 26, None)] {
        let now = core.now + 10_000;
        for id in [70, 200] {
            hear(&mut core, now, id, beat(24, Some(0)));
        }
        core.drain();
        core.tick(now);
        assert_eq!(base_asked(&core.drain()), [from]);
        let now_there = table_at(&later, at);
        let answer = Base {
            now: now_there,
            ..answer.clone()
        };
        let out = base(&mut core, now, from, answer);
        let changed = |out: &Output| matches!(out, Output::ConfigChanged { .. });
        let told = out.iter().any(changed).then(|| participants(&out));
        assert_eq!(told.as_deref(), want, "{at}");
    }

    // it starts again without a file. the history stands, and it asks in its turn
    let cfg = core.cfg.clone();
    let mut core = Core::recover(cfg.clone(), None, []);
    core.restore_birth([PeerRecord::Birth(birth.clone())]);
    core.on_link_up(100, 70);
    hear(&mut core, 100, 70, has);
    core.tick(100);
    let out = core.drain();
    assert_eq!(base_asked(&out), [70]);
    assert!(!out.iter().any(|out| matches!(
        out,
        Output::Send {
            msg: Msg::Heartbeat(_),
            ..
        }
    )));
    assert!(base(&mut core, 100, 70, answer).starts_with(&[need]));

    core.install(150, file.clone(), Some(0));
    let mut wal = written(&core.drain());
    let record = WalRecord::Base {
        base: 24,
        t_eff: Some(0),
        config: Some(file.clone()),
    };
    assert_eq!(wal, [record]);
    assert_eq!((core.role(), core.table_wait()), (Role::Learner, None));
    core.tick(200);
    let out = core.drain();
    assert!(!last_beat(&out).joined && !out.iter().any(votes_or_claims));
    assert_eq!(
        Core::recover(cfg.clone(), None, wal.clone()).table(),
        core.table()
    );

    core.on_message(200, 70, slots(&ops, 24, 30));
    assert_eq!((core.role(), core.fence()), (Role::Member, Some(36)));
    wal.extend(written(&core.drain()));
    assert!(wal.contains(&WalRecord::joined(36, 0)));
    // the owner of slot 35 in the first ring, and of slot 38 in the second one
    core.on_message(200, 900, propose(35, 0));
    assert_eq!(answers(&core.drain(), 900), []);
    core.on_message(200, 900, propose(38, 4));
    assert!(matches!(
        answers(&core.drain(), 900)[..],
        [Msg::Accepted { slot: 38, .. }]
    ));

    // without the history no file helps
    let mut bare = Core::new(CoreConfig::candidate(NEW, 5));
    let install = std::panic::AssertUnwindSafe(|| bare.install(0, file, Some(0)));
    assert!(std::panic::catch_unwind(install).is_err());
}

/// node 70 answers a new node, and its link ends and comes again. the next answer names it no more, but the file is
/// older and brings it back. what it says over the link that is up counts, and its goodbye before that too,
/// whether that comes before the answer or behind it. the first word of a new link ends the goodbye, also when no
/// list named the node as the link came
#[test]
fn a_member_that_a_file_brings_back_is_heard() {
    let gone = Op::Remove { id: 70 };
    let states = states(&[(0, set_addr(200)), (12, add(NEW)), (24, gone)]);
    let birth = birth(&states[0]);
    let answer = |at| Base {
        log: table_at(&states, 20),
        now: table_at(&states, at),
        birth: Some(birth.clone()),
        lineage: Some(birth.lineage("")),
    };
    for (leaves, relinked) in [
        (None, false),
        (Some(100), false),
        (Some(10_050), false),
        (Some(100), true),
    ] {
        let mut core = asking(None);
        assert_eq!(participants(&base(&mut core, 50, 70, answer(22))), IDS);
        core.on_link_down(70);
        core.on_link_up(60, 70);
        if let Some(at) = leaves.filter(|at| *at < 10_000) {
            core.on_message(at, 70, Msg::Leaving);
        }
        hear(&mut core, 10_000, 200, beat(24, Some(0)));
        core.tick(10_000);
        assert_eq!(base_asked(&core.drain()), [200]);
        if relinked {
            core.on_link_up(10_000, 70);
        }
        let out = base(&mut core, 10_000, 200, answer(40));
        assert_eq!(participants(&out), IDS[1..]);

        if let Some(at) = leaves.filter(|at| *at > 10_000) {
            core.on_message(at, 70, Msg::Leaving);
        }
        core.install(10_100, table_at(&states, 22), Some(0));
        assert!(leaves.is_none() || !core.view().contains(&70));
        let word = Heartbeat {
            uid: 70,
            ..says(24, 2, states[2].digest())
        };
        hear(&mut core, 10_100, 70, word);
        let there = (leaves.is_none() || relinked).then_some(24);
        assert_eq!(core.progress(70).map(|p| p.cursor), there);
    }
}

/// node 70 has cut its log and tells a new node of the last addition. then node 200, which is behind, gives it the
/// table and knows nothing of that member. it stays
#[test]
fn an_older_answer_takes_no_newer_report_back() {
    let last = NEW + 1;
    let states = states(&[(0, set_addr(200)), (12, add(NEW)), (24, add(last))]);
    let birth = birth(&states[0]);
    let answer = |log, now| Base {
        log: table_at(&states, log),
        now: table_at(&states, now),
        birth: Some(birth.clone()),
        lineage: Some(birth.lineage("")),
    };
    let mut core = asking(None);
    let named = |core: &Core| core.participants().iter().any(|(id, _)| *id == last);
    base(&mut core, 50, 70, answer(20, 40));
    assert!(named(&core) && core.table_wait().is_some());
    hear(&mut core, 10_000, 200, beat(22, Some(0)));
    core.tick(10_000);
    assert_eq!(base_asked(&core.drain()), [200]);
    base(&mut core, 10_000, 200, answer(0, 22));
    assert_eq!((core.table_wait(), named(&core)), (None, true));
}

/// two answers of one epoch: the new ring is pending, and it is in effect without node 70. the one of the later slot
/// counts, whichever comes last
#[test]
fn of_two_answers_of_one_epoch_the_later_slot_counts() {
    let gone = Op::Remove { id: 70 };
    let states = states(&[(0, set_addr(200)), (12, add(NEW)), (24, gone)]);
    let birth = birth(&states[0]);
    let answer = |at| Base {
        log: table_at(&states, 20),
        now: table_at(&states, at),
        birth: Some(birth.clone()),
        lineage: Some(birth.lineage("")),
    };
    for (first, second) in [(26, 40), (40, 26)] {
        let mut core = asking(None);
        base(&mut core, 50, 70, answer(first));
        hear(&mut core, 10_000, 200, beat(24, Some(0)));
        core.tick(10_000);
        assert_eq!(base_asked(&core.drain()), [200]);
        base(&mut core, 10_000, 200, answer(second));
        let ids: Vec<NodeId> = core.participants().iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, IDS[1..], "{first}, then {second}");
    }
}

/// the donors of each `NeedBase`
fn needs(out: &[Output]) -> Vec<&[(NodeId, Slot)]> {
    let needs = out.iter().filter_map(|out| match out {
        Output::NeedBase { donors, .. } => Some(&donors[..]),
        _ => None,
    });
    needs.collect()
}

/// node 900 is an arbiter: its log is cut and it has no file, and its link to a node that needs one opens first. the
/// first master with a file is named at its next round, and not a wait later. while nobody has one, and after a donor
/// is named, the need comes once in each wait
#[test]
fn a_donor_that_comes_after_an_arbiter_is_named_at_once() {
    const DONOR: &[(NodeId, Slot)] = &[(70, 24)];
    let states = states(&[(0, set_addr(70)), (12, add(NEW))]);
    let birth = birth(&states[0]);
    let answer = Base {
        log: table_at(&states, 20),
        now: table_at(&states, 24),
        birth: Some(birth.clone()),
        lineage: Some(birth.lineage("")),
    };
    let says = |have| Heartbeat {
        base: 20,
        have,
        ..beat(24, Some(0))
    };
    for table in [false, true] {
        let mut core = match table {
            true => small(200, &[]),
            false => Core::new(CoreConfig::candidate(NEW, 5)),
        };
        let wait = core.cfg.suspect_ms;
        core.tick(0);
        core.on_link_up(0, 900);
        let mut seen = Vec::new();
        for now in (50..=5 * wait).step_by(50) {
            hear(&mut core, now, 900, says(None));
            if now == 3 * wait + 150 {
                core.on_link_up(now, 70);
            }
            if now > 3 * wait + 100 {
                hear(&mut core, now, 70, says(Some(24)));
            }
            core.tick(now);
            let mut out = core.drain();
            // the first answer opens the need of a node without a table, and that of the master comes much later
            if !table && base_asked(&out) == [900] {
                out.extend(base(&mut core, now, 900, answer.clone()));
            }
            for donors in needs(&out) {
                seen.push((now, donors.to_vec()));
            }
        }
        let (empty, named): (Vec<_>, Vec<_>) =
            seen.iter().partition(|(_, donors)| donors.is_empty());
        assert!(named.iter().all(|(_, donors)| donors == DONOR), "{seen:?}");
        let first = named.first().map(|(now, _)| *now);
        assert_eq!(first, Some(3 * wait + 150), "table {table}: {seen:?}");
        assert!(empty.len() >= 2, "it says again that nobody has a file");
        for each in [empty, named] {
            assert!(
                each.windows(2).all(|two| two[1].0 - two[0].0 >= wait),
                "{seen:?}"
            );
        }
    }
}

/// a file whose table names this wal as a voter. it votes from then on, although it never delivered a value. the
/// power fails between the records of the base, of the birth and of the join
#[test]
fn an_install_above_the_own_promotion_joins() {
    let promote = Op::Promote { id: NEW, uid: 5 };
    let states = states(&[(0, add(NEW)), (2, promote)]);
    for at in [8, 20] {
        let first = WalRecord::Base {
            base: 0,
            t_eff: Some(0),
            config: Some(table_at(&states, 0)),
        };
        let mut cfg = CoreConfig::candidate(NEW, 5);
        let birth = birth(&states[0]);
        cfg.lineage = Some(birth.lineage(""));
        let mut core = Core::rebuild(cfg.clone(), None, [first.clone()]);
        core.restore_birth([PeerRecord::Birth(birth)]);
        core.install(0, table_at(&states, at), Some(0));
        let wal = [vec![first], written(&core.drain())].concat();
        assert_eq!(wal[2..4], [WalRecord::Born, WalRecord::joined(12, 0)]);
        assert_eq!((core.fence(), core.silent()), (Some(12), false));
        for end in 2..=4 {
            let mut again = Core::rebuild(cfg.clone(), None, wal[..end].to_vec());
            assert_eq!((again.fence(), again.base()), (Some(12), at));
            assert!(!again.silent());
            assert!(written(&again.drain()).starts_with(&wal[end..4]));
        }
    }
}

/// the log has 10,001 states, a rotation in the middle, and then a cut. what is left of it gives a running
/// core the same table, without the first segment too
#[test]
fn a_group_of_thousands_of_states_gives_the_same_table() {
    let addr = |s: Slot| (s, set_addr(IDS[s as usize % 3]));
    let mut core = small(200, &[]);
    let mut wal = Vec::new();
    let mut half = None;
    for from in (0..10_000).step_by(10) {
        if from == 5_000 {
            core.synced();
            let of = group(&core.cfg, core.checkpoint()).expect("a group");
            assert_eq!(of.1.len(), 5_001);
            half = Some((wal.len(), of));
        }
        let changes = (from..from + 10).map(addr);
        let values = changes.map(|(s, op)| (s, Value::Config(change(s, s as u32, op))));
        core.on_message(0, 900, explicit(values.collect()));
        wal.extend(written(&core.drain()));
    }
    core.trim(6_000, Some(0));
    wal.extend(written(&core.drain()));
    core.synced();
    assert_eq!(
        (core.table.states.len(), core.table().0.epoch),
        (4_001, 10_000)
    );
    let (at, (head, states, open)) = half.expect("a rotation");
    let rest = [open, wal[at..].to_vec()].concat();
    let rest = Core::rebuild(core.cfg.clone(), Some((head, states)), rest);
    for mut again in [small(200, &wal), rest] {
        assert!(again.table == core.table);
        again.drain();
        assert!(again.checkpoint() == core.checkpoint());
    }
}

/// the own removal has a slot that the file passes. the file tells that it had no effect, or what it did
#[test]
fn an_install_ends_a_leave_that_it_passes() {
    let states = states(&[(0, remove(70))]);
    for removed in [false, true] {
        let mut core = small(70, &[]);
        for id in [200, 900] {
            hear(&mut core, 0, id, beat(0, Some(0)));
        }
        core.propose_config(0, change(0, 0, remove(70)))
            .expect("a lease");
        let out = core.drain();
        assert!(out.contains(&Output::Leaving) && core.pending.contains_key(&0));
        let table = if removed { &states[..] } else { &states[..1] };
        core.install(1, table_at(table, 20), Some(0));
        let ended = core.drain().contains(&Output::LeaveEnded);
        assert_eq!((ended, core.leaving.is_none()), (!removed, true));
        let role = [Role::Member, Role::Removed][usize::from(removed)];
        assert_eq!(core.role(), role);
        core.propose(1, numbered(70, 1));
        assert_eq!(placed(&core.drain()).len(), usize::from(!removed));
    }
}

/// r15: a learner begins at the base of its file. nobody waits for a promise of it, so its base ends no
/// revocation below it. that of a voter does
#[test]
fn the_base_of_a_learner_ends_no_revocation() {
    let mut core = small(200, &[]);
    core.on_message(0, 900, slots(&[(1, add(NEW))], 1, 2));
    core.on_message(0, 900, slots(&[], 0, 1));
    core.on_message(0, 900, slots(&[], 2, 3));
    for now in [300, 600] {
        hear(&mut core, now, 900, beat(3, Some(0)));
        core.tick(now);
    }
    assert!(!core.revocations.is_empty(), "node 70 is silent");
    let high = Heartbeat {
        base: 9,
        ..beat(9, None)
    };
    hear(&mut core, 600, NEW, high.clone());
    core.on_message(600, NEW, Msg::Compacted { base: 9 });
    assert!(!core.revocations.is_empty());
    core.on_message(600, 900, Msg::Compacted { base: 9 });
    assert!(core.revocations.is_empty());
}
