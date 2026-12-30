//! the log of an arbiter ends: its cut, its limit, its jump, and the orders that ask for its base

use std::cell::Cell;

use super::arbiter::{add_arbiter, dual, learner, leave, needs_base, promote, synced};
use super::learner::add;
use super::promote::{applied, ask_for, core, enlist, near, order};
use super::*;
use crate::arbiter::{PromoteRefusal, Uncovered};
use crate::config::NoMajority;
use crate::peers::hears;

/// the arbiter of `dual(2)`
const ARBITER: NodeId = 900;

fn is_full(net: &Net, at: NodeId) -> bool {
    net.cores[&at].log_full() == Some(ARBITER)
}

fn trim_all(net: &mut Net, base: Slot) {
    for core in net.cores.values_mut().filter(|core| core.cursor >= base) {
        core.trim_to(base, Some(0));
    }
}

/// a dual ring whose masters have dropped the log that the arbiter still needs, and one of them has not said what its
/// disk holds
fn behind(change: fn(&mut CoreConfig)) -> (Net, Slot) {
    let mut net = Net::of(&dual(2), change);
    net.run(500);
    net.propose(70);
    synced(&mut net);
    net.stopped.insert(ARBITER);
    for _ in 0..25 {
        net.propose(70);
        net.propose(200);
    }
    core(&mut net, 70).wal_durable();
    net.run(200);
    let base = net.cores[&70].cursor();
    trim_all(&mut net, base);
    net.stopped.remove(&ARBITER);
    net.run(3_000);
    assert_eq!(net.cores[&ARBITER].behind_bases(), Some(base));
    (net, base)
}

/// the masters take no new entry, and all else goes on. the removal of the lost master is the way out
#[test]
fn a_full_arbiter_stops_new_entries_until_the_lost_master_is_removed() {
    let mut net = Net::of(&dual(2), |cfg| {
        near(cfg);
        cfg.arbiter_log_bytes = 100 * VALUE_BYTES as u64;
    });
    net.run(500);
    synced(&mut net);
    net.stopped.insert(200);
    net.run(2_000);
    let mut entries = 0;
    while !is_full(&net, 70) {
        net.propose(70);
        synced(&mut net);
        core(&mut net, ARBITER).trim_arbiter();
        entries += 1;
        assert!(entries < 200);
    }
    let arbiter = &net.cores[&ARBITER];
    assert!(arbiter.base() <= net.cores[&200].durable);
    assert!(arbiter.retained_bytes() >= Some(90 * VALUE_BYTES as u64));
    assert_eq!(
        (arbiter.hold(), net.cores[&70].hold()),
        (Hold::Arbiter, Hold::Seen)
    );
    let (now, id) = (net.now, entry(70).id);
    let master = core(&mut net, 70);
    master.propose(now, entry(70));
    let reason = RejectReason::LogFull(ARBITER);
    assert!(
        master
            .drain()
            .contains(&Output::ProposeRejected { id, reason })
    );

    // a start counts the log before the first heartbeat
    let wal = net.wals[&ARBITER].clone();
    core(&mut net, ARBITER).cfg.arbiter_log_bytes = 90 * VALUE_BYTES as u64;
    net.restart(ARBITER, wal);
    let arbiter = core(&mut net, ARBITER);
    arbiter.tick(now);
    assert_eq!(arbiter.retained_bytes(), Some(arbiter.count_retained()));
    assert_eq!(last_beat(&arbiter.drain()).hold, Hold::Arbiter);
    // its new link was that of a node that does not answer
    net.run(2_000);

    order(&mut net, 70, remove(200));
    net.run(3_000);
    synced(&mut net);
    core(&mut net, ARBITER).trim_arbiter();
    net.run(200);
    let arbiter = &net.cores[&ARBITER];
    assert_eq!(
        arbiter.table().0.owners().map(|m| m.id).collect::<Vec<_>>(),
        [70]
    );
    assert!(arbiter.base() > net.cores[&200].durable && !is_full(&net, 70));
    let entries = |net: &Net| {
        let log = net.delivered[&70].iter();
        log.filter(|v| matches!(v, Value::Entry(_))).count()
    };
    let before = entries(&net);
    net.propose(70);
    assert_eq!(entries(&net), before + 1);
}

#[test]
fn the_limit_ends_below_nine_tenths() {
    let mut arbiter = Core::rebuild(config(ARBITER, dual(2)), None, []);
    // each limit with the count that ends it: the first one below nine tenths
    for (limit, end) in [
        (100, 89),
        (101, 90),
        (9, 8),
        (1, 0),
        (u64::MAX, 16_602_069_666_338_596_453),
    ] {
        arbiter.cfg.arbiter_log_bytes = limit;
        let steps = [
            (limit - 1, false),
            (limit, true),
            (end + 1, true),
            (end, false),
            (limit - 1, false),
        ];
        for (bytes, full) in steps {
            arbiter.retained = Some(bytes);
            arbiter.judge_limit();
            assert_eq!(arbiter.full, full, "{bytes} of {limit}");
        }
    }
    let mut master = Core::rebuild(config(70, dual(2)), None, []);
    master.judge_limit();
    assert_eq!(master.retained_bytes(), None);
}

/// a master that hears no arbiter hears of the limit from the other one. what that one says rests on the word of
/// the arbiter itself, so nothing holds two masters when the arbiter is gone
#[test]
fn a_master_hears_of_the_limit_from_a_voter_that_heard_it() {
    let mut master = Core::rebuild(
        config(70, dual(2)),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    master.tick(0);
    let says = |hold| Heartbeat {
        hold,
        ..beat(0, Some(0))
    };
    for (from, hold, full, own) in [
        (200, Hold::Seen, true, Hold::None),
        (200, Hold::None, false, Hold::None),
        (ARBITER, Hold::Arbiter, true, Hold::Seen),
        (ARBITER, Hold::None, false, Hold::None),
        // only the arbiter can say that
        (200, Hold::Arbiter, false, Hold::None),
    ] {
        hear(&mut master, 0, from, says(hold));
        assert_eq!(
            master.log_full(),
            full.then_some(ARBITER),
            "{from} {hold:?}"
        );
        assert_eq!(master.hold(), own, "{from} {hold:?}");
    }
}

/// each master holds all below its base, but the arbiter does not know it of both. it votes at the head and asks
/// again, and goes on at the base when the other one has said so
#[test]
fn an_arbiter_jumps_over_what_each_master_holds() {
    let (mut net, base) = behind(near);
    let arbiter = &net.cores[&ARBITER];
    assert!(arbiter.cursor() < base && arbiter.base() == 0);
    net.stopped.insert(200);
    net.run(2_000);
    let before = net.delivered[&70].len();
    net.propose(70);
    assert!(net.delivered[&70].len() > before, "it votes at the head");

    net.stopped.remove(&200);
    synced(&mut net);
    net.run(3_000);
    let arbiter = &net.cores[&ARBITER];
    assert_eq!((arbiter.base(), arbiter.behind_bases()), (base, None));
    assert_eq!(arbiter.cursor(), net.cores[&70].cursor());
    let jumps = |r: &&WalRecord| matches!(r, WalRecord::Base { base: at, config: Some(_), .. } if *at == base);
    assert_eq!(net.wals[&ARBITER].iter().filter(jumps).count(), 1);
    // what it has passed goes with the next cut
    let passed = core(&mut net, ARBITER).trim_arbiter();
    assert!(!passed.is_empty() && passed.keys().all(|slot| *slot < base));
    assert!(core(&mut net, ARBITER).trim_arbiter().is_empty());
    // the same from the log
    let wal = net.wals[&ARBITER].clone();
    net.restart(ARBITER, wal);
    net.run(500);
    let arbiter = &net.cores[&ARBITER];
    assert_eq!(
        (arbiter.base(), arbiter.cursor()),
        (base, net.cores[&70].cursor())
    );
    assert!(!needs_base(&core(&mut net, ARBITER).drain()));
}

/// a master is lost while the arbiter waits, and the other one has started again. the arbiter knows the ring, so its votes
/// carry writes for as many windows as they need, and the removal of the lost one ends the wait
#[test]
fn a_waiting_arbiter_votes_far_above_its_own_window() {
    let (mut net, base) = behind(near);
    net.stopped.insert(200);
    net.run(2_000);
    let wal = net.wals[&70].clone();
    net.restart(70, wal);
    net.run(3_000);
    let writes = |net: &mut Net, count: usize| {
        let entries = |net: &Net| {
            let log = net.delivered[&70].iter();
            log.filter(|v| matches!(v, Value::Entry(_))).count()
        };
        let before = entries(net);
        for _ in 0..count {
            net.propose(70);
            synced(net);
            net.run(300);
        }
        assert_eq!(entries(net), before + count);
    };
    writes(&mut net, 100);
    let ends = net.cores[&ARBITER].cursor() + 64;
    assert!(ends < base + 64 && net.cores[&70].cursor() > ends + 2 * 64);
    assert_eq!(net.cores[&ARBITER].behind_bases(), Some(base));
    order(&mut net, 70, remove(200));
    synced(&mut net);
    net.run(3_000);
    assert_eq!(net.cores[&ARBITER].base(), base);
    writes(&mut net, 1);
}

/// no master becomes a voter below the base of an arbiter, and no arbiter above what the disk of a master holds
#[test]
fn a_promotion_asks_for_the_base_of_the_arbiter() {
    let mut net = Net::of(&state(&IDS, &[]), near);
    net.run(500);
    net.propose(70);
    let base = net.cores[&70].cursor();
    trim_all(&mut net, base);
    learner(&mut net, 901, add_arbiter(901));
    let origin = core(&mut net, 70);
    let right = origin.peers[&200].durable;
    assert!(right >= base);
    let above = |durable| {
        let member = 200;
        let arbiter = 901;
        let refusal = PromoteRefusal::StartsAbove {
            arbiter,
            base,
            member,
            durable,
        };
        Err(ConfigRefusal::Promote(refusal))
    };
    origin.peers.get_mut(&200).expect("it is here").durable = base - 1;
    let lists = [
        (vec![], above(Some(base - 1))),
        // another wal of this id
        (vec![(200, 201, base)], above(Some(base - 1))),
        (vec![(200, 200, base)], Ok(())),
    ];
    for (list, result) in lists {
        origin.peers.get_mut(&900).expect("it is here").durables = list;
        assert_eq!(origin.may_promote(901, 901), result);
    }
    origin.peers.get_mut(&200).expect("it is here").durable = right;
    promote(&mut net, 901);
    assert!(
        matches!(
            net.cores[&70].promote_covered(901),
            Err(Uncovered::Below(_))
        ),
        "its disk has not said that it holds the start"
    );
    synced(&mut net);

    // the reply waits for the word of each disk, and for a base of the present link
    let origin = core(&mut net, 70);
    assert_eq!(origin.promote_covered(901), Ok(()));
    assert_eq!(origin.promote_covered(902), Err(Uncovered::Leaves));
    let other = |origin: &mut Core, durable| {
        for peer in origin.peers.values_mut() {
            peer.durables.clear();
        }
        origin.peers.get_mut(&200).expect("it is here").durable = durable;
    };
    other(origin, base - 1);
    let below = PromoteRefusal::StartsAbove {
        arbiter: 901,
        base,
        member: 200,
        durable: Some(base - 1),
    };
    assert_eq!(origin.promote_covered(901), Err(Uncovered::Logs(below)));
    // each later order hears of it too, and first of a voter that is away
    assert_eq!(origin.uncovered(), Some((70, Uncovered::Logs(below))));
    let unproved = |origin: &Core| [70, 200, 900, 901].map(|id| origin.unproved(id));
    assert_eq!(unproved(origin), [false, true, false, false]);
    let view = origin.view.clone();
    // 900 passes on the word of 200, which this node does not hear. it counts for that wal only
    origin.view.remove(&200);
    for (wal, result) in [(201, Err(Uncovered::Logs(below))), (200, Ok(()))] {
        origin.peers.get_mut(&900).expect("it is here").durables = vec![(200, wal, base)];
        assert_eq!(origin.promote_covered(901), result, "{wal}");
        assert_eq!(origin.promote_covered(200), Err(Uncovered::NotHeard));
    }
    other(origin, base - 1);
    origin.view = view.clone();
    origin.view.remove(&900);
    assert_eq!(origin.uncovered(), Some((900, Uncovered::NotHeard)));
    // the arbiter leaves the view, and its word is no proof any more
    origin.view.remove(&901);
    assert_eq!(unproved(origin), [true; 4]);
    origin.view = view;
    let arbiter = origin.peers.get_mut(&901).expect("it is here");
    let holds = std::mem::take(&mut arbiter.durable);
    assert_eq!(unproved(origin), [false, true, false, true]);
    origin.peers.get_mut(&901).expect("it is here").durable = holds;
    other(origin, right);
    assert_eq!(origin.promote_covered(901), Ok(()));
    assert_eq!((origin.uncovered(), unproved(origin)), (None, [false; 4]));
    let (now, life) = (net.now, net.cores[&901].life());
    let origin = core(&mut net, 70);
    origin.on_link_down(901);
    origin.on_hello(now, 901, life).expect("one life");
    assert_eq!(origin.promote_covered(901), Err(Uncovered::NotHeard));
    net.run(500);
    assert_eq!(net.cores[&70].promote_covered(901), Ok(()));
}

/// what node 70 says of itself reaches no other node: it is on its way on a slow link
fn slow(from: NodeId, _: NodeId, msg: &Msg) -> bool {
    from == 70 && matches!(msg, Msg::Heartbeat(_))
}

/// node 70 skips the last slots below the start of the new ring, and at first only its own disk has that. with its loss
/// the others are a majority of the new ring and none of the old one
#[test]
fn a_change_is_covered_when_a_second_disk_has_the_end_of_the_old_ring() {
    let dead = |net: &mut Net, id| {
        net.stopped.insert(id);
        net.run(2_000);
    };
    // the shapes: a new master beside an arbiter, and the removal of a dead node with an arbiter and without one
    let new_master = || {
        let mut net = Net::of(&dual(2), near);
        net.run(500);
        leave(&mut net, 200);
        learner(&mut net, 901, add(901));
        (net, Op::Promote { id: 901, uid: 901 })
    };
    let removal = |kind| {
        move || {
            let mut four = state(&[70, 200, 300, 900], &[]);
            four.members[3].kind = kind;
            let mut net = Net::of(&four, near);
            net.run(500);
            synced(&mut net);
            dead(&mut net, 200);
            (net, remove(200))
        }
    };
    type Shape = Box<dyn Fn() -> (Net, Op)>;
    let shapes: [(&str, Shape, [NodeId; 2], bool); 3] = [
        ("a promotion", Box::new(new_master), [900, 901], true),
        (
            "beside an arbiter",
            Box::new(removal(Kind::Arbiter)),
            [300, 900],
            true,
        ),
        (
            "four masters",
            Box::new(removal(Kind::Data)),
            [300, 900],
            false,
        ),
    ];
    let start = |net: &Net| net.cores[&70].table.newest().config.ring_start;
    for (name, shape, others, arbiter) in &shapes {
        for second in [None, Some(others[0]), Some(others[1])] {
            let case = format!("{name}, {second:?}");
            let (mut net, op) = shape();
            net.lost = slow;
            order(&mut net, 70, op);
            let start = start(&net);
            assert!(net.cores[&70].cursor() >= start, "{case}");
            let below = |net: &Net| others.iter().all(|id| net.cores[id].cursor() < start);
            assert!(below(&net), "{case}");
            let alone = Some(Uncovered::OnlyLog(70));
            let lacks = |net: &Net| net.cores[&70].uncovered().map(|(_, why)| why);
            assert!(net.cores[&70].only_log(), "{case}");
            assert_eq!(lacks(&net), alone.filter(|_| *arbiter), "{case}");
            if let Some(second) = second {
                net.lost = |_, _, _| false;
                net.run(300);
                assert!(net.cores[&second].cursor() >= start, "{case}");
                // it has the log, and its disk has not said so
                assert!(net.cores[&70].only_log(), "{case}");
                core(&mut net, second).wal_durable();
                net.run(200);
                assert!(!net.cores[&70].only_log(), "{case}");
                assert_eq!(lacks(&net), None, "{case}");
            }
            // the disk of node 70 is lost
            net.lost = |_, _, _| false;
            net.stopped.insert(70);
            net.run(10_000);
            assert_eq!(below(&net), second.is_none(), "{case}");
        }
    }
}

/// a voter that nobody else is beside has no second log, and its loss is the end in any case
#[test]
fn a_ring_of_one_voter_has_no_second_log() {
    for kind in [Kind::Data, Kind::Arbiter] {
        let mut two = state(&[70, 900], &[]);
        two.members[1].kind = kind;
        let mut net = Net::of(&two, near);
        net.run(500);
        order(&mut net, 70, remove(900));
        net.run(500);
        let one = &net.cores[&70];
        assert!(one.table().0.ring_start > 0 && one.table().0.voters().count() == 1);
        assert_eq!((one.only_log(), one.uncovered()), (false, None), "{kind:?}");
    }
}

/// a master that has not delivered the promotion yet answers the arbiter with a table that does not name the new voter. so
/// the jump does not ask for its disk, but this voter has joined, and the slot of the promotion is above that base
#[test]
fn a_later_jump_by_an_old_answer_leaves_the_reply_to_a_promotion_right() {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    learner(&mut net, 901, add(901));
    net.lost = |_, to, msg| to == ARBITER && !matches!(msg, Msg::Heartbeat(_));
    for _ in 0..25 {
        net.propose(70);
        net.propose(200);
    }
    applied(&mut net);
    synced(&mut net);
    let base = net.cores[&70].cursor();
    trim_all(&mut net, base);
    let master = core(&mut net, 70);
    let old = Base {
        log: master.config_at(base),
        now: master.config_at(base),
        birth: master.birth().cloned(),
        lineage: master.cfg.lineage,
    };

    assert!(old.now.newest().voters().all(|m| m.id != 901));
    promote(&mut net, 901);
    synced(&mut net);
    assert!(net.cores[&ARBITER].base() < base);
    assert_eq!(net.cores[&70].promote_covered(901), Ok(()));

    takes(&mut net, ARBITER, &old);
    assert_eq!(net.cores[&ARBITER].base(), base);
    net.run(500);
    assert_eq!(net.cores[&70].progress(ARBITER).map(|p| p.base), Some(base));
    assert_eq!(net.cores[&70].promote_covered(901), Ok(()));
}

#[test]
fn a_promotion_beside_an_arbiter_that_is_not_heard_is_refused() {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    learner(&mut net, 901, add(901));
    let origin = core(&mut net, 70);
    assert_eq!(origin.may_promote(901, 901), Ok(()));
    origin.view.remove(&ARBITER);
    let refused = Err(ConfigRefusal::Promote(PromoteRefusal::NotHeard(ARBITER)));
    assert_eq!(origin.may_promote(901, 901), refused);
}

/// the link between two masters is down, and a voter hears both
#[test]
fn a_master_that_another_voter_hears_is_not_removed() {
    for ids in [vec![70, 200], vec![70, 200, 300]] {
        let mut first = state(&[&ids[..], &[ARBITER]].concat(), &[]);
        if ids.len() == 2 {
            first = dual(2);
        }
        let mut net = Net::of(&first, near);
        net.run(500);
        net.lost = |from, to, _| [(70, 200), (200, 70)].contains(&(from, to));
        net.run(2_000);
        let refused = ask_for(&mut net, 70, remove(200));
        let Err(ConfigRefusal::HeardBy { target: 200, by }) = refused else {
            panic!("{refused:?}");
        };
        assert!(by != 70 && by != 200);
        net.stopped.insert(200);
        net.run(2_000);
        assert_eq!(ask_for(&mut net, 70, remove(200)), Ok(()));
    }
}

/// a majority after a removal counts a voter that only another one hears, while that one says that it has votes
#[test]
fn a_voter_behind_a_lost_link_counts_as_alive() {
    let mut net = Net::of(&state(&[70, 200, 300, 400, 900], &[]), near);
    net.run(500);
    synced(&mut net);
    net.stopped.insert(900);
    net.lost = |from, to, _| [(70, 300), (300, 70)].contains(&(from, to));
    net.run(2_000);
    let order = change(9, 0, remove(200));
    assert!(!net.cores[&70].view().contains(&300));
    assert_eq!(net.cores[&70].judge_order(&order), Ok(()));
    net.stopped.insert(300);
    net.run(2_000);
    let refused = net.cores[&70].judge_order(&order);
    assert!(
        matches!(refused, Err(ConfigRefusal::NoMajority(_))),
        "{refused:?}"
    );
}

/// an arbiter behind every base votes at the head, so it counts for the removal of a lost master. it must know the
/// newest ring, or its vote on the change is of another one
#[test]
fn an_arbiter_behind_the_bases_counts_for_a_removal() {
    let (mut net, _) = behind(near);
    net.stopped.insert(200);
    net.run(2_000);
    let master = core(&mut net, 70);
    assert!(master.cursor() - master.peers[&ARBITER].cursor > 32);
    let order = change(9, 0, remove(200));
    // its base rests on a base file, also before the next idle sync
    master.durable = 0;
    assert_eq!(master.judge_order(&order), Ok(()));
    // it has not delivered the change that began this ring
    master.table.states.last_mut().expect("a state").config.ring = 1;
    let refused = master.judge_order(&order);
    assert!(
        matches!(refused, Err(ConfigRefusal::NoMajority(_))),
        "{refused:?}"
    );
}

/// two masters are lost, the others have started again, and the arbiter is a few slots below each base. it cannot jump, so
/// it never gets to the start of the next ring, and that one would have no majority. it does when one log goes on from its
/// cursor to the base of the origin
#[test]
fn an_arbiter_near_the_head_counts_while_a_log_goes_on_from_it() {
    const LOST: [NodeId; 2] = [901, 902];
    const NEW: NodeId = 903;
    let promotion = Op::Promote { id: NEW, uid: 903 };
    let cases = [(remove(LOST[0]), 4, 3), (promotion.clone(), 6, 4)];
    for ((op, voters, needed), goes_on) in cases
        .iter()
        .flat_map(|case| [(case.clone(), false), (case.clone(), true)])
    {
        let mut net = Net::of(&dual(2), near);
        net.run(500);
        for id in LOST {
            learner(&mut net, id, add(id));
            promote(&mut net, id);
        }
        learner(&mut net, NEW, add(NEW));
        net.stopped.insert(ARBITER);
        net.propose(70);
        synced(&mut net);
        let masters = [70, NEW, 200];
        let base = masters.map(|id| net.cores[&id].cursor()).into_iter().min();
        let base = base.expect("three");
        for id in masters.into_iter().take(if goes_on { 2 } else { 3 }) {
            core(&mut net, id).trim_to(base, Some(0));
        }
        net.run(10);
        net.stopped.extend(LOST);
        net.stopped.remove(&ARBITER);
        for id in [70, 200, NEW] {
            let wal = net.wals[&id].clone();
            net.restart(id, wal);
        }
        // nothing brings the arbiter further before the order
        net.lost = |_, to, msg| to == ARBITER && matches!(msg, Msg::Entries { .. });
        net.run(2_000);
        synced(&mut net);
        applied(&mut net);

        let what = format!("{op:?}, goes on {goes_on}");
        let cursor = net.cores[&ARBITER].cursor();
        let origin = core(&mut net, 70);
        assert!(cursor < base && origin.cursor() - cursor < 32, "{what}");
        if op == promotion {
            // the promotion would wait for the two. another voter hears them, and nobody knows how far they are
            let served = LOST.map(|id| (id, hears::VOTES)).to_vec();
            origin.peers.get_mut(&200).expect("a peer").hears = Some(served);
            let arbiter = origin.peers.get_mut(&ARBITER).expect("a peer");
            arbiter.durables.clear();
        }
        let order = change(9, origin.table.newest().config.epoch, op.clone());
        let few = NoMajority {
            alive: needed - 1,
            voters,
            needed,
        };
        let refused = Err(ConfigRefusal::NoMajority(few));
        let expected = if goes_on { Ok(()) } else { refused };
        assert_eq!(origin.judge_order(&order), expected, "{what}");
        // the same when another voter hears it, and the origin does not. a promotion is refused before that
        if voters == 4 {
            let served = vec![(ARBITER, hears::VOTES)];
            let other = origin.peers.get_mut(&200).expect("a peer");
            let list = other.hears.replace(served);
            origin.view.remove(&ARBITER);
            assert_eq!(origin.judge_order(&order), expected, "{what}, not heard");
            origin.view.insert(ARBITER);
            origin.peers.get_mut(&200).expect("a peer").hears = list;
        }
        if !goes_on {
            // a log that ends below the base here leaves a gap, and one without a heartbeat is not known
            let head = origin.cursor();
            // a promotion waits for a silent master
            let rows = [(base - 1, false), (head, true)];
            for (cursor, silent) in rows.into_iter().take(if voters == 4 { 2 } else { 1 }) {
                let other = origin.peers.get_mut(&200).expect("a peer");
                (other.base, other.cursor, other.heartbeat_seen) = (0, cursor, !silent);
                let alive = few.alive - usize::from(silent);
                let refused = Err(ConfigRefusal::NoMajority(NoMajority { alive, ..few }));
                assert_eq!(origin.judge_order(&order), refused, "{what}, {silent}");
            }
            continue;
        }
        net.lost = |_, _, _| false;
        assert_eq!(ask_for(&mut net, 70, op), Ok(()), "{what}");
        net.run(5_000);
        for id in [70, 200, ARBITER] {
            let (now, next) = net.cores[&id].table();
            assert_eq!((now.voters().count(), next), (voters, None), "{what}: {id}");
        }
        net.propose(70);
        let mut log = net.delivered[&ARBITER].iter().rev();
        let last = log.find(|value| **value != Value::Noop);
        assert!(matches!(last, Some(Value::Entry(_))), "{what}");
    }
}

/// two masters are lost and the arbiter waits below each base. the disk of one lost master is known to have all below the
/// bases, and that of the other one is not. the ring after the removal of the known one still names the other one, so the
/// arbiter does not count there. the other way round it does, and then the arbiter jumps and the first removal passes too
#[test]
fn of_two_lost_masters_the_unknown_one_goes_first() {
    const KNOWN: NodeId = 901;
    const UNKNOWN: NodeId = 902;
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    for id in [KNOWN, UNKNOWN] {
        learner(&mut net, id, add(id));
        promote(&mut net, id);
    }
    net.stopped.extend([ARBITER, UNKNOWN]);
    for _ in 0..25 {
        net.propose(70);
        net.propose(200);
    }
    synced(&mut net);
    let masters = [70, 200, KNOWN];
    let base = masters.map(|id| net.cores[&id].cursor()).into_iter().min();
    trim_all(&mut net, base.expect("three"));
    net.run(200);
    net.stopped.insert(KNOWN);
    net.stopped.remove(&ARBITER);
    net.run(3_000);
    assert_eq!(net.cores[&ARBITER].behind_bases(), base);

    let refused = Err(ConfigRefusal::NoMajority(NoMajority {
        alive: 2,
        voters: 4,
        needed: 3,
    }));
    assert_eq!(ask_for(&mut net, 70, remove(KNOWN)), refused);
    let origin = core(&mut net, 70);
    assert_eq!(origin.removal_that_passes(), Some(UNKNOWN));
    // it is there and far behind: the removal of a living one is no advice
    origin.view.insert(UNKNOWN);
    assert_eq!(origin.removal_that_passes(), None);
    origin.view.remove(&UNKNOWN);
    // nobody knows of either: none passes
    let disk = std::mem::take(&mut origin.peers.get_mut(&KNOWN).expect("a peer").durable);
    let lists = [200, ARBITER].map(|id| {
        let peer = origin.peers.get_mut(&id).expect("a peer");
        std::mem::take(&mut peer.durables)
    });
    assert_eq!(origin.removal_that_passes(), None);
    origin.peers.get_mut(&KNOWN).expect("a peer").durable = disk;
    for (id, list) in [200, ARBITER].into_iter().zip(lists) {
        origin.peers.get_mut(&id).expect("a peer").durables = list;
    }

    for id in [UNKNOWN, KNOWN] {
        assert_eq!(ask_for(&mut net, 70, remove(id)), Ok(()), "{id}");
        net.run(5_000);
        assert_eq!(net.cores[&ARBITER].table().0.role(id), Role::Removed);
        assert_eq!(
            net.cores[&70].removal_that_passes().is_some(),
            id == UNKNOWN
        );
    }
    net.propose(70);
    let mut log = net.delivered[&ARBITER].iter().rev();
    let last = log.find(|value| **value != Value::Noop);
    assert!(matches!(last, Some(Value::Entry(_))));
}

/// the arbiter can miss a promotion. a master that is dead then leaves it no way into the new ring, whatever is known of its
/// disk today. so the removal comes first. a ring without an arbiter needs no such order
#[test]
fn a_promotion_beside_an_arbiter_needs_each_master_alive() {
    const NEW: NodeId = 901;
    let promotion = Op::Promote { id: NEW, uid: 901 };
    let three = state(&[70, 200, 300], &[]);
    for (first, new, needed) in [
        (dual(2), add(NEW), true),
        (three.clone(), add_arbiter(NEW), true),
        (three, add(NEW), false),
    ] {
        let what = format!("{new:?}");
        let mut net = Net::of(&first, near);
        net.run(500);
        learner(&mut net, NEW, new);
        let judged = |net: &mut Net| {
            let origin = core(net, 70);
            let epoch = origin.table.newest().config.epoch;
            origin.judge_order(&change(9, epoch, promotion.clone()))
        };
        assert_eq!(judged(&mut net), Ok(()), "{what}");
        // the others hear it
        net.lost = |from, to, _| [(70, 200), (200, 70)].contains(&(from, to));
        net.run(2_000);
        assert!(!net.cores[&70].view().contains(&200), "{what}");
        assert_eq!(judged(&mut net), Ok(()), "{what}, served");
        net.lost = |_, _, _| false;
        net.run(2_000);
        // a new link: it has said nothing yet
        let refused = Err(ConfigRefusal::DeadMaster(200));
        let expected = if needed { refused } else { Ok(()) };
        let peer = |net: &mut Net, seen| {
            let peer = core(net, 70).peers.get_mut(&200).expect("a peer");
            peer.heartbeat_seen = seen;
        };
        peer(&mut net, false);
        assert_eq!(judged(&mut net), expected, "{what}, silent");
        peer(&mut net, true);

        synced(&mut net);
        net.stopped.insert(200);
        net.run(2_000);
        assert_eq!(judged(&mut net), expected, "{what}, dead");
        assert_eq!(ask_for(&mut net, 70, remove(200)), Ok(()), "{what}");
        net.run(3_000);
        applied(&mut net);
        assert_eq!(judged(&mut net), Ok(()), "{what}, removed");
    }
}

/// the order leans on a base whose record no sync has covered yet. that record stands before the accept of the order in
/// the log, and nothing with the order leaves before the sync of both. so a crash takes both or none
#[test]
fn a_removal_never_outlives_the_base_that_it_leans_on() {
    for written in [false, true] {
        let (mut net, old) = behind(near);
        net.stopped.insert(200);
        net.run(2_000);
        for _ in 0..20 {
            net.propose(70);
        }
        net.run(200);
        let master = core(&mut net, 70);
        let base = master.cursor();
        master.trim_to(base, Some(0));
        assert!(master.durable() < base);
        assert_eq!(ask_for(&mut net, 70, remove(200)), Ok(()));
        let now = net.now;
        let master = core(&mut net, 70);
        master.tick(now);
        let outs = master.drain();
        let records = super::written(&outs);
        let at = |found: fn(&WalRecord) -> bool| records.iter().position(found);
        let cut = at(|rec| matches!(rec, WalRecord::Base { .. })).expect("the cut");
        let ordered = |v: &(Slot, Value)| matches!(v.1, Value::Config(_));
        let accept = records.iter().position(
            |rec| matches!(rec, WalRecord::Accept { values, .. } if values.iter().any(ordered)),
        );
        assert!(cut < accept.expect("the order has a slot"));
        let mut early = Vec::new();
        for out in outs.into_iter().filter(Output::early) {
            if let Output::Send { to, msg, .. } = out {
                early.push((to, msg));
            }
        }
        // the crash: what is early has left, and the rest of the batch only when the sync has ended
        for (to, msg) in early.into_iter().filter(|(to, _)| *to == ARBITER) {
            core(&mut net, to).on_message(now, 70, msg);
        }
        let mut log = net.wals[&70].clone();
        if written {
            log.extend(records);
        }
        net.restart(70, log);
        net.run(3_000);
        let master = &net.cores[&70];
        assert_eq!(master.base(), if written { base } else { old });
        let named = master.table().0.voters().any(|m| m.id == 200);
        assert_eq!(
            named, !written,
            "the order is in the log with the base, or nowhere"
        );
    }
}

/// what this master says to a question of the arbiter
fn answer_of(net: &mut Net, master: NodeId) -> Base {
    let now = net.now;
    let master = core(net, master);
    master.on_message(now, ARBITER, Msg::BaseReq);
    let mut sent = master.drain().into_iter();
    let answer = sent.find_map(|out| match out {
        Output::Send {
            msg: Msg::Base(base),
            ..
        } => Some(*base),
        _ => None,
    });
    answer.expect("an answer")
}

/// a promotion among the slots that the arbiter misses can name another wal than the one that it heard as a learner.
/// the report of the old one is of another disk. and the state of the answer says whose list of other disks counts
#[test]
fn a_jump_asks_for_the_wal_that_the_answer_names() {
    const OLD: u64 = 901;
    const NEW: u64 = 902;
    const LOST: (NodeId, u64) = (200, 200);
    let promoted = |uid| Some(Op::Promote { id: 901, uid });
    // the wal of the link of 901, whether it has said that it holds all, the disks in the lists of 70 and of 901, the
    // change in the answer
    type Case<'a> = (
        &'a str,
        u64,
        bool,
        [&'a [(NodeId, u64)]; 2],
        Option<Op>,
        bool,
    );
    let cases: [Case; 11] = [
        (
            "a list of a learner by a newer answer",
            OLD,
            true,
            [&[], &[LOST]],
            Some(add(902)),
            false,
        ),
        (
            "a direct report of the other wal",
            OLD,
            true,
            [&[LOST], &[]],
            promoted(NEW),
            false,
        ),
        (
            "a list with the other wal",
            OLD,
            false,
            [&[LOST, (901, OLD)], &[]],
            promoted(NEW),
            false,
        ),
        (
            "both",
            OLD,
            true,
            [&[LOST, (901, OLD)], &[]],
            promoted(NEW),
            false,
        ),
        (
            "a list with the right one",
            OLD,
            false,
            [&[LOST, (901, NEW)], &[]],
            promoted(NEW),
            true,
        ),
        (
            "a direct report of the right one",
            NEW,
            true,
            [&[LOST], &[]],
            promoted(NEW),
            true,
        ),
        (
            "no other wal",
            OLD,
            true,
            [&[LOST], &[]],
            promoted(OLD),
            true,
        ),
        (
            "a list of a voter that the answer alone names",
            OLD,
            true,
            [&[], &[LOST]],
            promoted(OLD),
            true,
        ),
        (
            "the same from its other wal",
            OLD,
            false,
            [&[(901, NEW)], &[LOST]],
            promoted(NEW),
            false,
        ),
        (
            "a list of a learner",
            OLD,
            true,
            [&[], &[LOST]],
            None,
            false,
        ),
        (
            "a list of a voter that leaves by the answer",
            OLD,
            true,
            [&[LOST], &[]],
            Some(remove(70)),
            true,
        ),
    ];
    for (name, link, direct, lists, op, jumps) in cases {
        let mut net = Net::of(&dual(2), near);
        net.run(500);
        learner(&mut net, 901, add(901));
        net.stopped.insert(ARBITER);
        for _ in 0..25 {
            net.propose(70);
            net.propose(200);
        }
        net.run(200);
        let base = net.cores[&70].cursor();
        trim_all(&mut net, base);
        // the answers are lost, so its question stays open
        net.lost = |_, _, msg| matches!(msg, Msg::Base(_));
        net.stopped.remove(&ARBITER);
        net.run(1_000);
        assert_eq!(net.cores[&ARBITER].behind_bases(), Some(base), "{name}");

        let mut answer = answer_of(&mut net, 70);
        let newest = answer.now.newest();
        answer.now.pending = op.map(|op| {
            let change = change(9, newest.epoch, op);
            newest.change(answer.now.at - 1, &change).expect("it fits")
        });

        let arbiter = core(&mut net, ARBITER);
        let [by_master, by_new] =
            lists.map(|list| list.iter().map(|(id, uid)| (*id, *uid, base)).collect());
        let peer = arbiter.peers.get_mut(&70).expect("a master");
        (peer.durable, peer.durables) = (base, by_master);
        let peer = arbiter.peers.get_mut(&901).expect("the learner");
        (peer.wal, peer.durables) = (Some(link), by_new);
        peer.durable = if direct { base } else { 0 };
        takes(&mut net, ARBITER, &answer);
        assert_eq!(net.cores[&ARBITER].base() == base, jumps, "{name}");
    }
}

/// a new node follows the log while the arbiter hears the masters, and from here on nothing of the log gets to it: they
/// can promote this one, and its own table does not name it
fn unseen_learner(net: &mut Net) {
    let arbiter = net.cores.remove(&ARBITER).expect("a member");
    learner(net, 901, add(901));
    net.cores.insert(ARBITER, arbiter);
    net.lost = |from, to, msg| to == ARBITER && (from == 901 || !matches!(msg, Msg::Heartbeat(_)));
    net.run(500);
}

/// 901 is the third master, all have cut their logs, and the lists of the other two tell the arbiter of its disk. each
/// answer to its question is lost
fn missed_a_voter() -> (Net, Slot) {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    unseen_learner(&mut net);
    promote(&mut net, 901);
    for _ in 0..20 {
        net.propose(70);
    }
    synced(&mut net);
    let base = net.cores[&70].cursor();
    trim_all(&mut net, base);
    net.run(500);
    let arbiter = &net.cores[&ARBITER];
    assert_eq!(arbiter.behind_bases(), Some(base));
    assert!(!arbiter.peers.contains_key(&901));
    for master in [70, 200] {
        let list = &arbiter.peers[&master].durables;
        assert!(
            list.iter()
                .any(|(id, uid, at)| (*id, *uid) == (901, 901) && *at >= base)
        );
    }
    (net, base)
}

/// writes that are on each disk, and each master that is up drops them. returns its base
fn cut_logs(net: &mut Net) -> Slot {
    for _ in 0..20 {
        net.propose(70);
    }
    applied(net);
    synced(net);
    let base = net.cores[&70].cursor();
    trim_all(net, base);
    base
}

/// a node takes the answer of the one that it has asked
fn takes(net: &mut Net, to: NodeId, answer: &Base) {
    let node = core(net, to);
    let asked = node.asks().expect("an open question");
    node.on_base(asked, answer.clone());
}

/// the first answer gets to the arbiter, which then has its table or knows of the new voter
fn first_answer(net: &mut Net) {
    net.lost = |from, to, msg| {
        to == ARBITER && (from == 901 || !matches!(msg, Msg::Heartbeat(_) | Msg::Base(_)))
    };
    let mut steps = 0;
    while !net.cores[&ARBITER].peers.contains_key(&901) {
        net.run(10);
        steps += 1;
        assert!(steps < 1_000, "no answer");
    }
}

/// what the lists said before the answer counts with it, also for a voter that only the answer names
#[test]
fn an_arbiter_jumps_with_the_first_answer_that_names_a_new_voter() {
    let (mut net, base) = missed_a_voter();
    first_answer(&mut net);
    assert_eq!(net.cores[&ARBITER].base(), base);
}

/// the new voter is lost right after that answer, and the others start again, so nobody can tell of its disk any more
#[test]
fn the_ring_goes_on_when_nobody_can_repeat_the_word_of_a_lost_voter() {
    let (mut net, _) = missed_a_voter();
    first_answer(&mut net);
    net.stopped.insert(901);
    net.lost = |_, _, _| false;
    for master in [70, 200] {
        let wal = net.wals[&master].clone();
        net.restart(master, wal);
    }
    net.run(5_000);
    let before = net.delivered[&70].len();
    net.propose(70);
    assert!(net.delivered[&70].len() > before, "the ring is open");
}

/// the word of a voter that only the answer names counts for the wal of the answer, from a list of an open link. an
/// answer that is older than the own table brings nothing
#[test]
fn a_new_voter_counts_by_the_wal_of_the_answer_and_an_open_link() {
    // what the lists of 70 and 200 say of 901, the wal of 901 in the answer, whether the link of 200 has ended, whether
    // the own table is newer and has removed 901
    let word = Some((901, 901));
    for (name, lists, uid, ended, newer, jumps) in [
        ("both lists", [word; 2], Some(901), false, false, true),
        ("one list", [None, word], Some(901), false, false, true),
        ("no list", [None; 2], Some(901), false, false, false),
        (
            "the link has ended",
            [None, word],
            Some(901),
            true,
            false,
            false,
        ),
        ("another wal", [word; 2], Some(902), false, false, false),
        ("no wal in the answer", [word; 2], None, false, false, false),
        (
            "another id",
            [Some((902, 901)); 2],
            Some(901),
            false,
            false,
            false,
        ),
        ("an old answer", [word; 2], Some(901), false, true, false),
    ] {
        let (mut net, base) = missed_a_voter();
        let mut answer = answer_of(&mut net, 70);
        let mut members = answer.now.current.members.iter_mut();
        members.find(|m| m.id == 901).expect("a voter").uid = uid;
        let arbiter = core(&mut net, ARBITER);
        for (master, word) in [70, 200].into_iter().zip(lists) {
            let list = &mut arbiter.peers.get_mut(&master).expect("a master").durables;
            list.retain(|(id, ..)| *id != 901);
            list.extend(word.map(|(id, uid)| (id, uid, base)));
        }
        if ended {
            arbiter.on_link_down(200);
        }
        if newer {
            let own = &mut arbiter.table.states.last_mut().expect("a state").config;
            (own.epoch, own.next_id) = (answer.now.newest().epoch + 1, 902);
            assert!(arbiter.takes_base(&answer.log).is_err());
        }
        takes(&mut net, ARBITER, &answer);
        assert_eq!(net.cores[&ARBITER].base() == base, jumps, "{name}");
    }
}

/// only 901 is left in the view, and the own table still names it as a learner. it is a voter by the answer, so the first
/// one brings the jump
#[test]
fn an_arbiter_counts_the_masters_by_the_answer_in_hand() {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    learner(&mut net, 901, add(901));
    net.stopped.insert(ARBITER);
    promote(&mut net, 901);
    let base = cut_logs(&mut net);
    net.stopped.extend([70, 200]);
    net.lost = |_, to, msg| to == ARBITER && !matches!(msg, Msg::Heartbeat(_));
    net.stopped.remove(&ARBITER);
    net.run(3_000);
    let table = net.cores[&ARBITER].table().0;
    assert!(table.voters().all(|m| m.id != 901));
    let answer = answer_of(&mut net, 901);
    takes(&mut net, ARBITER, &answer);
    assert_eq!(net.cores[&ARBITER].base(), base);
}

/// 901 was removed while the arbiter was away, and it is heard again with a base below the cursor. the own table still
/// counts it, and the answer does not
#[test]
fn a_removed_voter_does_not_keep_an_arbiter_from_its_jump() {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    learner(&mut net, 901, add(901));
    promote(&mut net, 901);
    synced(&mut net);
    net.stopped.insert(ARBITER);
    order(&mut net, 70, remove(901));
    net.run(3_000);
    let base = cut_logs(&mut net);
    net.lost = |_, to, msg| to == ARBITER && !matches!(msg, Msg::Heartbeat(_));
    net.stopped.remove(&ARBITER);
    net.run(3_000);
    let arbiter = &net.cores[&ARBITER];
    assert!(arbiter.view.contains(&901) && arbiter.kind_of(901).is_some());
    assert_eq!(arbiter.behind_bases(), None);
    let answer = answer_of(&mut net, 70);
    takes(&mut net, ARBITER, &answer);
    assert_eq!(net.cores[&ARBITER].base(), base);
}

/// a master that is behind can answer after one that is not. its answer brings its base, and it decides about nobody
#[test]
fn an_older_answer_decides_about_nobody() {
    // 901 follows, votes, and is removed
    const LEARNS: usize = 0;
    const VOTES: usize = 1;
    const GONE: usize = 2;
    // the answers in this order, whether 200 and 901 are known to hold all, and whether the arbiter jumps
    type Answer = (usize, [bool; 2], bool);
    let cases: [(&str, &[Answer]); 6] = [
        (
            "a voter is not taken back",
            &[
                (VOTES, [true, false], false),
                (LEARNS, [true, false], false),
            ],
        ),
        (
            "the older answer brings its base",
            &[(VOTES, [true, false], false), (LEARNS, [true, true], true)],
        ),
        (
            "a newer answer brings a voter",
            &[
                (LEARNS, [false, false], false),
                (VOTES, [true, false], false),
                (VOTES, [true, true], true),
            ],
        ),
        (
            "a removed voter does not count again",
            &[(GONE, [false, false], false), (VOTES, [true, false], true)],
        ),
        (
            "the removal ends the wait",
            &[(VOTES, [true, false], false), (GONE, [true, false], true)],
        ),
        (
            "the oldest one after both",
            &[
                (VOTES, [true, false], false),
                (GONE, [false, true], false),
                (LEARNS, [true, false], true),
            ],
        ),
    ];
    for (name, given) in cases {
        let mut net = Net::of(&dual(2), near);
        net.run(500);
        unseen_learner(&mut net);
        let taken = [LEARNS, VOTES, GONE].map(|state| {
            match state {
                VOTES => promote(&mut net, 901),
                GONE => leave(&mut net, 901),
                _ => {}
            }
            cut_logs(&mut net);
            answer_of(&mut net, 70)
        });
        let mut newest = 0;
        for (at, known, jumps) in given {
            let answer = &taken[*at];
            // the pause before the next question is over
            net.run(3_000);
            let arbiter = core(&mut net, ARBITER);
            assert!(arbiter.behind_bases().is_some(), "{name}");
            let hold = |known| if known { taken[GONE].log.at } else { 0 };
            let [by_200, by_901] = known.map(hold);
            let peer = arbiter.peers.get_mut(&70).expect("a master");
            peer.durables = vec![(200, 200, by_200), (901, 901, by_901)];
            let peer = arbiter.peers.get_mut(&200).expect("a master");
            (peer.durable, peer.durables) = (by_200, Vec::new());
            takes(&mut net, ARBITER, answer);
            let arbiter = &net.cores[&ARBITER];
            assert_eq!(arbiter.base() == answer.log.at, *jumps, "{name}");
            newest = newest.max(*at);
            // the links go by the same state, and a jump brings the table of its answer beside it
            let linked = arbiter.peers.contains_key(&901);
            assert_eq!(linked, newest != GONE || *jumps && *at != GONE, "{name}");
        }
    }
}

/// the own table of a new arbiter does not name it, so it has its kind from an answer. an older one does not name it, and
/// it would go on as a node with data
#[test]
fn an_older_answer_does_not_take_the_kind_of_a_new_arbiter() {
    let mut net = Net::of(&state(&IDS, &[]), near);
    net.run(500);
    let older = answer_of(&mut net, 70);
    net.lost = |_, to, msg| to == 901 && !matches!(msg, Msg::Heartbeat(_) | Msg::Base(_));
    enlist(&mut net, 901);
    order(&mut net, 70, add_arbiter(901));
    net.link(901);
    net.run(1_000);
    net.lost = |_, to, msg| to == 901 && !matches!(msg, Msg::Heartbeat(_));
    // it hears of another change, and asks again
    order(&mut net, 70, add(902));
    net.run(1_000);
    let arbiter = &net.cores[&901];
    assert_eq!((arbiter.kind_of(901), arbiter.arbiter()), (None, true));
    takes(&mut net, 901, &older);
    assert!(net.cores[&901].arbiter());
}

/// an answer is not kept, so a list that comes after it counts with the answer to the next question
#[test]
fn a_list_after_the_answer_brings_the_jump_with_the_next_one() {
    let (mut net, base) = missed_a_voter();
    let arbiter = core(&mut net, ARBITER);
    for master in [70, 200] {
        let list = &mut arbiter.peers.get_mut(&master).expect("a master").durables;
        list.retain(|(id, ..)| *id != 901);
    }
    let answer = answer_of(&mut net, 70);
    let now = net.now;
    let arbiter = core(&mut net, ARBITER);
    for master in [70, 200] {
        arbiter.on_message(now, master, Msg::Base(answer.clone().into()));
    }
    assert_eq!(arbiter.base(), 0);
    let pause = arbiter.cfg.lease_ms + arbiter.cfg.heartbeat_ms;
    net.lost = |from, _, _| from == 901;
    net.run(pause);
    assert_eq!(net.cores[&ARBITER].base(), base);
}

/// the arbiter was away while 901 took the place of 200 and both masters cut their logs. then 70 is lost, and only 901
/// can tell what its disk held
#[test]
fn an_arbiter_hears_of_a_lost_master_from_one_that_came_while_it_was_away() {
    for (known, restarted) in [(false, false), (false, true), (true, false), (true, true)] {
        let name = format!("its table names 901: {known}, it has restarted: {restarted}");
        let mut net = Net::of(&dual(2), near);
        net.run(500);
        if known {
            learner(&mut net, 901, add(901));
        } else {
            unseen_learner(&mut net);
        }
        let promote = Op::Promote { id: 901, uid: 901 };
        ask_for(&mut net, 70, promote).expect("it fits");
        net.stopped.insert(ARBITER);
        net.run(3_000);
        leave(&mut net, 200);
        for _ in 0..20 {
            net.propose(70);
        }
        synced(&mut net);
        let base = net.cores[&901].cursor();
        trim_all(&mut net, base);
        net.stopped.insert(70);
        // it hears nobody any more, so it takes a link from 901
        net.run(2_000);
        let arbiter = &net.cores[&ARBITER];
        assert_eq!(arbiter.kind_of(901).is_some(), known, "{name}");
        assert!(arbiter.cursor() < base, "{name}");
        net.lost = |_, _, _| false;
        if restarted {
            let wal = net.wals[&ARBITER].clone();
            net.restart(ARBITER, wal);
        } else {
            net.stopped.remove(&ARBITER);
        }
        if !known && !restarted {
            for (at, other) in [(ARBITER, 901), (901, ARBITER)] {
                let (now, life) = (net.now, net.cores[&other].life());
                core(&mut net, at)
                    .on_hello(now, other, life)
                    .expect("one life");
            }
        }
        net.run(5_000);
        assert_eq!(net.cores[&ARBITER].base(), base, "{name}");
        let before = net.delivered[&901].len();
        net.propose(901);
        assert!(
            net.delivered[&901].len() > before,
            "the ring is open: {name}"
        );
    }
}

/// the arbiter was away when a third master came into the ring, and then a master is lost whose last report is below the
/// bases of the others
fn missed_a_ring() -> (Net, Slot) {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    learner(&mut net, 901, add(901));
    let promote = Op::Promote { id: 901, uid: 901 };
    ask_for(&mut net, 70, promote).expect("it fits");
    net.stopped.insert(ARBITER);
    net.run(3_000);
    assert_eq!(net.cores[&901].role(), Role::Member);
    for _ in 0..20 {
        net.propose(70);
    }
    core(&mut net, 70).wal_durable();
    core(&mut net, 901).wal_durable();
    net.run(200);
    let base = net.cores[&70].cursor();
    trim_all(&mut net, base);
    net.stopped.insert(200);
    net.stopped.remove(&ARBITER);
    net.run(5_000);
    (net, base)
}

/// it waits for the report of the lost master, and until its jump it does not know the ring, so it gives no vote there.
/// the removal needs that vote. only the lost master with its log ends this
#[test]
fn an_arbiter_that_missed_a_ring_change_waits_for_a_lost_master() {
    let (mut net, base) = missed_a_ring();
    for back in [false, true] {
        if back {
            net.stopped.remove(&200);
            net.run(3_000);
            synced(&mut net);
        } else {
            assert_eq!(net.cores[&ARBITER].behind_bases(), Some(base));
            assert_eq!(ask_for(&mut net, 70, remove(200)), Ok(()));
        }
        net.run(5_000);
        let named = net.cores[&70].table().0.voters().any(|m| m.id == 200);
        assert_eq!(
            named, !back,
            "the removal passes with the log of the lost master alone"
        );
        assert_eq!(net.cores[&ARBITER].behind_bases().is_some(), !back);
    }
}

/// 901 beside three masters. it votes, and none of the log has got to it, so its own table does not name it
fn unaware_voter(kind: Kind) -> Net {
    let mut net = Net::of(&state(&IDS, &[]), near);
    net.run(500);
    net.lost = |_, to, msg| to == 901 && !matches!(msg, Msg::Heartbeat(_) | Msg::Base(_));
    enlist(&mut net, 901);
    let addr = "h:901".into();
    order(
        &mut net,
        70,
        Op::Add {
            id: 901,
            addr,
            kind,
        },
    );
    net.link(901);
    net.run(1_000);
    order(&mut net, 70, Op::Promote { id: 901, uid: 901 });
    net.run(3_000);
    let table = net.cores[&70].table();
    assert!(table.1.is_none() && table.0.voters().count() == 4);
    let new = &net.cores[&901];
    assert_eq!((new.kind_of(901), new.kind()), (None, Some(kind)));
    net
}

/// starts it again with all that it has written
fn again(net: &mut Net, id: NodeId) {
    let wal = net.wals[&id].clone();
    net.restart(id, wal);
}

thread_local! {
    static LAST: Cell<(NodeId, Slot)> = const { Cell::new((0, 0)) };
}

/// the change of this node is decided. a master is lost with its last vote for it, so its slots below the start are open
/// and the change is not in effect
fn decided_and_lost(net: &mut Net, at: NodeId, op: Op, gone: NodeId) {
    LAST.set((gone, net.cores[&at].free_slot().expect("an own slot")));
    net.lost = |from, to, msg| match (LAST.get(), msg) {
        ((gone, last), Msg::Accepted { slot, .. }) if from == gone => *slot > last,
        ((gone, _), Msg::Heartbeat(_) | Msg::Base(_)) => from == gone,
        ((gone, _), _) => from == gone || to == 901,
    };
    ask_for(net, at, op).expect("it fits");
    net.run(20);
    net.stopped.insert(gone);
    for id in IDS.into_iter().filter(|id| *id != gone) {
        assert!(net.cores[&id].table().1.is_some(), "{id} knows the change");
    }
}

/// writes that each master has on its disk, and says so
fn on_each_disk(net: &mut Net) -> Slot {
    for _ in 0..5 {
        net.propose(70);
    }
    applied(net);
    synced(net);
    net.run(500);
    let disk = |id: &NodeId| net.cores[id].cursor();
    IDS.iter().map(disk).min().expect("three")
}

/// a write at this node has its slot, and the change that is under way is in effect
fn goes_on(net: &mut Net, at: NodeId, name: &str) {
    net.lost = |_, _, _| false;
    net.delivered.values_mut().for_each(Vec::clear);
    net.run(5_000);
    net.propose(at);
    net.run(3_000);
    let core = &net.cores[&at];
    let mut log = net.delivered[&at].iter();
    let write = log.any(|value| matches!(value, Value::Entry(_)));
    assert!(write, "{name}: no write");
    assert!(core.table().1.is_none(), "{name}: the change has no end");
}

/// its removal is decided and not in effect, so three of four votes are needed below its start. then a master is lost
#[test]
fn an_arbiter_that_is_told_of_its_removal_jumps_while_its_vote_is_needed() {
    for restarted in [false, true] {
        let mut net = unaware_voter(Kind::Arbiter);
        let base = on_each_disk(&mut net);
        decided_and_lost(&mut net, 70, remove(901), 900);
        net.run(1_000);
        // by the state in force alone: its own table and the newest state do not name it
        let arbiter = &net.cores[&901];
        assert_eq!(arbiter.known_kind(901), Some(Kind::Arbiter));
        trim_all(&mut net, base);
        net.run(1_000);
        if restarted {
            again(&mut net, 901);
        }
        goes_on(&mut net, 70, &format!("restarted: {restarted}"));
    }
}

/// the same for a master. it asks for a base file only when it knows that it has data
#[test]
fn a_master_that_is_told_of_its_removal_asks_for_a_file() {
    let mut net = unaware_voter(Kind::Data);
    let base = on_each_disk(&mut net);
    decided_and_lost(&mut net, 70, remove(901), 900);
    trim_all(&mut net, base);
    net.run(1_000);
    let back = &net.cores[&901];
    assert!(back.behind_bases().is_none() && back.need_base.is_some());
}

/// 70 is past the start of the ring without the arbiter, and its answer names it nowhere. it keeps the place of the
/// arbiter, because the other two lack slots below the start. then 70 is lost, and the two need the vote
#[test]
fn an_answer_from_past_its_removal_does_not_take_the_kind_of_an_arbiter() {
    // whether the other two know the change, whether the arbiter has started again
    for (known, restarted) in [(true, false), (true, true), (false, false), (false, true)] {
        let name = format!("the others know it: {known}, restarted: {restarted}");
        let mut net = unaware_voter(Kind::Arbiter);
        let base = on_each_disk(&mut net);
        let slot = net.cores[&70].free_slot().expect("an own slot");
        LAST.set((70, if known { slot } else { 0 }));
        // the others vote for the slots of 70 and for each other, and hear no later vote of 70
        net.lost = |from, to, msg| match msg {
            Msg::Heartbeat(_) | Msg::Base(_) if to == 901 => false,
            Msg::Propose { .. } => to == 901,
            Msg::Accepted { slot, .. } => to == 901 || from == 70 && *slot > LAST.get().1,
            _ => from == 70 || to == 901,
        };
        ask_for(&mut net, 70, remove(901)).expect("it fits");
        net.run(100);
        trim_all(&mut net, base);
        // so no part of its answer names the arbiter
        let own = core(&mut net, 70);
        drop(own.trim_to(own.cursor(), Some(0)));
        if restarted {
            again(&mut net, 901);
        }
        net.run(1_000);
        let state = net.cores[&70].table().0;
        assert_eq!(state.role(901), Role::Removed, "{name}");
        assert!(net.cores[&70].peers.contains_key(&901), "{name}");
        for id in [200, 900] {
            let core = &net.cores[&id];
            assert_eq!(core.table().1.is_some(), known, "{name}");
            assert!(core.cursor() < state.start, "{name}");
        }
        assert!(net.cores[&901].arbiter(), "{name}");
        net.stopped.insert(70);
        goes_on(&mut net, 200, &name);
    }
}

/// 900 leaves and still votes below the start. 70 is lost, 200 has started again, and only 900 can say what the disk of
/// 70 holds
#[test]
fn a_master_that_leaves_is_a_witness_for_an_arbiter() {
    let mut net = unaware_voter(Kind::Arbiter);
    let base = on_each_disk(&mut net);
    decided_and_lost(&mut net, 900, remove(900), 70);
    trim_all(&mut net, base);
    for id in [200, 901] {
        again(&mut net, id);
    }
    // a start from these records alone brings back what the cut took
    trim_all(&mut net, base);
    net.lost = |_, _, _| false;
    net.run(500);
    synced(&mut net);
    goes_on(&mut net, 200, "one witness");
}

/// 900 was away while 901 came, and its removal is decided without it. below the start three of four votes are needed,
/// and 70 is lost: it gets the table with a base file, and votes
#[test]
fn a_master_that_was_away_votes_below_its_removal() {
    let mut net = Net::of(&state(&IDS, &[]), near);
    net.run(500);
    learner(&mut net, 901, add(901));
    net.stopped.insert(900);
    promote(&mut net, 901);
    for _ in 0..5 {
        net.propose(70);
    }
    let base = net.cores[&200].cursor();
    trim_all(&mut net, base);
    LAST.set((70, net.cores[&200].free_slot().expect("an own slot")));
    net.lost = |from, _, msg| match msg {
        Msg::Accepted { slot, .. } => from == 70 && *slot > LAST.get().1,
        _ => from == 70,
    };
    ask_for(&mut net, 200, remove(900)).expect("it fits");
    net.run(20);
    net.stopped.insert(70);
    for id in [200, 901] {
        assert!(net.cores[&id].table().1.is_some(), "{id} knows the change");
    }
    net.stopped.remove(&900);
    net.run(3_000);
    let now = net.now;
    let file = net.cores[&200].config_at(base);
    let back = core(&mut net, 900);
    // it asks for any file above its cursor
    assert_eq!(
        back.need_base.map(|need| need.lowest),
        Some(back.cursor() + 1)
    );
    assert!(back.takes_base(&file).is_ok());
    drop(back.install(now, file, Some(0)));
    goes_on(&mut net, 200, "a file");
}

thread_local! {
    static SENT: Cell<usize> = const { Cell::new(0) };
}

/// the reports of the disks go with each heartbeat, and nothing else is added to a ring without writes
#[test]
fn a_dual_ring_at_rest_sends_little() {
    let mut net = Net::of(&dual(2), |_| {});
    net.run(500);
    net.propose(70);
    net.propose(200);
    synced(&mut net);
    net.lost = |_, _, msg| {
        let bytes = postcard::to_allocvec(msg).expect("encode").len();
        SENT.set(SENT.get() + bytes);
        false
    };
    net.run(10_000);
    let each_second = SENT.get() / 10;
    assert!((1..=AT_REST).contains(&each_second), "{each_second}");
    let durables = |id: NodeId| {
        net.cores[&id]
            .durables()
            .iter()
            .map(|(of, ..)| *of)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        [durables(70), durables(200), durables(ARBITER)],
        [vec![200], vec![70], vec![70, 200]]
    );
}

/// what all three nodes of a dual ring without writes send in one second
const AT_REST: usize = 6_500;
