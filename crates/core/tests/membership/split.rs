//! s7: the ring grows from three to four, and a cut leaves two voters on each side. two of the old ring close it,
//! and nobody chooses anything in the new one
use super::super::common::changes::voters;
use super::*;
use std::collections::BTreeSet;

/// when the cut came: before the change was chosen, before the new ring was in effect on node 0, or after. held: it comes
/// as soon as the new ring is pending on both sides of the link that stays, and the old one stays open longer than a
/// lease. whether it did
fn split(at: u64, held: bool) -> (usize, bool) {
    let mut s = cluster(at, 3, 8);
    let new = s.start_candidate(91);
    let request = s.change(0, add(new)).unwrap();
    let slot = ordered(&mut s, request);
    until(&mut s, "the learner is behind", |s| s.applied(new) > slot);
    s.faults = Faults {
        min_delay: 1,
        max_delay: 12,
        ..Faults::default()
    };
    write(&mut s, 1, &[0, 1, 2]);
    s.run_for(60);
    let uid = s.cfgs[new as usize].uid;
    let request = s.change(0, Op::Promote { id: new, uid }).unwrap();
    if held {
        // nobody hears of an entry of node 2 behind the change, so nobody but a revoker closes the old ring
        s.lost = Some(|from, _, msg| from == 2 && matches!(msg, Msg::Propose { slot: 4.., .. }));
        s.propose(2);
        s.propose(2);
    }
    let load = |s: &mut Sim| {
        if s.now.is_multiple_of(50) {
            for i in 0..4 {
                s.propose(i);
            }
        }
        s.check_leases();
    };
    let pending = |s: &Sim| (0..2).all(|i| s.core(i).table().1.is_some());
    let end = s.now + if held { 1_000 } else { at };
    while s.now < end && !(held && pending(&s)) {
        s.run_until(s.now + 1, load);
    }
    let start = |s: &Sim| s.history().last().ring_start;
    let phase = match s.history().slot_of(request) {
        None => 0,
        Some(_) if s.core(0).cursor() < start(&s) => 1,
        Some(_) => 2,
    };
    if held {
        // only the heartbeats pass, and nobody can revoke
        s.lost = Some(|_, _, msg| !matches!(msg, Msg::Heartbeat(_)));
    }
    s.partition(&[0, 1]);
    // what is on its way comes, and then each side is alone
    s.run_until(s.now + 20, load);
    let entries = |s: &Sim| -> BTreeSet<Slot> {
        let start = s.history().last().ring_start;
        let entries = s.ledger.entries().map(|(slot, _)| slot);
        entries.filter(|slot| *slot >= start).collect()
    };
    let before = s.history().slot_of(request).map(|_| entries(&s));
    let mut open = false;
    if held {
        // the words of the other side are too old now. the old ring has its majority, and the new one has none
        s.run_until(s.now + s.cfgs[0].lease_ms + 50, load);
        s.lost = None;
        open = pending(&s);
        for i in (0..2).filter(|_| open) {
            let core = s.core(i);
            assert_eq!((core.quorum_votes(s.now), core.newest_votes(s.now)), (2, 2));
            assert!(
                !core.has_quorum(s.now),
                "node {i} in the old ring, seed {at}"
            );
        }
    }
    s.run_until(s.now + 4_000, load);
    let slot = ordered(&mut s, request);
    let end = start(&s);
    assert_eq!((end, voters(s.history().last()).count()), (slot + 8, 4));
    assert_eq!(entries(&s), before.unwrap_or_default(), "cut at {at}");
    for i in 0..4 {
        assert!(!s.core(i).has_quorum(s.now), "node {i}, cut at {at}");
    }
    // a majority of the old ring closes it, without the owner on the other side
    assert!((0..2).all(|i| s.core(i).cursor() >= end), "cut at {at}");
    s.heal();
    for i in 0..4 {
        until(&mut s, "no lease", |s| s.core(i).has_quorum(s.now));
        write(&mut s, i, &[0, 1, 2, 3]);
    }
    until(&mut s, "no rest", |s| {
        let cursor = s.core(0).cursor();
        let same = |i| s.core(i).cursor() == cursor && s.applied(i) == cursor;
        (0..4).all(same) && s.ledger.decided.range(cursor..).next().is_none()
    });
    s.check_changes_through(s.core(0).cursor());
    (phase, open)
}

#[test]
fn s7_a_cut_between_the_old_and_the_new_majority_diverges_nothing() {
    let mut phases = [0; 3];
    for at in 0..90 {
        phases[split(at, false).0] += 1;
    }
    let opens = (0..20).filter(|seed| split(*seed, true).1).count();
    eprintln!(
        "s7, cuts before the change, before its ring and after: {phases:?}, {opens} of 20 held"
    );
    assert!(phases.iter().all(|times| *times > 4), "{phases:?}");
    assert!(opens > 10, "{opens}");
}
