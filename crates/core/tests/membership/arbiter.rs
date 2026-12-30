//! schedules for the log of an arbiter: its base, its limit, its jump, and the changes of the ring beside it. what is
//! right is judged in common/ at each step, by the votes on the disks and by the messages that came. a schedule brings a
//! state about, and then the cluster has to go on
use super::DUAL;
use super::common::changes::{
    Word, bears_a_loss, judge_order, judge_reply, open_rings, shut, unrepaired, voters, with_wals,
};
use super::common::{NOBODY_TO_ASK, SETTLED, Sim};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use valkeyraft_core::arbiter::PromoteRefusal;
use valkeyraft_core::config::{Base, ConfigBase, ConfigState, Member};
use valkeyraft_core::peers::hears;
use valkeyraft_core::{
    Ballot, ConfigRefusal, Heartbeat, LeaveRefusal, Msg, RejectReason, WalRecord,
};
use valkeyraft_proto::{EntryId, Kind, NodeId, Op, Slot, Value};

const T: NodeId = 0;
const A: NodeId = 1;
const B: NodeId = 2;
/// the one that comes later
const C: NodeId = 3;

const FULL: &str = "refused: a full arbiter";
const JUMPS: &str = "jumps of an arbiter";

/// T is the arbiter of A and B. `limit`: its log is full at 10,000 bytes
fn dual(limit: bool) -> Sim {
    let mut s = Sim::changing(if limit { 9 } else { 0 }, DUAL, 8);
    assert!(s.arbiter(T) && (s.cfgs[0].arbiter_log_bytes == 10_000) == limit);
    s.run_for(400);
    load(&mut s, &[A, B], 300);
    s
}

/// T, A, B and C all vote
fn four(limit: bool) -> Sim {
    let mut s = dual(limit);
    joins(&mut s, C, Kind::Data);
    order(&mut s, promotion());
    until(&mut s, "no answer", replied);
    s
}

fn until(s: &mut Sim, what: &str, mut done: impl FnMut(&mut Sim) -> bool) {
    let end = s.now + 12_000;
    while !done(s) {
        assert!(s.now < end, "{}", s.describe(what));
        s.run_for(10);
    }
}

/// each of these writes 50 times in a second
fn load(s: &mut Sim, who: &[NodeId], ms: u64) {
    s.run_until(s.now + ms, |s| {
        if s.now.is_multiple_of(20) {
            for i in who {
                s.propose(*i);
            }
        }
    });
}

fn count(s: &Sim, what: &str) -> u64 {
    s.seen.get(what).copied().unwrap_or(0)
}

/// each of these masters gets the answer to one more write, and each of `all` has it and all that was ever answered
fn goes_on(s: &mut Sim, masters: &[NodeId], all: &[NodeId]) {
    until(s, "no lease", |s| {
        let ready = |i: &NodeId| s.is_up(*i) && s.core(*i).has_quorum(s.now);
        masters
            .iter()
            .all(|i| ready(i) && s.core(*i).log_full().is_none())
    });
    let new = masters.iter().map(|i| s.propose(*i).expect("it is up"));
    let mut new: Vec<EntryId> = new.collect();
    until(s, "a write is missing", |s| {
        // a node that has just started can refuse the first one
        for id in &mut new {
            if s.rejected.contains(id) {
                *id = s.propose(id.origin).expect("it is up");
            }
        }
        let has = |i: &NodeId, id| s.nodes[*i as usize].delivered_ids.contains(id);
        let mut ids = new.iter().chain(s.chosen.keys());
        new.iter().all(|id| s.chosen.contains_key(id))
            && ids.all(|id| all.iter().all(|i| has(i, id)))
    });
}

/// A orders the change until its ring is in effect
fn order(s: &mut Sim, op: Op) {
    let (end, epoch) = (s.now + 12_000, s.history().last().epoch);
    while let Err(why) = s.change(A, op.clone()) {
        assert!(s.now < end, "{op:?}: {why:?}\n{}", s.describe("no order"));
        s.run_for(50);
    }
    until(s, "the change is not in effect", |s| {
        in_effect(s).epoch > epoch
    });
}

/// the state in which A is, when no other one waits, and else the first one
fn in_effect(s: &Sim) -> &ConfigState {
    let (now, pending) = s.core(A).table();
    let wait = pending.is_some() || now != s.history().last();
    if wait {
        &s.history().states[0]
    } else {
        s.history().last()
    }
}

fn uid(id: NodeId) -> u64 {
    500 + u64::from(id)
}

fn joins(s: &mut Sim, id: NodeId, kind: Kind) {
    let addr = format!("n{id}:1");
    order(s, Op::Add { id, addr, kind });
    assert_eq!(s.start_candidate(uid(id)), id);
    until(s, "no table", |s| s.core(id).table_wait().is_none());
}

fn promotion() -> Op {
    Op::Promote { id: C, uid: uid(C) }
}

fn replied(s: &mut Sim) -> bool {
    s.replied.contains(&uid(C))
}

/// it is away until `Sim::restart`
fn down(s: &mut Sim, i: NodeId) {
    s.power_loss(i, u64::MAX);
}

/// node i starts again and has forgotten what it heard
fn forgets(s: &mut Sim, i: NodeId) {
    down(s, i);
    s.restart(i);
}

/// B is away until the log of the arbiter is full
fn fill(s: &mut Sim) {
    down(s, B);
    let end = s.now + 12_000;
    while count(s, FULL) == 0 {
        assert!(s.now < end, "{}", s.describe("no limit"));
        load(s, &[A], 100);
    }
}

/// what the values in the log of node i take at least
fn bytes(s: &Sim, i: NodeId) -> usize {
    let node = &s.nodes[i as usize];
    let mut sizes = BTreeMap::new();
    for record in &node.wal {
        if let WalRecord::Decided { values } | WalRecord::Accept { values, .. } = record {
            for (slot, value) in values.iter().filter(|(slot, _)| *slot >= node.base) {
                let bytes = postcard::to_allocvec(value).expect("encoded");
                sizes.insert(*slot, bytes.len());
            }
        }
    }
    sizes.values().sum()
}

/// B has a report below the base of the arbiter only if the arbiter forgot too much. the power takes what B had not
/// synced. without syncs only the process ends, and what it has written stays
#[test]
fn the_arbiter_has_what_a_stopped_master_lacks() {
    for fsync in [true, false] {
        let mut s = Sim::changing_with_sync(0, DUAL, 8, fsync, None);
        s.run_for(400);
        load(&mut s, &[A, B], 510);
        if fsync {
            down(&mut s, B);
            assert!(count(&s, "unsynced records lost") > 0);
        } else {
            s.crash(B, u64::MAX);
        }
        load(&mut s, &[A], 2_000);
        let (base, top) = (s.nodes[T as usize].base, s.applied(T));
        assert!(0 < base && s.on_disk(B) < top);
        s.lose(A);
        s.restart(B);
        goes_on(&mut s, &[B], &[B, T]);
        assert!(s.applied(B) > top);
    }
}

/// the arbiter hears nothing of A, and B passes on what the disk of A has
#[test]
fn a_report_comes_over_the_other_master() {
    let mut s = dual(false);
    s.cut_pair(A, T);
    load(&mut s, &[A, B], 1_000);
    for _ in 0..10 {
        let before = s.applied(T);
        load(&mut s, &[A, B], 1_000);
        let base = s.nodes[T as usize].base;
        assert!(
            base >= before,
            "{base} is not above {before} after a second"
        );
    }
    s.clear_cut();
    goes_on(&mut s, &[A, B], &[T, A, B]);
}

/// both masters are well: no limit. then B is away, the log fills, and it stays near its limit under the load of A.
/// B comes back, or it is lost and its removal passes
#[test]
fn a_full_arbiter_stops_the_writes_and_no_change() {
    for lost in [false, true] {
        let mut s = dual(true);
        load(&mut s, &[A], 3_000);
        assert_eq!(count(&s, FULL), 0);
        fill(&mut s);
        for _ in 0..20 {
            load(&mut s, &[A], 100);
            // so the log of A does not excuse that of the arbiter
            s.cut_log(A, s.applied(A));
            let (least, limit) = (bytes(&s, T), s.cfgs[0].arbiter_log_bytes as usize);
            // a window of each master was on its way
            let more = bytes(&s, A) + 2 * 8 * 200;
            assert!(least <= limit + more, "{least} of {limit} and {more}");
        }
        if lost {
            s.lose(B);
            order(&mut s, Op::Remove { id: B });
            goes_on(&mut s, &[A], &[T, A]);
        } else {
            s.restart(B);
            load(&mut s, &[A, B], 500);
            goes_on(&mut s, &[A, B], &[T, A, B]);
        }
    }
}

/// A does not hear the arbiter, and stops by the word of B, which stays behind. then both have heard the arbiter itself, and it
/// dies: neither keeps the other one on hold
#[test]
fn a_master_stops_by_the_word_of_the_other() {
    let mut s = dual(true);
    fill(&mut s);
    s.cut_pair(A, T);
    s.hold_entries.insert(B);
    s.restart(B);
    s.run_for(1_000);
    let old = count(&s, FULL);
    s.propose(A);
    s.run_for(50);
    assert!(count(&s, FULL) > old, "{}", s.describe("A takes a write"));
    s.clear_cut();
    s.run_for(300);
    down(&mut s, T);
    s.hold_entries.clear();
    goes_on(&mut s, &[A, B], &[A, B]);
    s.restart(T);
    goes_on(&mut s, &[A, B], &[T, A, B]);
}

/// only C hears the arbiter. A and B have the word of C alone, and stop by it. then nobody hears the arbiter, and that word
/// ends, since neither A nor B repeated it
#[test]
fn two_masters_with_a_passed_on_word_do_not_hold_each_other() {
    let mut s = four(true);
    fill(&mut s);
    // the disk of B stays behind, so the log of the arbiter stays full
    s.hold_entries.insert(B);
    s.cut_pair(A, T);
    s.cut_pair(B, T);
    s.restart(B);
    s.run_for(1_000);
    for i in [A, B] {
        assert_eq!(s.full(i, true), (false, true), "{i}");
        assert!(!s.full(i, false).0, "{i} can have heard the arbiter itself");
    }
    s.cut_pair(C, T);
    s.hold_entries.clear();
    goes_on(&mut s, &[A, B, C], &[A, B, C]);
    s.clear_cut();
    goes_on(&mut s, &[A, B, C], &[T, A, B, C]);
}

/// three masters have cut their logs while B was away. the arbiter that comes begins above the disk of B
#[test]
fn a_new_arbiter_begins_below_each_master() {
    let mut s = Sim::changing(0, 3, 8);
    s.run_for(400);
    load(&mut s, &[0, A, B], 300);
    down(&mut s, B);
    load(&mut s, &[0, A], 1_000);
    for i in [0, A] {
        s.cut_log(i, s.applied(i));
    }
    joins(&mut s, C, Kind::Arbiter);
    until(&mut s, "it is behind", |s| s.applied(C) == s.applied(A));
    s.run_for(200);
    let dead = s.change(A, promotion());
    assert!(
        matches!(dead, Err(ConfigRefusal::DeadMaster(B))),
        "{dead:?}"
    );
    // it is in the view again and gets nothing
    s.hold_entries.insert(B);
    s.held_installs.insert(B);
    s.restart(B);
    s.run_for(200);
    let refused = s.change(A, promotion());
    let Err(ConfigRefusal::Promote(PromoteRefusal::StartsAbove {
        arbiter, member, ..
    })) = refused
    else {
        panic!("{refused:?}");
    };
    assert_eq!((arbiter, member), (C, B));
    s.hold_entries.clear();
    s.held_installs.clear();
    order(&mut s, promotion());
    until(&mut s, "no answer", replied);
    goes_on(&mut s, &[0, A, B], &[0, A, B, C]);
}

/// A is alone with the arbiter, and C is far behind. it gets no vote before its disk reaches the base of the arbiter, and
/// after the answer the log of A can go
#[test]
fn a_new_master_is_covered_before_the_answer() {
    let mut s = dual(false);
    order(&mut s, Op::Remove { id: B });
    joins(&mut s, C, Kind::Data);
    down(&mut s, C);
    load(&mut s, &[A], 2_000);
    // it is in the view again and gets nothing
    s.hold_entries.insert(C);
    s.restart(C);
    s.run_for(200);
    assert!(s.nodes[T as usize].base > s.on_disk(C));
    assert!(s.change(A, promotion()).is_err());
    s.hold_entries.clear();
    order(&mut s, promotion());
    until(&mut s, "no answer", replied);
    down(&mut s, C);
    load(&mut s, &[A], 500);
    s.lose(A);
    s.restart(C);
    goes_on(&mut s, &[C], &[T, C]);
}

/// who gives the answer, who votes, and which disks have all below the start of the ring
#[test]
fn an_answer_needs_the_old_ring_on_another_disk() {
    let rows = [
        (A, &[T, A, C][..], &[][..], false),
        // in memory it has all, and nobody else has
        (A, &[T, A, C], &[A], false),
        (A, &[T, A, C], &[T], true),
        (A, &[T, A, C], &[C], true),
        (C, &[T, A, C], &[A], true),
        // a learner is no voter
        (A, &[T, A, B], &[C], false),
        (A, &[A, B, C], &[], true),
    ];
    for (me, ring, has, good) in rows {
        let on_disk = |id| if has.contains(&id) { 10 } else { 9 };
        let table = table(ring);
        let bears = bears_a_loss(&table.current, (me, 10), on_disk);
        assert_eq!(bears, good, "{me} of {ring:?}, on {has:?}");
    }
}

/// A orders the change and gives an answer without a warning: the ring bears the loss of one voter. at that moment A goes
/// itself, with its disk and all that is on its way
fn lost_behind_its_answer(s: &mut Sim, op: Op, way: u64) {
    s.slow = [T, B, C].map(|to| ((A, to), way)).into();
    load(s, &[A], 500);
    let end = s.now + 12_000;
    let epoch = s.history().last().epoch;
    while let Err(why) = s.change(A, op.clone()) {
        assert!(s.now < end, "{op:?}: {why:?}");
        s.run_for(50);
    }
    while s.history().last().epoch == epoch || !s.gives_no_warning(A) {
        assert!(s.now < end, "{}", s.describe("no answer"));
        s.run_for(1);
    }
    s.lose_whole(A);
    goes_on(s, &[C], &[T, C]);
}

/// the ring of A and T bears no loss, and the slots at its end are skipped by A alone. C comes
#[test]
fn a_promotion_is_answered_when_another_disk_has_the_old_ring() {
    for way in [0, 30, 100] {
        let mut s = dual(false);
        order(&mut s, Op::Remove { id: B });
        joins(&mut s, C, Kind::Data);
        lost_behind_its_answer(&mut s, promotion(), way);
    }
}

/// B is dead, and the ring of four bears no other loss. it is removed
#[test]
fn a_removal_is_answered_when_another_disk_has_the_old_ring() {
    for way in [0, 30, 100] {
        let mut s = four(false);
        s.lose(B);
        s.run_for(600);
        lost_behind_its_answer(&mut s, Op::Remove { id: B }, way);
    }
}

/// no arbiter, so `+OK` promises nothing. B is dead and is removed from a ring of four, and probe rollout says yes at A only when
/// another disk has the old ring. then A goes
#[test]
fn a_rollout_waits_for_another_disk_without_an_arbiter() {
    for way in [0, 30, 100] {
        let mut s = Sim::changing(0, 4, 8);
        s.run_for(400);
        load(&mut s, &[T, A, B, C], 300);
        s.lose(B);
        s.run_for(600);
        s.slow = [T, B, C].map(|to| ((A, to), way)).into();
        load(&mut s, &[A], 500);
        order(&mut s, Op::Remove { id: B });
        let end = s.now + 12_000;
        while s.core(A).only_log() {
            assert!(s.now < end, "{}", s.describe("no second log"));
            s.run_for(1);
        }
        s.lose_whole(A);
        goes_on(&mut s, &[T, C], &[T, C]);
    }
}

/// B gets heartbeats alone, so it is in the view and its disk stays behind. it stops after the order of the promotion, and
/// the arbiter, a learner yet, goes on without it. so there is no answer until B is back
#[test]
fn a_master_that_stops_during_the_promotion_holds_the_answer() {
    let mut s = Sim::changing(0, 3, 8);
    s.run_for(400);
    joins(&mut s, C, Kind::Arbiter);
    s.lost = Some(|_, to, msg| to == B && !matches!(msg, Msg::Heartbeat(_)));
    load(&mut s, &[0, A], 500);
    s.change(A, promotion()).expect("ordered");
    down(&mut s, B);
    s.lost = Some(|_, to, msg| to == C && !matches!(msg, Msg::Heartbeat(_)));
    s.run_for(700);
    assert!(s.nodes[C as usize].base > s.on_disk(B), "no window");
    s.lost = None;
    until(&mut s, "no ring of four", |s| {
        voters(in_effect(s)).count() == 4
    });
    s.run_for(1_000);
    assert!(!replied(&mut s));
    s.restart(B);
    until(&mut s, "no answer", replied);
    goes_on(&mut s, &[0, A, B], &[0, A, B, C]);
}

/// where the arbiter stands when it comes back, and what is known of B
#[test]
fn an_arbiter_comes_back() {
    for state in [
        "behind",
        "all cut",
        "passed on",
        "not known",
        "B comes back",
    ] {
        let mut s = dual(false);
        down(&mut s, T);
        load(&mut s, &[A, B], 1_000);
        let unknown = ["not known", "B comes back"].contains(&state);
        if !unknown {
            s.run_for(500);
        }
        let lost = !["all cut", "B comes back"].contains(&state);
        for i in [A, B].into_iter().filter(|_| state != "behind") {
            s.cut_log(i, s.applied(i));
        }
        if unknown {
            down(&mut s, B);
        }
        if lost {
            s.lose(B);
        }
        if unknown {
            forgets(&mut s, A);
        }
        let head = s.applied(A);
        s.restart(T);
        if unknown {
            goes_on(&mut s, &[A], &[A]);
            s.run_for(1_000);
            assert!(s.waits() == [T] || !lost, "{state}");
            assert_eq!(count(&s, JUMPS), 0, "{state}");
        } else {
            until(&mut s, "the arbiter is behind", |s| s.applied(T) >= head);
        }
        let masters: &[NodeId] = if lost {
            // while A hears it, the order goes to B itself
            s.run_for(700);
            order(&mut s, Op::Remove { id: B });
            &[A]
        } else {
            s.restart(B);
            &[A, B]
        };
        goes_on(&mut s, masters, &[masters, &[T]].concat());
        assert_eq!(count(&s, JUMPS), u64::from(state != "behind"), "{state}");
    }
}

/// an arbiter of a ring of five is below each base, and nobody knows what the disks of two lost masters held. it votes, so writes
/// go on. but the ring without one of them still names the other, and the arbiter would have no vote there. a
/// ring with one lost master has a way out
#[test]
fn two_lost_masters_beside_an_arbiter_that_waits() {
    for lost in [&[0][..], &[0, 4][..]] {
        let mut s = Sim::changing(0, 3, 8);
        s.run_for(400);
        joins(&mut s, C, Kind::Arbiter);
        order(&mut s, promotion());
        joins(&mut s, 4, Kind::Data);
        order(&mut s, Op::Promote { id: 4, uid: uid(4) });
        s.run_for(1_000);
        down(&mut s, C);
        load(&mut s, &[0, A, B, 4], 1_000);
        s.run_for(500);
        for i in [0, A, B, 4] {
            s.cut_log(i, s.applied(i));
        }
        for i in lost {
            s.lose(*i);
        }
        for i in [A, B] {
            forgets(&mut s, i);
        }
        s.restart(C);
        s.run_for(2_000);
        let write = |s: &mut Sim, k: usize| {
            s.run_for(50);
            s.propose([A, B][k % 2]).expect("it is up")
        };
        let writes: Vec<_> = (0..40).map(|k| write(&mut s, k)).collect();
        s.run_for(1_000);
        assert!(writes.iter().all(|id| s.chosen.contains_key(id)));
        let one = lost.len() == 1;
        assert_eq!(unrepaired(s.history().last(), &s.logs()), !one);
        assert!(!shut(s.history(), &s.logs()));
        if one {
            // 4 knows what it held
            order(&mut s, Op::Remove { id: 0 });
            goes_on(&mut s, &[A, B, 4], &[A, B, C, 4]);
            assert_eq!(count(&s, JUMPS), 1);
            continue;
        }
        for (at, id) in [(A, 0), (B, 0), (A, 4), (B, 4)] {
            let refused = s.change(at, Op::Remove { id });
            let Err(ConfigRefusal::NoMajority(why)) = refused else {
                panic!("{at} removes {id}: {refused:?}");
            };
            assert_eq!((why.alive, why.voters, why.needed), (2, 4, 3));
        }
        assert_eq!(count(&s, JUMPS), 0);
    }
}

/// 0, 1, 3 and 4 are masters, and 2 is the arbiter. it comes back a few slots below each base, 3 and 4 are lost, and nobody can
/// say what they had. it gets no log and no base, so a ring without 3 has two votes of four
#[test]
fn an_arbiter_below_each_base_does_not_count_by_its_cursor() {
    let lead = 512;
    let mut s = Sim::changing(2, DUAL, lead);
    assert!(s.arbiter(2));
    s.run_for(400);
    for id in [3, 4] {
        joins(&mut s, id, Kind::Data);
        order(&mut s, Op::Promote { id, uid: uid(id) });
    }
    s.run_for(1_000);
    down(&mut s, 2);
    let missed = s.applied(2);
    load(&mut s, &[0, 1], 60);
    s.run_for(500);
    for i in [0, 1, 3, 4] {
        s.cut_log(i, s.applied(i));
    }
    for i in [3, 4] {
        s.lose(i);
    }
    for i in [0, 1] {
        forgets(&mut s, i);
    }
    s.restart(2);
    s.run_for(1_000);
    let gap = s.applied(0) - missed;
    assert!(
        (1..lead / 2).contains(&gap) && s.applied(2) == missed,
        "{gap}"
    );
    for (at, id) in [(0, 3), (1, 3), (0, 4), (1, 4)] {
        let refused = s.change(at, Op::Remove { id });
        let Err(ConfigRefusal::NoMajority(why)) = refused else {
            panic!("{at} removes {id}: {refused:?}");
        };
        assert_eq!((why.alive, why.voters, why.needed), (2, 4, 3));
    }
    let write = s.propose(0).expect("it is up");
    s.run_for(1_000);
    assert!(s.chosen.contains_key(&write));
}

/// only C still knows what the disk of B held. it is a learner, or a voter whose removal the arbiter has missed. the state
/// of the answer has no vote for it, so its list does not count
#[test]
fn a_list_counts_only_from_a_voter_of_the_answer() {
    for removed in [false, true] {
        let mut s = if removed { four(false) } else { dual(false) };
        if !removed {
            joins(&mut s, C, Kind::Data);
        }
        down(&mut s, T);
        load(&mut s, &[A, B], 500);
        if removed {
            order(&mut s, Op::Remove { id: C });
        }
        s.run_for(500);
        for i in [A, B, C] {
            s.cut_log(i, s.applied(i));
        }
        s.lose(B);
        forgets(&mut s, A);
        s.restart(T);
        s.run_for(3_000);
        assert_eq!(count(&s, JUMPS), 0, "{removed}");
        assert_eq!(s.waits(), [T], "{removed}");
        if !removed {
            order(&mut s, Op::Remove { id: B });
            goes_on(&mut s, &[A], &[T, A]);
            assert_eq!(count(&s, JUMPS), 1);
        }
    }
}

/// the table of the arbiter names C, whose removal is among the slots that it missed. nobody can say any more what C held
#[test]
fn an_arbiter_jumps_by_the_table_of_the_answer() {
    let mut s = four(false);
    down(&mut s, T);
    load(&mut s, &[A, B, C], 300);
    order(&mut s, Op::Remove { id: C });
    s.run_for(500);
    s.lose(C);
    for i in [A, B] {
        s.cut_log(i, s.applied(i));
        forgets(&mut s, i);
    }
    s.run_for(500);
    s.restart(T);
    goes_on(&mut s, &[A, B], &[T, A, B]);
    assert_eq!(count(&s, JUMPS), 1);
}

/// the same, but C runs on, and the arbiter hears it. the log of C begins below the cursor of the arbiter, but no entry of it
/// gets there
#[test]
fn a_removed_master_with_a_low_base_holds_no_jump_back() {
    let mut s = four(false);
    down(&mut s, T);
    load(&mut s, &[A, B, C], 300);
    order(&mut s, Op::Remove { id: C });
    s.run_for(500);
    for i in [A, B] {
        s.cut_log(i, s.applied(i));
    }
    s.lost = Some(|from, _, msg| from == C && !matches!(msg, Msg::Heartbeat(_)));
    s.restart(T);
    goes_on(&mut s, &[A, B], &[T, A, B]);
    assert_eq!(count(&s, JUMPS), 1);
}

/// B opens its links again and is lost before its first heartbeat on them. the hello took back what is known of its disk. the
/// arbiter missed the ring of four, so it needs that report: with the one of C it jumps, and without any the ring
/// stays closed
#[test]
fn a_hello_before_the_loss_takes_the_report_back() {
    for known in [true, false] {
        let mut s = dual(false);
        joins(&mut s, C, Kind::Data);
        until(&mut s, "no order", |s| s.change(A, promotion()).is_ok());
        down(&mut s, T);
        until(&mut s, "no ring of four", |s| {
            voters(in_effect(s)).count() == 4
        });
        load(&mut s, &[A, B, C], 500);
        s.run_for(500);
        for i in [A, B, C] {
            s.cut_log(i, s.applied(i));
        }
        s.lost = Some(|from, _, _| from == B);
        s.reset_link(A, B);
        if !known {
            s.reset_link(C, B);
        }
        s.lose(B);
        s.lost = None;
        s.restart(T);
        if known {
            goes_on(&mut s, &[A, C], &[T, A, C]);
        } else {
            s.run_for(2_000);
            let probes = [A, C].map(|i| s.propose(i).expect("it is up"));
            s.run_for(3_000);
            assert!(shut(s.history(), &s.logs()) && s.waits() == [T]);
            assert!(probes.iter().all(|id| !s.chosen.contains_key(id)));
        }
        assert_eq!(count(&s, JUMPS), u64::from(known));
    }
}

/// what A says of its disk and of that of B ends with a new link, until its first heartbeat there. processes/bases.rs has a
/// link that only ends
#[test]
fn a_word_ends_with_its_link() {
    let mut s = dual(false);
    down(&mut s, T);
    load(&mut s, &[A, B], 500);
    s.run_for(1_000);
    down(&mut s, B);
    s.restart(T);
    s.run_for(300);
    let (now, at) = ([s.history().last().clone()], s.on_disk(B));
    let told = |s: &Sim| [A, B].map(|of| s.reported(T, &now, (of, at), false));
    assert_eq!(told(&s), [true, true]);
    s.lost = Some(|_, to, msg| to == T && matches!(msg, Msg::Heartbeat(_)));
    s.reset_link(T, A);
    assert_eq!(told(&s), [false, false], "a hello and no heartbeat");
    s.lost = None;
    s.run_for(100);
    assert_eq!(told(&s), [true, true], "the first heartbeat");
}

/// the arbiter has dropped a slot of B, and the disk of A ends below it. A holds the write there only by its last vote for that
/// slot
#[test]
fn a_vote_holds_a_slot_with_the_chosen_value_alone() {
    let mut s = dual(false);
    s.run_for(1_000);
    let decided = &s.ledger.decided;
    let write = decided.values().find(|v| matches!(v, Value::Entry(_)));
    let write = write.expect("a write").clone();
    let mut slots = decided.last_key_value().expect("a slot").0 + 1..;
    let slot = slots.find(|slot| s.history().owner(*slot) == B).unwrap();
    s.ledger.decided.insert(slot, write.clone());
    s.nodes[T as usize].base = slot + 1;
    s.nodes[B as usize].durable.insert(slot);
    let vote = |round, owner, value: Option<&Value>| WalRecord::Accept {
        ballot: Ballot { round, node: owner },
        owner,
        from: slot - 1,
        to: slot + 1,
        values: value.map(|v| (slot, v.clone())).into_iter().collect(),
    };
    let right = vote(0, B, Some(&write));
    let wal = s.nodes[A as usize].wal.clone();
    for (votes, holds) in [
        (vec![], false),
        (vec![vote(0, A, None)], false),
        (vec![vote(0, B, None)], false),
        (vec![right.clone(), vote(1, B, None)], false),
        (vec![right], true),
    ] {
        s.nodes[A as usize].wal = [&wal[..], &votes].concat();
        let judged = catch_unwind(AssertUnwindSafe(|| s.check_holders()));
        assert_eq!(judged.is_ok(), holds, "{votes:?}");
    }
}

fn answer_of(s: &Sim, i: NodeId) -> Base {
    let core = s.core(i);
    Base {
        log: core.config_at(s.nodes[i as usize].base),
        now: core.config_at(s.applied(i)),
        birth: core.birth().cloned(),
        lineage: s.lineage,
    }
}

/// B is lost after its report. with A in the view the answer of A brings the jump. without a master in the view the arbiter is not
/// below the base of any, and the answer brings none
#[test]
fn a_jump_needs_a_master_in_the_view() {
    let mut s = dual(false);
    down(&mut s, T);
    load(&mut s, &[A, B], 500);
    s.run_for(500);
    for i in [A, B] {
        s.cut_log(i, s.applied(i));
    }
    s.lost = Some(|from, _, msg| from == T && *msg == Msg::BaseReq);
    s.restart(T);
    s.run_for(500);
    down(&mut s, B);
    s.run_for(500);
    let answer = answer_of(&s, A);
    assert_eq!(s.has_to_jump(T, A, &answer), Some(answer.log.at));
    assert_eq!(count(&s, NOBODY_TO_ASK), 0);
    s.partition(&[T]);
    s.run_for(500);
    assert_eq!(s.has_to_jump(T, A, &answer), None);
    assert_eq!(count(&s, NOBODY_TO_ASK), 1);
}

/// an answer names C as a voter, and nobody can say what the disk of C holds. a later answer comes from a node that is behind, and
/// does not know C. the arbiter has C in hand and waits for its word
#[test]
fn an_older_answer_does_not_take_a_voter_back() {
    let mut s = dual(false);
    joins(&mut s, C, Kind::Data);
    down(&mut s, T);
    load(&mut s, &[A, B], 200);
    for i in [A, B] {
        s.cut_log(i, s.applied(i));
    }
    let older = answer_of(&s, A);
    order(&mut s, promotion());
    s.run_for(500);
    down(&mut s, C);
    for i in [A, B] {
        forgets(&mut s, i);
    }
    s.lost = Some(|from, _, msg| from == T && *msg == Msg::BaseReq);
    s.restart(T);
    s.run_for(500);
    for answer in [answer_of(&s, A), older] {
        s.receive(A, T, Msg::Base(Box::new(answer)), None);
        s.run_for(1_000);
        assert_eq!(count(&s, JUMPS), 0);
    }
    s.lost = None;
    s.restart(C);
    goes_on(&mut s, &[A, B, C], &[T, A, B, C]);
    assert_eq!(count(&s, JUMPS), 1);
}

/// the arbiter has asked for a base and gets slots from a removed master, up to the removal of which an earlier answer told. the
/// answer that comes then is dropped, and that costs one more question. without it nothing is excused
#[test]
fn the_own_table_can_be_faster_than_the_answer() {
    for comes in [true, false] {
        let mut s = four(false);
        down(&mut s, T);
        order(&mut s, Op::Remove { id: C });
        let told = answer_of(&s, A);
        load(&mut s, &[A, B], 500);
        s.run_for(500);
        for i in [A, B] {
            s.cut_log(i, s.applied(i));
        }
        s.lost = Some(|from, _, msg| from == T && matches!(msg, Msg::BaseReq | Msg::Fetch { .. }));
        s.restart(T);
        until(&mut s, "no question", |s| s.asked(T)[0].is_some());
        let asked = s.asked(T)[0].expect("a question");
        s.receive(asked, T, Msg::Base(Box::new(told)), None);
        until(&mut s, "no second question", |s| s.asked(T)[0].is_some());
        s.lost = Some(|from, _, msg| from == T && *msg == Msg::BaseReq);
        let end = s.now + 12_000;
        while s.asked(T)[1].is_none() {
            assert!(s.now < end, "{}", s.describe("its table lacks the removal"));
            s.run_for(1);
        }
        let asked = s.asked(T)[1].expect("a question");
        let answer = answer_of(&s, asked);
        s.lost = None;
        let start = s.now;
        if comes {
            s.receive(asked, T, Msg::Base(Box::new(answer)), None);
        }
        let dropped = u64::from(comes);
        assert_eq!((count(&s, SETTLED), count(&s, JUMPS)), (dropped, 0));
        let beat = s.cfgs[0].heartbeat_ms;
        while s.asked(T)[0].is_none() {
            assert!(s.now - start < beat, "it asks with its next heartbeat");
            s.run_for(1);
        }
        // no time for another question
        s.run_for(beat);
        assert_eq!((count(&s, SETTLED), count(&s, JUMPS)), (dropped, 1));
        goes_on(&mut s, &[A, B], &[T, A, B]);
    }
}

/// the arbiter has asked A, and its question is lost. an answer of B is for nobody, although all that it needs is known
#[test]
fn an_answer_counts_only_for_the_open_question() {
    let mut s = dual(false);
    down(&mut s, T);
    load(&mut s, &[A, B], 500);
    s.run_for(500);
    for i in [A, B] {
        s.cut_log(i, s.applied(i));
    }
    s.lost = Some(|from, _, msg| from == T && *msg == Msg::BaseReq);
    s.restart(T);
    s.run_for(1_000);
    let answer = Msg::Base(Box::new(answer_of(&s, B)));
    s.receive(B, T, answer, None);
    s.run_for(10);
    assert_eq!(count(&s, JUMPS), 0);
    s.lost = None;
    goes_on(&mut s, &[A, B], &[T, A, B]);
    assert_eq!(count(&s, JUMPS), 1);
}

/// the link between the masters is down. A does not remove B, which serves, and B leaves through itself with its writes
#[test]
fn a_master_that_the_arbiter_hears_leaves_by_itself() {
    let mut s = dual(false);
    s.cut_pair(A, B);
    s.run_for(700);
    let refused = s.change(A, Op::Remove { id: B });
    assert_eq!(refused, Err(ConfigRefusal::HeardBy { target: B, by: T }));
    let id = s.propose(B).expect("it is up");
    s.change(B, Op::Remove { id: B }).expect("it leaves");
    until(&mut s, "B is there", |s| voters(in_effect(s)).count() == 2);
    goes_on(&mut s, &[A], &[T, A]);
    assert!(s.nodes[A as usize].delivered_ids.contains(&id));
}

// from here on A hears nobody but the test, so what it knows is exact

fn deaf(_: NodeId, to: NodeId, _: &Msg) -> bool {
    to == A
}

fn beat(s: &Sim) -> Heartbeat {
    Heartbeat {
        joined: true,
        born: true,
        fence: Some(0),
        epoch: s.history().last().epoch,
        ..Heartbeat::default()
    }
}

fn says(s: &mut Sim, from: NodeId, beat: Heartbeat) {
    let actual = Some((beat.cursor, beat.fence));
    s.receive(from, A, Msg::Heartbeat(beat), actual);
}

/// C is lost, B is far behind, and the arbiter is below the base of A. with A it makes a majority of the three that stay,
/// when it knows the ring and B has said that its disk has all below that base
#[test]
fn one_report_decides_a_removal() {
    let rows = [
        (None, 0, false),
        (Some(1), 0, false),
        (Some(0), 0, true),
        (Some(0), 1, false),
    ];
    for (below, older, passes) in rows {
        let mut s = four(false);
        load(&mut s, &[A, B], 300);
        s.lose(C);
        s.run_for(700);
        s.cut_log(A, s.applied(A));
        let (base, word) = (s.nodes[A as usize].base, beat(&s));
        s.lost = Some(deaf);
        if let Some(below) = below {
            let mut beat = word.clone();
            beat.durable = base - below;
            says(&mut s, B, beat);
        } else {
            // the hello of a new link takes the old word back
            s.reset_link(A, B);
        }
        let epoch = if older == 0 { word.epoch } else { 0 };
        says(&mut s, T, Heartbeat { epoch, ..word });
        let result = s.change(A, Op::Remove { id: C });
        assert_eq!(result.is_ok(), passes, "{below:?} {older}: {result:?}");
    }
}

/// A does not hear C, and B does. without the arbiter A and C are a majority, when C gives votes, has a majority, and is near by
/// the word on its disk
#[test]
fn a_voter_counts_by_the_word_of_the_one_that_hears_it() {
    let rows = [
        (hears::VOTES, Some(0), true),
        (hears::VOTES | hears::ALONE, Some(0), false),
        (0, Some(0), false),
        (hears::VOTES, Some(1), false),
        (hears::VOTES, None, false),
    ];
    for (flags, below, passes) in rows {
        let mut s = four(false);
        down(&mut s, C);
        load(&mut s, &[A, B], 1_000);
        // less than half a window of eight behind
        let least = s.applied(A) + 1 - 4;
        s.lost = Some(deaf);
        let word = beat(&s);
        let mut heard = word.clone();
        heard.hears.push((C, flags));
        let told = below.map(|below: Slot| (C, uid(C), least - below));
        heard.durables.extend(told);
        says(&mut s, B, heard);
        says(&mut s, T, word);
        let result = s.change(A, Op::Remove { id: T });
        assert_eq!(result.is_ok(), passes, "{flags} {below:?}: {result:?}");
    }
}

/// a learner, or a voter that the ring has let go, hears B. that is no word of a voter, so A can remove B
#[test]
fn only_a_voter_is_a_witness() {
    for removed in [false, true] {
        let mut s = if removed { four(false) } else { dual(false) };
        if removed {
            order(&mut s, Op::Remove { id: C });
        } else {
            joins(&mut s, C, Kind::Data);
        }
        s.cut_pair(A, B);
        s.run_for(700);
        s.lost = Some(deaf);
        let mut word = beat(&s);
        word.cursor = s.applied(A);
        says(&mut s, T, word.clone());
        word.hears.push((B, hears::VOTES));
        says(&mut s, C, word);
        let result = s.change(A, Op::Remove { id: B });
        assert!(result.is_ok(), "{removed}: {result:?}");
    }
}

/// a promotion waits for the first heartbeat on a link that is there, and for the link when it is dead
#[test]
fn a_dead_link_is_not_a_link_without_a_word() {
    for (dead, why) in [
        (false, PromoteRefusal::NoBase(T)),
        (true, PromoteRefusal::NotHeard(T)),
    ] {
        let mut s = dual(false);
        joins(&mut s, C, Kind::Data);
        until(&mut s, "C is behind", |s| s.applied(C) == s.applied(A));
        s.run_for(200);
        s.lost = Some(|from, to, _| from == T && to == A);
        if dead {
            s.run_for(700);
        } else {
            s.reset_link(A, T);
        }
        assert_eq!(s.change(A, promotion()), Err(ConfigRefusal::Promote(why)));
        s.lost = None;
        order(&mut s, promotion());
        until(&mut s, "no answer", replied);
    }
}

// the judges by hand: what each of them lets pass, and what it does not

/// T, A, B and C are members, and each that is no voter is a learner
fn state(epoch: u32, start: Slot, voters: &[NodeId]) -> ConfigState {
    let member = |id| Member {
        id,
        kind: if id == T { Kind::Arbiter } else { Kind::Data },
        voting: voters.contains(&id),
        uid: Some(uid(id)),
        addr: String::new(),
    };
    ConfigState {
        epoch,
        start,
        ring: epoch,
        ring_start: start,
        lead: 8,
        next_id: 4,
        members: (0..4).map(member).collect(),
    }
}

fn table(voters: &[NodeId]) -> ConfigBase {
    ConfigBase {
        at: 30,
        current: state(1, 10, voters),
        pending: None,
    }
}

type Beat = (NodeId, Heartbeat);

fn word(beats: &[Beat], id: NodeId) -> Option<Word> {
    let (_, beat) = beats.iter().find(|(of, _)| *of == id)?.clone();
    Some(Word {
        heard: (true, true),
        votes: true,
        cursor: beat.cursor,
        applied: (None, None),
        uid: uid(id),
        beat,
    })
}

/// A at 30 with the base 12 gets this result, and has heard these beats and the last word on the disk of B
fn passes(
    voters: &[NodeId],
    (beats, b): (&[Beat], Option<(u64, Slot)>),
    gone: bool,
    op: &Op,
    result: Result<(), ConfigRefusal>,
) -> bool {
    let (table, own) = (table(voters), (A, true, 30, 12));
    let (heard, said) = (|id| word(beats, id), |id| b.filter(|_| id == B));
    let judge = || judge_order((&table, &[]), own, heard, said, |_| gone, op, result);
    catch_unwind(AssertUnwindSafe(judge)).is_ok()
}

#[test]
fn a_ring_is_open_until_each_voter_has_all_below_its_end() {
    let first = [state(0, 0, &[T, A, B, C]), state(1, 20, &[T, A, B])];
    let states = [&first[..], &[state(2, 40, &[T, A, B, C])]].concat();
    let rows: [(Slot, &[NodeId], &[u32]); 7] = [
        (5, &[], &[0]),
        (15, &[], &[0, 1]),
        (25, &[T, A], &[0, 1]),
        (25, &[T, A, C], &[0, 1]),
        (25, &[T, A, B], &[1]),
        (45, &[T, A, B], &[2]),
        (45, &[T, A, C], &[0, 2]),
    ];
    for (cursor, whole, open) in rows {
        let rings = open_rings(&states, cursor, |id, end| end < 20 || whole.contains(&id));
        let rings: BTreeSet<u32> = rings.iter().map(|ring| ring.epoch).collect();
        assert!(rings.iter().eq(open), "{cursor} {whole:?}: {rings:?}");
    }
}

/// the report of B decides, by the wal that the ring names
#[test]
fn an_answer_or_an_order_needs_a_report() {
    let named = uid(B);
    // the word of B itself, the one that the arbiter passes on, and whether it has all below 12
    let rows = [
        (Some((named, 12)), None, true),
        (Some((named, 11)), None, false),
        (Some((7, 12)), None, false),
        (None, None, false),
        (None, Some((B, named, 12)), true),
        (None, Some((B, 7, 12)), false),
        (None, Some((C, named, 12)), false),
    ];
    for (own, passed_on, good) in rows {
        // the report alone, a B that has not joined, an A below the ring, an arbiter that does not know the ring
        for (joined, cursor, epoch) in [(true, 30, 1), (false, 30, 1), (true, 9, 1), (true, 30, 0)]
        {
            let durables = Vec::from_iter(passed_on);
            let arbiter = Heartbeat {
                base: 12,
                cursor: 5,
                epoch,
                durables,
                ..Heartbeat::default()
            };
            let new = Heartbeat {
                joined,
                ..Heartbeat::default()
            };
            let beats = [(T, arbiter), (B, new)];
            let said = |id| own.filter(|_| id == B);
            // the ring names the wal of B, or the birth does. a list of another wal of the arbiter counts for nothing
            for (first, sender) in [(false, uid(T)), (true, uid(T)), (true, 7)] {
                let mut ring = table(&[T, A, B]);
                if first {
                    ring.current.members[B as usize].uid = None;
                }
                let ring = with_wals(ring, |id| Some(uid(id)));
                let heard = |id| {
                    let word = word(&beats, id)?;
                    let uid = if id == T { sender } else { word.uid };
                    Some(Word { uid, ..word })
                };
                let judge = || judge_reply(&ring, (A, cursor, 10), heard, said, B);
                let holds = catch_unwind(AssertUnwindSafe(judge)).ok();
                let good = good && (own.is_some() || sender == uid(T));
                let right = (good && joined && cursor >= 10).then(|| vec![(A, 12), (B, 12)]);
                assert_eq!(
                    holds, right,
                    "{own:?} {passed_on:?} {joined} {cursor} {first} {sender}"
                );
            }
            // C goes, and only the arbiter makes a majority with A
            let remove = Op::Remove { id: C };
            let order = passes(&[T, A, B, C], (&beats[..1], own), true, &remove, Ok(()));
            assert_eq!(order, good && epoch == 1, "{own:?} {passed_on:?} {epoch}");
        }
    }
}

/// A at 30 has cut its log at 29, and the arbiter is at 28 or lower. it counts while C has a log that begins there and reaches
/// 29. for the removal of C and for the promotion of the arbiter
#[test]
fn a_near_arbiter_counts_only_while_a_log_goes_on() {
    let beat = |base, cursor| Heartbeat {
        base,
        cursor,
        epoch: 0,
        ..Heartbeat::default()
    };
    // the cursor of the arbiter, the log of C, and whether it leads on
    let rows = [
        (28, Some((28, 29)), true),
        (28, Some((3, 30)), true),
        (28, Some((29, 30)), false),
        (28, Some((28, 28)), false),
        (28, None, false),
        (29, None, true),
        (26, Some((3, 30)), false),
    ];
    let behind = ConfigRefusal::Behind(2);
    let remove = Op::Remove { id: C };
    let promote = Op::Promote { id: T, uid: uid(T) };
    for (at, log, leads) in rows {
        let mut beats = vec![(T, beat(3, at))];
        beats.extend(log.map(|(base, cursor)| (C, beat(base, cursor))));
        // B is alive for the promotion, and its log begins too high
        let with_b = [&beats[..], &[(B, beat(29, 29))]].concat();
        let passes = |ring: &[NodeId], op: &Op, result| {
            let beats = if *op == remove { &beats } else { &with_b };
            let table = table(ring);
            let heard = |id| word(beats, id);
            let judge = || {
                judge_order(
                    (&table, &[]),
                    (A, true, 30, 29),
                    heard,
                    |_| None,
                    |_| true,
                    op,
                    result,
                )
            };
            catch_unwind(AssertUnwindSafe(judge)).is_ok()
        };
        assert_eq!(
            passes(&[T, A, B, C], &remove, Ok(())),
            leads,
            "{at} {log:?}"
        );
        assert_eq!(passes(&[A, B], &promote, Ok(())), leads, "{at} {log:?}");
        if at == 28 {
            assert_eq!(passes(&[A, B], &promote, Err(behind)), !leads, "{log:?}");
        }
    }
}

/// A is asked for the promotion of C, or of the arbiter. B has to be alive for it when the new ring has an arbiter
#[test]
fn no_promotion_beside_an_arbiter_and_a_lost_master() {
    let vote = hears::VOTES;
    let (master, arbiter) = ((C, &[T, A, B][..]), (T, &[A, B][..]));
    // what is promoted into which ring, whether B is in the view and has votes, what the arbiter hears of B, and whether it passes
    let rows = [
        (master, Some(true), None, true),
        (master, Some(false), None, false),
        (master, None, None, false),
        (master, None, Some(vote), true),
        // the word of B itself goes before the list
        (master, Some(false), Some(vote), false),
        (master, None, Some(vote | hears::ALONE), false),
        (arbiter, Some(true), None, true),
        (arbiter, None, None, false),
        // no arbiter in the ring
        ((C, &[A, B]), None, None, true),
    ];
    let others = [
        ConfigRefusal::DeadMaster(A),
        ConfigRefusal::DeadMaster(T),
        ConfigRefusal::DeadMaster(C),
        ConfigRefusal::HeardBy { target: B, by: T },
        ConfigRefusal::Leave(LeaveRefusal::Pending),
        ConfigRefusal::Limit,
        ConfigRefusal::Rejected(RejectReason::LogFull(T)),
    ];
    for ((id, ring), b, passed_on, good) in rows {
        let beat = Heartbeat {
            base: 12,
            cursor: 30,
            hears: Vec::from_iter(passed_on.map(|flags| (B, flags))),
            ..Heartbeat::default()
        };
        // B is far behind
        let far = Heartbeat {
            cursor: 1,
            ..Heartbeat::default()
        };
        let beats = [(T, beat.clone()), (C, beat), (B, far)];
        let heard = |of| {
            let word = word(&beats, of)?;
            let votes = if of == B { b? } else { ring.contains(&of) };
            let applied = if of == C {
                (Some(29), Some(29))
            } else {
                (None, None)
            };
            Some(Word {
                votes,
                applied,
                ..word
            })
        };
        let op = Op::Promote { id, uid: uid(id) };
        let passes = |result| {
            let table = table(ring);
            let own = (A, true, 30, 12);
            let judge = || {
                judge_order(
                    (&table, &[]),
                    own,
                    heard,
                    |_| Some((uid(B), 12)),
                    |of| of == B && b.is_none(),
                    &op,
                    result,
                )
            };
            catch_unwind(AssertUnwindSafe(judge)).is_ok()
        };
        let what = format!("{id} into {ring:?}, B {b:?}, passed on {passed_on:?}");
        assert_eq!(passes(Ok(())), good, "{what}");
        assert_eq!(passes(Err(ConfigRefusal::DeadMaster(B))), !good, "{what}");
        for why in others {
            assert!(!passes(Err(why)), "{what}: {why:?}");
        }
    }
}

/// the one that A hears hears B
#[test]
fn a_refusal_names_what_was_heard() {
    let witness = |by| ConfigRefusal::HeardBy { target: B, by };
    let (no_base, not_heard) = (PromoteRefusal::NoBase, PromoteRefusal::NotHeard);
    let rows = [
        (witness(T), Some(T), true, true),
        (witness(C), Some(C), true, false),
        (ConfigRefusal::Promote(no_base(T)), None, false, true),
        (ConfigRefusal::Promote(no_base(T)), None, true, false),
        (ConfigRefusal::Promote(not_heard(T)), None, true, true),
        (ConfigRefusal::Promote(not_heard(T)), Some(T), false, false),
        (ConfigRefusal::Promote(not_heard(B)), None, true, false),
    ];
    for (why, by, gone, good) in rows {
        let mut beat = Heartbeat::default();
        beat.hears.push((B, hears::VOTES));
        let op = match why {
            ConfigRefusal::Promote(_) => promotion(),
            _ => Op::Remove { id: B },
        };
        let beats = Vec::from_iter(by.map(|by| (by, beat)));
        let what = format!("{why:?} {gone}");
        assert_eq!(
            passes(&[T, A, B], (&beats, None), gone, &op, Err(why)),
            good,
            "{what}"
        );
    }
}

/// each limit is refused only where it is reached, and a refusal without a look at the words of the others has to fit the origin
#[test]
fn a_refusal_names_a_limit_that_is_there() {
    let add = |kind| Op::Add {
        id: 100,
        addr: String::new(),
        kind,
    };
    let promote = |id| Op::Promote { id, uid: uid(id) };
    let (second, master) = (add(Kind::Arbiter), add(Kind::Data));
    let leave = |id| Op::Remove { id };
    let limit = ConfigRefusal::Limit;
    let removed = ConfigRefusal::Rejected(RejectReason::Removed);
    let pending = ConfigRefusal::Leave(LeaveRefusal::Pending);
    let alone = ConfigRefusal::Leave(LeaveRefusal::NoQuorum);
    let not_joined = ConfigRefusal::Leave(LeaveRefusal::NotJoined);
    // the members with votes, all members, the origin, its order, the refusal, and whether it can be right
    let rows = [
        // the first arbiter counts as a learner too
        (1..3, 0..4, A, &second, limit, true),
        (0..3, 0..4, A, &second, limit, true),
        (1..3, 1..4, A, &second, limit, false),
        // nothing fits into a full table, and the change is void when it is delivered
        (0..3, 0..64, A, &master, limit, false),
        (1..3, 1..65, A, &second, limit, false),
        // the only arbiter
        (1..3, 0..4, A, &promote(T), limit, false),
        (1..63, 0..63, A, &promote(T), limit, false),
        (1..64, 0..64, A, &promote(T), limit, true),
        (0..62, 0..64, A, &promote(62), limit, false),
        (0..63, 0..64, A, &promote(63), limit, true),
        (0..3, 0..4, A, &master, removed, false),
        (2..3, 2..4, A, &master, removed, true),
        (0..3, 0..4, A, &leave(A), pending, false),
        (0..3, 0..4, A, &leave(B), alone, false),
        (0..3, 0..4, A, &leave(A), alone, true),
        (0..3, 0..4, A, &leave(A), not_joined, false),
        // an arbiter votes, and has no slots
        (0..3, 0..4, T, &leave(T), not_joined, true),
    ];
    // the same with the members of the newest state that is decided: a peer tells of it before the own log has it
    let slotless = ConfigRefusal::Rejected(RejectReason::Arbiter);
    let told = [
        (1..4, 0..4, T, &master, slotless, true),
        (1..4, 1..4, T, &master, slotless, false),
        (1..4, 0..4, A, &master, slotless, false),
        (0..4, 2..4, A, &master, removed, true),
        (0..4, 0..4, A, &master, removed, false),
        // nobody has added it yet
        (0..4, 0..4, 4, &master, removed, false),
        (0..4, 2..4, A, &leave(A), not_joined, true),
    ];
    let rows =
        rows.map(|(votes, own, me, op, why, good)| (votes, own.clone(), own, me, op, why, good));
    let told =
        told.map(|(own, decided, me, op, why, good)| (0..3, own, decided, me, op, why, good));
    for (voters, own, decided, me, op, why, good) in rows.into_iter().chain(told) {
        let member = |id| Member {
            id,
            kind: if id == T { Kind::Arbiter } else { Kind::Data },
            voting: voters.contains(&id),
            uid: Some(uid(id)),
            addr: String::new(),
        };
        let mut table = table(&[]);
        table.current.members = own.clone().map(member).collect();
        let newest = ConfigState {
            members: decided.clone().map(member).collect(),
            ..table.current.clone()
        };
        let known = (&table, &[newest][..]);
        let own_part = (me, true, 30, 12);
        let judge = || judge_order(known, own_part, |_| None, |_| None, |_| true, op, Err(why));
        let passes = catch_unwind(AssertUnwindSafe(judge)).is_ok();
        assert_eq!(
            passes, good,
            "{op:?} at {me}, {own:?}, decided {decided:?}: {why:?}"
        );
    }
}
