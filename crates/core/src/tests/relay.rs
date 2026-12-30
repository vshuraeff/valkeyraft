//! what a voter passes on, and when a node says that it is far behind

use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

/// slot s of node 70, 200 or 900: an entry in each one of node 70 but slot 6
fn value(s: Slot) -> Value {
    if s.is_multiple_of(3) && s != 6 {
        Value::Entry(numbered(70, s).into())
    } else {
        Value::Noop
    }
}

/// node 900 with each slot below the cursor decided, and a proposal of node 70 above it
fn holder(cursor: Slot, change: impl FnOnce(&mut CoreConfig)) -> Core {
    let values = (0..cursor).map(|s| (s, value(s))).collect();
    let mut core = member(900, 0, &[WalRecord::Decided { values }], change);
    let open = cursor.next_multiple_of(3) + 3;
    let propose = Msg::Propose {
        slot: open,
        value: value(open),
        skip_from: open,
        ring: 0,
    };
    core.on_message(1, 70, propose);
    core.drain();
    assert_eq!((core.cursor(), core.max_seen()), (cursor, Some(open)));
    core
}

/// node 200 stands at this cursor and does not hear node 70
fn unheard(core: &mut Core, now: u64, cursor: Slot) -> Vec<(Slot, Slot, Vec<Slot>)> {
    hear(core, now, 200, without(70, beat(cursor, Some(0))));
    pieces(core)
}

/// the pieces that go out, all of node 70 and to node 200, with the slots that they list
fn pieces(core: &mut Core) -> Vec<(Slot, Slot, Vec<Slot>)> {
    let decides = core.drain().into_iter().filter_map(|out| match out {
        Output::Send {
            to,
            msg:
                Msg::Decide {
                    owner,
                    from,
                    to: end,
                    values,
                },
            early,
        } => {
            assert_eq!((to, owner, early), (200, 70, false));
            assert!(values.iter().all(|(s, v)| *v == value(*s)));
            Some((from, end, values.into_iter().map(|(s, _)| s).collect()))
        }
        _ => None,
    });
    decides.collect()
}

fn entries_in(from: Slot, to: Slot) -> Vec<Slot> {
    (from..to).filter(|s| value(*s) != Value::Noop).collect()
}

/// from the base to the cursor of the sender, and from the cursor to the window of the receiver
#[test]
fn a_piece_names_only_what_the_sender_holds_and_the_receiver_takes() {
    for (base, cursor, lead, piece) in [
        (0, 3, 100, Some((3, 30))),
        (12, 3, 100, None),
        (12, 11, 100, None),
        (12, 12, 100, Some((12, 30))),
        (0, 3, 8, Some((3, 11))),
        (0, 30, 100, None),
        (0, 99, 100, None),
    ] {
        let mut core = holder(30, |cfg| cfg.lead_override = Some(lead));
        core.trim(base, None);
        let sent = unheard(&mut core, 2, cursor);
        let right = piece.map(|(from, to)| (from, to, entries_in(from, to)));
        assert_eq!(sent, Vec::from_iter(right), "{base} {cursor} {lead}");
        // each slot once
        assert_eq!(unheard(&mut core, 3, cursor), []);
    }
    // the next one begins where the last one ended, as soon as the cursor or the window moves
    let mut core = holder(30, |_| {});
    unheard(&mut core, 2, 3);
    core.on_message(3, 70, explicit(vec![(30, value(30)), (31, Value::Noop)]));
    // slot 32 is one of node 900 itself, which it skips
    assert_eq!(pieces(&mut core), [(30, 33, vec![30])]);
    let mut core = holder(30, |cfg| cfg.lead_override = Some(8));
    unheard(&mut core, 2, 3);
    assert_eq!(unheard(&mut core, 3, 9), [(11, 17, entries_in(11, 17))]);
}

/// a decision goes on before the own log has it for good. a crash then forgets it, and the node says nothing of that
/// slot, and never noop, until it learns it again. what a majority has chosen stays chosen without this node
#[test]
fn a_decision_that_a_crash_forgets_is_passed_on_as_it_was() {
    for kept in [true, false] {
        let mut core = holder(30, |_| {});
        assert_eq!(unheard(&mut core, 2, 28), []);
        core.on_message(3, 200, explicit(vec![(30, value(30))]));
        let out = core.drain();
        let record = written(&out)
            .into_iter()
            .find(|r| matches!(r, WalRecord::Decided { .. }));
        assert!(record.is_some());
        let sent = |out: &[Output]| {
            let decides = out.iter().filter(|out| match out {
                Output::Send { to, msg, .. } => *to == 200 && matches!(msg, Msg::Decide { .. }),
                _ => false,
            });
            decides.count()
        };
        assert_eq!(sent(&out), 1);

        let values = (0..30).map(|s| (s, value(s))).collect();
        let held = [WalRecord::Decided { values }];
        let wal: Vec<_> = held.into_iter().chain(record.filter(|_| kept)).collect();
        let mut core = member(900, 0, &wal, |_| {});
        let first = Vec::from_iter(kept.then(|| (28, 31, vec![30])));
        assert_eq!(unheard(&mut core, 2, 28), first);
        core.on_message(3, 70, explicit(vec![(30, value(30))]));
        let later = Vec::from_iter((!kept).then(|| (30, 31, vec![30])));
        assert_eq!(pieces(&mut core), later);
    }
}

/// the owner is back in the list, or this node does not hear it either. a new link begins at the cursor again
#[test]
fn nothing_is_passed_on_for_an_owner_that_the_peer_hears() {
    let mut core = holder(30, |_| {});
    hear(&mut core, 2, 200, beat(3, Some(0)));
    assert_eq!(pieces(&mut core), []);
    assert_eq!(unheard(&mut core, 3, 3).len(), 1);
    core.on_link_up(4, 200);
    core.tick(60);
    assert_eq!(pieces(&mut core), []);
    assert_eq!(unheard(&mut core, 61, 9), [(9, 30, entries_in(9, 30))]);
    hear(&mut core, 62, 200, beat(9, Some(0)));
    core.on_message(63, 70, explicit(vec![(30, value(30))]));
    assert_eq!(pieces(&mut core), []);

    // a node that has not joined holds the same slots, and says nothing for others
    for joined in [false, true] {
        let values = (0..30).map(|s| (s, value(s))).collect();
        let records = [WalRecord::joined(0, 0), WalRecord::Born];
        let joined_before = records.into_iter().filter(|_| joined);
        let wal = joined_before.chain([WalRecord::Decided { values }]);
        let mut core = Core::rebuild(config(900, state(&IDS, &[])), None, wal);
        core.tick(0);
        core.drain();
        assert_eq!((core.cursor(), core.silent()), (30, !joined));
        assert_eq!(unheard(&mut core, 2, 3).is_empty(), !joined);
    }

    // node 70 is silent since 1
    let mut core = holder(30, |_| {});
    core.tick(600);
    assert_eq!(unheard(&mut core, 601, 3), []);
}

/// a3: a piece without room waits, and one that was cut goes on at the first slot that it left out
#[test]
fn a_piece_waits_for_room_and_is_cut_at_an_eighth_of_the_link() {
    let mut core = holder(90, small_links);
    core.set_queued(200, 9 * VALUE_BYTES);
    assert_eq!(unheard(&mut core, 2, 0), []);
    let (mut from, mut seen) = (0, Vec::new());
    for now in 3..10 {
        core.set_queued(200, 0);
        core.tick(now);
        let sent = pieces(&mut core);
        // the first one leaves room for the second one
        assert!(sent.len() <= 2, "{sent:?}");
        for (start, end, values) in sent {
            assert!(start == from && values.len() <= 8, "{start} after {from}");
            from = end;
            seen.extend(values);
        }
    }
    assert_eq!((from, seen), (90, entries_in(0, 90)));
}

/// i1: a range that is settled here is compared too. so nobody may skip the message of a decision that is known
#[test]
fn a_decision_of_a_settled_range_is_compared() {
    let mut core = holder(30, |_| {});
    let decide = |values: Vec<(Slot, Value)>| Msg::Decide {
        owner: 70,
        from: 9,
        to: 15,
        values,
    };
    let right = vec![(9, value(9)), (12, value(12))];
    core.on_message(2, 200, decide(right.clone()));
    assert_eq!(core.cursor(), 30);
    let other = (12, Value::Entry(numbered(70, 99).into()));
    for wrong in [vec![right[0].clone(), other], vec![right[0].clone()]] {
        let mut core = holder(30, |_| {});
        let took = catch_unwind(AssertUnwindSafe(|| core.on_message(2, 200, decide(wrong))));
        assert!(took.is_err());
    }
}

/// i1: every message that says what is decided, from the base on, also a promise that nobody waits for
#[test]
fn a_decision_that_contradicts_a_held_one_stops_the_node() {
    let entry = |seq| Value::Entry(numbered(200, seq).into());
    let decide = |owner, values| Msg::Decide {
        owner,
        from: 0,
        to: 3,
        values,
    };
    let promise = |seq, is_decided: bool| {
        let ballot = Ballot {
            round: 1,
            node: 900,
        };
        let told = |yes: bool| yes.then(|| (1, entry(seq)));
        Msg::Promise {
            ballot,
            owner: 200,
            from: 1,
            to: 2,
            accepted: Vec::from_iter(told(!is_decided).map(|(s, v)| (s, ballot, v))),
            decided: Vec::from_iter(told(is_decided)),
            noops: vec![],
        }
    };
    let promised_noop = Msg::Promise {
        ballot: Ballot::implicit(900),
        owner: 200,
        from: 1,
        to: 2,
        accepted: vec![],
        decided: vec![],
        noops: vec![(1, 2, None)],
    };
    for (msg, stops) in [
        (decide(200, vec![(1, entry(1))]), false),
        (decide(200, vec![(1, entry(2))]), true),
        (decide(200, vec![]), true),
        (decide(900, vec![]), false),
        (explicit(vec![(1, entry(1)), (3, entry(3))]), false),
        (explicit(vec![(1, entry(2))]), true),
        (explicit(vec![(1, Value::Noop)]), true),
        (promise(1, true), false),
        (promise(2, false), false),
        (promise(2, true), true),
        (promised_noop, true),
    ] {
        for base in [0, 3] {
            let values = vec![(0, Value::Noop), (1, entry(1)), (2, Value::Noop)];
            let mut core = member(70, 0, &[WalRecord::Decided { values }], |_| {});
            core.trim(base, None);
            let what = format!("{msg:?}, base {base}");
            let took = catch_unwind(AssertUnwindSafe(|| core.on_message(1, 900, msg.clone())));
            // below the base nothing is left to compare with
            assert_eq!(took.is_err(), stops && base == 0, "{what}");
            if let Err(panic) = took {
                let text = panic.downcast_ref::<String>().expect("a text");
                assert!(
                    text.starts_with("i1 violated on node 70: slot 1 "),
                    "{text}"
                );
            }
        }
    }
}

/// more than a window behind a voter of the view, for longer than the lease, without a break
#[test]
fn a_node_is_behind_only_after_a_lease_at_that_distance() {
    let mut core = member(70, 0, &[], |cfg| cfg.lead_override = Some(10));
    let at = |core: &mut Core, now, cursor| {
        hear(core, now, 200, beat(cursor, Some(0)));
        core.behind(now)
    };
    assert_eq!(at(&mut core, 100, 10), None);
    for now in (200..=1_700).step_by(300) {
        assert_eq!(at(&mut core, now, 11), None, "{now}");
        // the end of a link brings the node no slot nearer
        core.on_link_up(now, 200);
    }
    assert_eq!((core.lag(), core.behind(1_701)), (11, Some(11)));
    assert_eq!(at(&mut core, 1_710, 25), Some(25));
    // one slot nearer than a window and a slot, and the time begins again
    core.on_message(1_720, 900, noops(0..15));
    assert_eq!((core.lag(), core.behind(1_720)), (10, None));
    assert_eq!(at(&mut core, 1_730, 26), None);
    assert_eq!(core.behind(3_230), None);
    assert_eq!(core.behind(3_231), Some(11));
    // out of the view it counts no more. a message of nobody that the node knows only brings the view to its time
    core.on_message(3_231, 1, Msg::Leaving);
    assert_eq!((core.lag(), core.behind(3_231)), (0, None));
}
