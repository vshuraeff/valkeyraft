use valkeyraft_core::RejectReason;

use super::*;
use crate::status::tests::{status, turn};

const LIMITS: Limits = Limits {
    delay: Duration::from_secs(1),
    timeout: Duration::from_secs(4),
};

/// nothing has ended
fn facts() -> Facts {
    Facts {
        ready: true,
        clients_gone: false,
        own: Proposals::default(),
        links_closed: false,
        store_ended: false,
        marker_in_doubt: false,
        log_closed: false,
    }
}

fn own(seen: bool, open: &[Slot], waiting: usize) -> Facts {
    let open = open.to_vec();
    Facts {
        own: Proposals {
            seen,
            open,
            waiting,
            lost: 0,
        },
        ..facts()
    }
}

/// each state: when its time is over, the state after it, facts that end it before, and whether its time
/// forces the stop when they are not there
#[test]
fn each_state_ends_with_its_facts_or_at_its_own_limit() {
    use State::*;
    let rows = [
        (
            Announced,
            1000,
            Closing,
            Facts {
                ready: false,
                ..facts()
            },
            false,
        ),
        (
            Closing,
            1000,
            Settling,
            Facts {
                clients_gone: true,
                ..facts()
            },
            false,
        ),
        (Settling, 3000, Leaving, own(true, &[], 0), true),
        (
            Leaving,
            3200,
            StoreStop,
            Facts {
                links_closed: true,
                ..facts()
            },
            false,
        ),
        (
            StoreStop,
            3500,
            LogClose,
            Facts {
                store_ended: true,
                ..facts()
            },
            true,
        ),
        (
            LogClose,
            4000,
            Exit,
            Facts {
                log_closed: true,
                ..facts()
            },
            true,
        ),
    ];
    let ms = Duration::from_millis;
    let nothing = facts();
    for (state, limit, following, done, forces) in &rows {
        let next = |spent, facts| next(*state, spent, facts, &LIMITS);
        assert_eq!(next(ms(0), done), Some((*following, false)), "{state:?}");
        assert_eq!(next(ms(*limit), done), Some((*following, false)));
        assert_eq!(next(ms(limit - 1), &nothing), None, "{state:?}");
        let over = Some((*following, *forces));
        assert_eq!(next(ms(*limit), &nothing), over, "{state:?}");
        // what ends another state does not end this one
        for (other, _, _, done, _) in rows.iter().filter(|row| row.0 != *state) {
            assert_eq!(next(ms(0), done), None, "{state:?} with that of {other:?}");
        }
    }
    for state in [Opening, Serving, Exit] {
        assert_eq!(
            next(state, Duration::from_secs(1 << 30), &facts(), &LIMITS),
            None
        );
    }
}

#[test]
fn only_an_open_slot_forces_the_stop_at_the_end_of_the_settling() {
    let end = Duration::from_secs(3);
    for (facts, ends_before, forced) in [
        (own(true, &[], 0), true, false),
        (own(true, &[3], 0), false, true),
        (own(true, &[3], 1), false, true),
        // it never had a slot, and no client heard that it is done
        (own(true, &[], 1), false, false),
        // the actor has not looked since: another one can have come after these
        (own(false, &[], 0), false, true),
    ] {
        let next = |spent| next(State::Settling, spent, &facts, &LIMITS);
        let ended = Some((State::Leaving, false));
        assert_eq!(next(Duration::ZERO), ended.filter(|_| ends_before));
        assert_eq!(next(end), Some((State::Leaving, forced)));
    }
}

/// a marker that can be pending forces the stop, also of a store that ended in time
#[test]
fn a_marker_in_doubt_forces_the_end_of_the_store_stop() {
    for (store_ended, spent) in [(true, 0), (false, 3500)] {
        let facts = Facts {
            store_ended,
            marker_in_doubt: true,
            ..facts()
        };
        let spent = Duration::from_millis(spent);
        let ended = next(State::StoreStop, spent, &facts, &LIMITS);
        assert_eq!(ended, Some((State::LogClose, true)), "{store_ended}");
        // it says nothing of another state
        assert_eq!(next(State::Leaving, Duration::ZERO, &facts, &LIMITS), None);
    }
}

#[test]
fn no_state_reaches_into_the_time_of_a_later_one() {
    use State::*;
    for timeout in [4000, 4001, 8000, 600_000] {
        let limits = Limits {
            delay: Duration::ZERO,
            timeout: Duration::from_millis(timeout),
        };
        let ends = [Closing, Settling, Leaving, StoreStop, LogClose].map(|state| limits.of(state));
        assert!(ends.is_sorted_by(|a, b| a < b), "{ends:?}");
        assert_eq!(ends[4], limits.timeout);
    }
}

fn id(seq: u64) -> EntryId {
    EntryId {
        origin: 0,
        incarnation: 1,
        seq,
    }
}

fn open(own: &Own) -> (Vec<Slot>, usize) {
    let Proposals { open, waiting, .. } = own.proposals();
    (open, waiting)
}

#[test]
fn a_proposal_is_open_until_its_own_entry_is_chosen() {
    let mut own = Own::recovered(0, &[]);
    own.proposes(id(1));
    own.proposes(id(2));
    assert_eq!(open(&own), (vec![], 2));
    own.sees(&Output::Proposed { id: id(1), slot: 3 });
    own.sees(&Output::ProposeRejected {
        id: id(2),
        reason: RejectReason::Fenced,
    });
    assert_eq!(open(&own), (vec![3], 0));
    // slot 3 is decided as a noop: the entry is still open, and then in another slot
    let noops = WalRecord::Noops {
        owner: 0,
        from: 3,
        to: 4,
    };
    own.sees(&Output::Persist(noops));
    assert_eq!(open(&own), (vec![3], 0));
    let decided = WalRecord::Decided {
        values: vec![(3, Value::Noop)],
    };
    own.sees(&Output::Persist(decided));
    assert_eq!(open(&own), (vec![3], 0));
    own.sees(&Output::Proposed { id: id(1), slot: 6 });
    assert_eq!(open(&own), (vec![6], 0));
    own.sees(&Output::Chosen {
        id: id(1),
        slot: 6,
        early: true,
    });
    assert_eq!(open(&own), (vec![], 0));
}

#[test]
fn what_an_earlier_life_proposed_is_open_until_its_slot_is_decided() {
    let accept = |ballot, slots: &[Slot]| WalRecord::Accept {
        ballot,
        owner: 0,
        from: slots[0],
        to: slots[slots.len() - 1] + 1,
        values: slots.iter().map(|&slot| (slot, control())).collect(),
    };
    fn control() -> Value {
        Value::Control {
            kind: 1,
            body: Default::default(),
        }
    }
    let decided = |slot| WalRecord::Decided {
        values: vec![(slot, Value::Noop)],
    };
    let noops = |owner, from, to| WalRecord::Noops { owner, from, to };
    let own_ballot = Ballot::implicit(0);
    let mut own = Own::recovered(
        0,
        &[
            accept(own_ballot, &[0, 3, 6, 9, 12, 15]),
            // the vote for another node is not a proposal
            accept(Ballot::implicit(1), &[1, 4]),
            decided(3),
            // those of another owner say nothing of this one's
            noops(1, 0, 9),
            noops(0, 6, 9),
        ],
    );
    assert_eq!(open(&own).0, [0, 9, 12, 15]);
    own.decided_below(1);
    assert_eq!(open(&own).0, [9, 12, 15]);
    own.sees(&Output::Persist(decided(9)));
    own.sees(&Output::Persist(noops(0, 10, 15)));
    assert_eq!(open(&own).0, [15]);
}

fn seen_at(status: &Status, states: &[(State, Duration)], state: State) -> Duration {
    let seen = states.iter().find(|(seen, _)| *seen == state);
    seen.unwrap_or_else(|| panic!("no {state:?}, {}", status.drain.state().word()))
        .1
}

/// the time of each state, without what a sleep of the thread adds
async fn course(status: &Status, limits: &Limits) -> (u8, Vec<(State, Duration)>) {
    let mut watched = status.drain.states();
    let began = Instant::now();
    let mut states = Vec::new();
    let watch = async {
        while *watched.borrow_and_update() != State::Exit {
            watched.changed().await.unwrap();
            states.push((*watched.borrow(), began.elapsed()));
        }
    };
    let outcome = Outcome::new();
    tokio::join!(drive(status, limits, &outcome), watch);
    // the code that stands
    (outcome.settle(99), states)
}

/// the store and the disk hang, a client does not leave and the actor stands still: the end comes in time
#[tokio::test(start_paused = true)]
async fn a_stop_that_nothing_helps_ends_at_its_time() {
    let status = status();
    status.turn(turn(None));
    status.drain.serves();
    assert!(status.drain.announce());
    let (code, states) = course(&status, &LIMITS).await;
    assert_eq!(code, FORCED);
    for (state, at) in [
        (State::Closing, 1000),
        (State::Settling, 2000),
        (State::Leaving, 4000),
        (State::StoreStop, 4200),
        (State::LogClose, 4500),
        (State::Exit, 5000),
    ] {
        let seen = seen_at(&status, &states, state);
        let at = Duration::from_millis(at);
        assert!(seen >= at && seen < at + 2 * LOOK, "{state:?} at {seen:?}");
    }
}

/// an own error in a stop is the reason of its end, also after a state has run out of time. the code of a stop
/// that has ended stays
#[tokio::test(start_paused = true)]
async fn the_code_of_a_forced_stop_and_of_an_own_error_is_the_first_one() {
    for error_first in [true, false] {
        let status = status();
        status.turn(turn(None));
        status.drain.serves();
        assert!(status.drain.announce());
        let outcome = Outcome::new();
        let left = async {
            let left = drive(&status, &LIMITS, &outcome).await;
            (left, outcome.settle(crate::FAILED))
        };
        let error = async {
            if error_first {
                reached(&mut status.drain.states(), State::LogClose).await;
                outcome.settle(crate::FAILED);
            }
        };
        let ((left, code), ()) = tokio::join!(left, error);
        assert_eq!(code, if error_first { crate::FAILED } else { FORCED });
        assert_eq!(left, LAST_LINE);
    }
}

/// the actor of a node that is not ready still has to look once more
#[tokio::test(start_paused = true)]
async fn a_stop_with_nothing_to_do_does_not_wait() {
    let status = status();
    status.turn(turn(Some(crate::status::Reason::NoQuorum)));
    status.drain.serves();
    assert!(status.drain.announce());
    assert_eq!(status.look().reason, Some(crate::status::Reason::Draining));
    let drain = &status.drain;
    drain.clients_gone.store(true, Release);
    drain.links_closed.store(true, Release);
    drain.log_closed.store(true, Release);
    drain.store_ends();
    let mut states = drain.states();
    let actor = async {
        reached(&mut states, State::Settling).await;
        drain.turn(&Own::recovered(0, &[]));
    };
    let ((code, states), ()) = tokio::join!(course(&status, &LIMITS), actor);
    assert_eq!(code, 0);
    assert!(seen_at(&status, &states, State::Exit) < Duration::from_millis(100));
}

/// what became of writes with a +OK, and what the code says of them when nothing is open any more
#[tokio::test(start_paused = true)]
async fn a_lost_write_forces_the_stop_that_waits_for_nothing() {
    let rejected = || Output::ProposeRejected {
        id: id(1),
        reason: RejectReason::Removed,
    };
    let chosen = || Output::Chosen {
        id: id(1),
        slot: 3,
        early: true,
    };
    type End<'a> = &'a dyn Fn(&mut Own);
    let rows: [(bool, End, u64); 5] = [
        (true, &|own| own.sees(&chosen()), 0),
        // its client heard that it was not done
        (false, &|own| own.sees(&rejected()), 0),
        (true, &|own| own.sees(&rejected()), 1),
        // a base file passed its slot, so nobody here will know
        (true, &|own| assert_eq!(own.passed(4), 1), 1),
        (false, &|own| assert_eq!(own.passed(4), 1), 0),
    ];
    for (row, (acknowledged, ends, lost)) in rows.into_iter().enumerate() {
        let mut own = Own::recovered(0, &[]);
        own.proposes(id(1));
        own.sees(&Output::Proposed { id: id(1), slot: 3 });
        if acknowledged {
            own.acknowledges(id(1));
        }
        ends(&mut own);
        assert_eq!(open(&own), (vec![], 0), "row {row}");

        let status = status();
        status.turn(turn(Some(crate::status::Reason::Removed)));
        status.drain.serves();
        assert!(status.drain.announce());
        let drain = &status.drain;
        for fact in [&drain.clients_gone, &drain.links_closed, &drain.log_closed] {
            fact.store(true, Release);
        }
        drain.store_ends();
        let mut states = drain.states();
        let actor = async {
            reached(&mut states, State::Settling).await;
            drain.turn(&own);
        };
        let ((code, states), ()) = tokio::join!(course(&status, &LIMITS), actor);
        assert_eq!(code, if lost == 0 { 0 } else { FORCED }, "row {row}");
        assert_eq!(drain.json()["lost_writes"], lost, "row {row}");
        assert!(seen_at(&status, &states, State::Exit) < Duration::from_millis(100));
    }
}

/// a signal while the log is read finds no state to begin from
#[test]
fn a_stop_begins_once_and_only_in_a_node_that_serves() {
    let status = status();
    assert!(!status.drain.announce());
    assert!(status.drain.json().is_null());
    status.drain.serves();
    assert!(status.drain.announce());
    assert!(!status.drain.announce());
    assert_eq!(status.drain.json()["state"], "announced");
}
