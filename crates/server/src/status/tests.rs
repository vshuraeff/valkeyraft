use std::sync::Arc;

use super::*;

/// node 1 of three. its addresses and paths have names that nothing may show
pub(crate) fn status() -> Arc<Status> {
    let config = Config::parse(
        r#"
cluster_name = "shown-cluster"
node_id = 1
client_addr = "private-host:7000"
peer_addr = "private-host:7100"
backend_addr = "private-host:6380"
wal_dir = "/private-dir"
password_env = "PRIVATE_VARIABLE"
[[members]]
id = 0
addr = "private-host:7101"
[[members]]
id = 1
addr = "private-host:7100"
[[members]]
id = 2
addr = "private-host:7102"
"#,
    );
    Arc::new(Status::new(&config.unwrap()))
}

/// a turn that ends with this answer to a client
pub(crate) fn turn(refused: Option<Reason>) -> Turn {
    Turn {
        refused,
        ..Turn::default()
    }
}

/// a voter of the only ring
pub(crate) const VOTER: Place = Place {
    votes: [true, false],
    in_view: true,
    arbiter: false,
    unproved: false,
};

/// a voter with a link that has said nothing yet
pub(crate) fn linked() -> Said {
    Said {
        listed: true,
        place: VOTER,
        link_up: true,
        ..Said::default()
    }
}

/// this one, begun before
pub(crate) fn begun(mut status: Status, before: Duration) -> Arc<Status> {
    status.start = Instant::now().checked_sub(before).unwrap();
    Arc::new(status)
}

/// one that began before, with another lease
pub(crate) fn status_since(before: Duration, lease: Duration) -> Arc<Status> {
    let mut status = status();
    let inner = Arc::get_mut(&mut status).unwrap();
    inner.start = Instant::now().checked_sub(before).unwrap();
    inner.lease = lease;
    status
}

#[test]
fn the_numbers_of_a_reason_and_of_a_backend_find_them_again() {
    for (at, reason) in Reason::ALL.into_iter().enumerate() {
        assert_eq!(reason as usize, at);
    }
    let status = status();
    for backend in Backend::ALL {
        for marker in [0, 1, 1 << 50] {
            let held = Held { backend, marker };
            status.hold(held);
            assert_eq!(status.held(), held);
        }
    }
}

#[test]
fn a_turn_comes_back_as_it_was_written() {
    let turn = Turn {
        at: 1,
        refused: Some(Reason::SignIn),
        held: Held {
            backend: Backend::KeptOther,
            marker: 2,
        },
        backend_online: true,
        oldest: 3,
        cursor: 4,
        cursor_moved: 5,
        lag: 15,
        applied: Some(6),
        t_eff: 9,
        replay_end: 10,
        target: Some(7),
        ahead: Some(16),
        fence: Some(8),
        witness: None,
        quorum_votes: 12,
        lease: Lease {
            held: true,
            margin: -13,
            missing: 14,
        },
        identity: Identity {
            uid: u64::MAX,
            lineage: Some(std::array::from_fn(|at| at as u8)),
            born: true,
            votes: 11,
        },
        place: Place {
            votes: [false, true],
            in_view: true,
            arbiter: true,
            unproved: true,
        },
        only_log: true,
    };
    for turn in [turn, Turn::default()] {
        assert_eq!(Turn::of(turn.words()), turn);
    }
    let word = |refused| Said {
        refused,
        ..Said::default()
    };
    for known in REFUSED {
        let said = word(Some(known));
        assert_eq!(Said::of(said.words()), said);
    }
    let other = Said::of(word(Some("private")).words());
    assert_eq!(other, word(Some("other")));
    for bits in 0..1 << 18 {
        let flag = |place: u32| bits >> place & 1 != 0;
        let beat = Beat {
            at: 1,
            ready: flag(0),
            hears_all: flag(1),
            joined: flag(2),
            born: flag(3),
            ..Beat::default()
        };
        let said = Said {
            beat: flag(4).then_some(beat),
            named: flag(5).then_some(u64::MAX),
            said: flag(6).then_some(flag(7)),
            wal: flag(8).then_some((3, flag(9), flag(10))),
            listed: flag(11),
            link_up: flag(12),
            place: Place {
                votes: [flag(13), flag(14)],
                in_view: flag(15),
                arbiter: flag(16),
                unproved: flag(17),
            },
            refused: flag(12).then_some("level"),
        };
        assert_eq!(Said::of(said.words()), said);
    }
}

/// /rollout judges the last turn by the time of the question, so an actor that stands still says no
#[test]
fn the_word_of_a_peer_gets_old_without_a_turn() {
    let lease = Duration::from_secs(60);
    let status = status_since(Duration::from_secs(100), lease);
    let beat = |age: Duration| Beat {
        at: status.now() - age.as_micros() as u64,
        ready: true,
        hears_all: true,
        ..Beat::default()
    };
    let whole = Turn {
        place: VOTER,
        ..turn(None)
    };
    let says = |ages: [Option<u64>; 2]| {
        for (peer, age) in status.peers().zip(ages) {
            let beat = age.map(|age| beat(Duration::from_secs(age)));
            let said = Said { beat, ..linked() };
            status.said(peer, said);
        }
    };
    let told = status.rollout(None).unwrap_err();
    assert!(told.contains("does not know the voters yet"), "{told}");
    says([Some(0), Some(0)]);
    status.turn(whole);
    assert_eq!(status.rollout(None), Ok(()));
    // it is no part of an answer before its turn
    says([Some(0), Some(61)]);
    assert_eq!(status.rollout(None), Ok(()));
    status.turn(whole);
    let old = "node 2 is silent for 61.0 s";
    assert_eq!(status.rollout(None), Err(old.into()));
    assert_eq!(status.rollout(Some(&[2].into())), Ok(()));
    says([Some(0), None]);
    status.turn(whole);
    let silent = "node 2 is silent since its link opened";
    assert_eq!(status.rollout(None), Err(silent.into()));
    // the link has just ended, and the word is still there
    says([Some(0), Some(0)]);
    let refused = Said {
        beat: Some(beat(Duration::ZERO)),
        link_up: false,
        refused: Some("wrong_target"),
        ..linked()
    };
    status.said(status.peer(2).unwrap(), refused);
    status.turn(whole);
    let gone = "node 2 is without a link to this node: wrong_target";
    assert_eq!(status.rollout(None), Err(gone.into()));
}

/// the last turn of an actor that stands still is no fact for longer than a lease
#[test]
fn a_stalled_actor_says_no() {
    let status = status_since(Duration::from_secs(100), Duration::from_millis(20));
    let at = u64::MAX;
    let beat = Beat {
        at,
        ready: true,
        hears_all: true,
        ..Beat::default()
    };
    for peer in status.peers() {
        let said = Said {
            beat: Some(beat),
            ..linked()
        };
        status.said(peer, said);
    }
    status.turn(Turn {
        place: VOTER,
        ..turn(None)
    });
    std::thread::sleep(Duration::from_millis(30));
    let stalled = "this node is not ready: stalled";
    assert_eq!(status.rollout(None), Err(stalled.into()));
}

/// a node that is not ready for one reason and then for another. between the two a client was refused at
/// each moment, so no reader may find it ready, wherever the writer stands and however long
#[test]
fn a_writer_that_stops_anywhere_leaves_the_last_verdict() {
    let s = Duration::from_secs;
    let status = status_since(s(100), s(2));
    let hangs = Turn {
        oldest: status.now() - 40_000_000,
        ..turn(None)
    };
    let refuses = turn(Some(Reason::NoQuorum));
    let (hung, refused) = (Some(Reason::BackendHung), Some(Reason::NoQuorum));
    for (first, second, was, is) in [
        (hangs, refuses, hung, refused),
        (refuses, hangs, refused, hung),
    ] {
        status.turn(first);
        assert_eq!(status.look().reason, was);
        let mut steps = 0;
        let next = status.look_at(second).turn;
        status.turns.write(next.words(), || {
            steps += 1;
            // the turn is there with the last step, the count, and not before
            let expected = if steps > WORDS { is } else { was };
            let look = status.look();
            assert_eq!(look.reason, expected, "after {steps} stores");
            let whole = if steps > WORDS { second } else { first };
            assert_eq!(
                (look.turn.refused, look.turn.oldest),
                (whole.refused, whole.oldest)
            );
        });
        assert_eq!(steps, WORDS + 1);
    }
}

/// turns that end between any two loads of a reader: it gives one of them whole, the last one
#[test]
fn a_reader_gets_one_whole_turn() {
    let whole = |n: u64| Turn {
        at: n,
        oldest: n,
        cursor: n,
        cursor_moved: n,
        applied: Some(n),
        t_eff: n,
        replay_end: n,
        target: Some(n),
        fence: Some(n),
        witness: Some(n),
        quorum_votes: n,
        identity: Identity {
            uid: n,
            lineage: Some((u128::from(n) << 64 | u128::from(n)).to_be_bytes()),
            born: n & 1 != 0,
            votes: n,
        },
        place: Place::of([1, 2, 4, 8, 16].map(|bit| n & bit != 0)),
        ..Turn::default()
    };
    for at in 0..WORDS {
        for more in 1..=3 {
            let turns = Turns::default();
            turns.write(whole(1).words(), || ());
            let mut loads = 0;
            let read = turns.read(|| {
                if loads == at {
                    (2..2 + more).for_each(|n| turns.write(whole(n).words(), || ()));
                }
                loads += 1;
            });
            assert_eq!(
                Turn::of(read),
                whole(1 + more),
                "{more} turns before load {at}"
            );
            assert_eq!(loads, 2 * WORDS);
        }
    }

    // a turn that is written while a reader takes what stands beside it is read again
    let turns = Turns::default();
    turns.write(whole(1).words(), || ());
    let mut sides = 0;
    let (read, side) = turns.read_beside(
        || (),
        |_| {
            sides += 1;
            if sides == 1 {
                turns.write(whole(2).words(), || ());
            }
            sides
        },
    );
    assert_eq!((Turn::of(read), side), (whole(2), 2));

    let turns = Turns::default();
    std::thread::scope(|threads| {
        threads.spawn(|| (1..=200_000).for_each(|n| turns.write(whole(n).words(), || ())));
        let mut last = 0;
        while last < 200_000 {
            let read = Turn::of(turns.read(|| ()));
            assert!(read.at >= last, "{} after {last}", read.at);
            last = read.at;
            assert!(last == 0 || read == whole(last), "{read:?}");
        }
    });
}

/// the lines come from two threads. whichever ends the other one's line, the last word is right after the
/// next turn
#[test]
fn the_actor_corrects_what_the_other_thread_told() {
    let mut status = status_since(Duration::from_secs(100), crate::testing::WAIT);
    let told = |status: &Status| Reason::of(status.told.load(Relaxed));
    let (mut actor, mut other) = (Teller::default(), Teller::default());
    other.watch(&status);
    assert_eq!(told(&status), Some(Reason::Starting));
    let look = status.turn(turn(None));
    actor.turn(&status, &look);
    assert_eq!(told(&status), None);
    // the actor finished a turn, so it is its word
    status.turn(turn(Some(Reason::NoQuorum)));
    other.watch(&status);
    assert_eq!(told(&status), None);
    // the turn is older than the lease
    Arc::get_mut(&mut status).unwrap().lease = Duration::ZERO;
    other.watch(&status);
    assert_eq!(told(&status), Some(Reason::Stalled));
    Arc::get_mut(&mut status).unwrap().lease = crate::testing::WAIT;
    let look = status.turn(turn(None));
    actor.turn(&status, &look);
    assert_eq!(told(&status), None);
}

/// the first word that applies, and none exactly when a client gets no refusal
#[test]
fn the_first_reason_that_applies_is_the_answer() {
    let bits = [false, true];
    use Stand::{Learner, Leaving, LogCut, NotAdded, Removed, Voter};
    let stands = [Voter, NotAdded, LogCut, Learner, Leaving, Removed];
    for (stand, backend) in stands
        .into_iter()
        .flat_map(|stand| Backend::ALL.map(|backend| (stand, backend)))
    {
        for bit in 0..2048 {
            let on = |at: u32| bits[bit >> at & 1];
            let admission = Admission {
                ready_once: on(0),
                backend_online: on(1),
                quorum: on(2),
                sign_in: on(3),
                born: on(4),
                target_fixed: on(5),
                link_refused: on(6),
                others_suffice: on(7),
                stand,
                lacks_a_donor: on(8),
                behind: on(9),
                backend_ahead: on(10),
            };
            let Admission {
                stand: _,
                ready_once,
                backend_online,
                quorum,
                sign_in,
                born,
                target_fixed,
                link_refused,
                others_suffice,
                lacks_a_donor,
                behind,
                backend_ahead,
            } = admission;
            let down = !matches!(
                backend,
                Backend::KeptAhead
                    | Backend::KeptOther
                    | Backend::KeptUnproved
                    | Backend::NoBaseTEff
                    | Backend::NoBaseFile
                    | Backend::Foreign
                    | Backend::Open
            );
            let kept = matches!(
                backend,
                Backend::KeptAhead | Backend::KeptOther | Backend::KeptUnproved
            );
            // a learner is not on its way to a birth of its own
            let joins = !born && stand != Learner;
            let table = [
                (stand == Removed, Reason::Removed),
                (stand == Leaving, Reason::Leaving),
                (link_refused && joins, Reason::PeerRefused),
                (
                    link_refused && !quorum && !others_suffice,
                    Reason::PeerRefused,
                ),
                (!backend_online && down, Reason::BackendDown),
                (stand == NotAdded, Reason::NotAdded),
                (stand == LogCut, Reason::LogCut),
                (joins, Reason::Joining),
                (!quorum, Reason::NoQuorum),
                (!ready_once && !target_fixed, Reason::TooFewWitnesses),
                (
                    !backend_online && backend == Backend::Foreign,
                    Reason::ForeignData,
                ),
                (
                    !backend_online && backend == Backend::NoBaseFile,
                    Reason::NoBaseFile,
                ),
                (
                    !backend_online && backend == Backend::NoBaseTEff,
                    Reason::NoBaseTEff,
                ),
                (!backend_online && kept, Reason::BackendKept),
                (!backend_online, Reason::Rebuilding),
                (lacks_a_donor, Reason::LogCut),
                // also when it was ready once: only the table at its cursor lets it serve
                (stand == Learner, Reason::Learner),
                (!ready_once && backend_ahead, Reason::BackendAhead),
                (!ready_once, Reason::CatchingUp),
                (behind, Reason::Behind),
                (!sign_in, Reason::SignIn),
            ];
            let refused = admission.refused(backend);
            if stand == Voter && ready_once && backend_online && quorum && sign_in && !behind {
                assert_eq!(refused, None);
            } else {
                let first = table.iter().find(|row| row.0).map(|row| row.1);
                assert_eq!(refused, first, "{stand:?} {backend:?} {bit:011b}");
            }
        }
    }
}

#[test]
fn ages_judge_an_actor_that_stands_still_and_a_backend_that_hangs() {
    let s = Duration::from_secs;
    let health = |turn_age, refused, oldest| Health {
        turn_age,
        draining: false,
        refused,
        oldest,
        lease: s(2),
    };
    // a start may take any time
    assert!(health(None, None, None).alive());
    assert_eq!(health(None, None, None).not_ready(), Some(Reason::Starting));
    // nothing that makes a node unready makes it dead, an actor that stands still does
    for reason in Reason::ALL {
        assert!(health(Some(s(59)), Some(reason), Some(s(9999))).alive());
    }
    assert!(!health(Some(s(60)), None, None).alive());

    let fresh = Some(s(1));
    let rows = [
        (fresh, None, None, None),
        (fresh, None, Some(s(30)), None),
        (fresh, None, Some(s(31)), Some(Reason::BackendHung)),
        (
            fresh,
            Some(Reason::Learner),
            Some(s(31)),
            Some(Reason::BackendHung),
        ),
        // these say more than that the oldest slot is old
        (
            fresh,
            Some(Reason::Rebuilding),
            Some(s(31)),
            Some(Reason::Rebuilding),
        ),
        (
            fresh,
            Some(Reason::CatchingUp),
            Some(s(31)),
            Some(Reason::CatchingUp),
        ),
        (
            fresh,
            Some(Reason::SignIn),
            Some(s(30)),
            Some(Reason::SignIn),
        ),
        (
            fresh,
            Some(Reason::SignIn),
            Some(s(31)),
            Some(Reason::BackendHung),
        ),
        (
            fresh,
            Some(Reason::Behind),
            Some(s(30)),
            Some(Reason::Behind),
        ),
        (
            fresh,
            Some(Reason::Behind),
            Some(s(31)),
            Some(Reason::BackendHung),
        ),
        // what the actor said last is old
        (Some(s(2)), None, None, Some(Reason::Stalled)),
        (
            Some(s(2)),
            Some(Reason::NoQuorum),
            Some(s(31)),
            Some(Reason::Stalled),
        ),
    ];
    for (turn_age, refused, oldest, expected) in rows {
        let found = health(turn_age, refused, oldest).not_ready();
        assert_eq!(found, expected, "{turn_age:?} {refused:?} {oldest:?}");
        // a stop hides all but an actor that stands still
        let stops = Health {
            draining: true,
            ..health(turn_age, refused, oldest)
        };
        let expected = expected.filter(|reason| *reason == Reason::Stalled);
        assert_eq!(stops.not_ready(), expected.or(Some(Reason::Draining)));
    }
}

#[test]
fn the_oldest_slot_keeps_its_time_until_it_is_applied() {
    let mut queue = Queue::default();
    let same = SAME_TIME.as_micros() as u64;
    let mut oldest = |now, cursor, applied| {
        queue.update(now, cursor, applied);
        (queue.oldest(), queue.delivered.len())
    };
    assert_eq!(oldest(1, 0, None), (0, 0));
    assert_eq!(oldest(10, 3, None), (10, 1));
    // delivered later, but the older ones still wait
    let later = 10 + same;
    assert_eq!(oldest(later, 5, None), (10, 2));
    assert_eq!(oldest(later, 5, Some(1)), (10, 2));
    assert_eq!(oldest(later, 5, Some(2)), (later, 1));
    assert_eq!(oldest(later, 5, Some(4)), (0, 0));
    // one entry holds what comes within the same time, so a long wait costs little memory
    let again = 2 * later;
    for more in 0..same {
        assert_eq!(oldest(again + more, 6 + more, Some(4)), (again, 1));
    }
    assert_eq!(queue.moved, again + same - 1);
}

#[test]
fn a_flush_and_a_replay_show_the_time_since_their_last_step() {
    let status = status();
    let age = || status.rebuild_progress_age(&status.look());
    assert_eq!(age(), None);
    let pause = Duration::from_millis(20);
    let failed = || status.backend_failed(&BackendError::Closed);
    let ends: [&dyn Fn(); 3] = [&|| status.rebuild_ends(), &failed, &|| {
        status.backend_kept(3, Backend::KeptOther)
    }];
    for end in ends {
        status.recovering();
        assert_eq!(age(), None);
        // the store goes on with the ACL, a flush and its log
        status.backend_open();
        std::thread::sleep(pause);
        assert!(age().unwrap() >= pause);
        end();
        assert_eq!(age(), None);
    }
}

/// what runs is a fact of the store and of what was delivered. the reason comes from other facts too, and
/// any of them can win
#[test]
fn no_reason_hides_or_shows_the_age_of_the_progress() {
    let status = status();
    let reasons = || Reason::ALL.into_iter().map(Some).chain([None]);
    let shows = |replay_end, held| {
        let mut shown = reasons().map(|refused| {
            status.turn(Turn {
                refused,
                held,
                cursor: 5,
                applied: Some(1),
                oldest: 1,
                replay_end,
                ..Turn::default()
            });
            status.rebuild_progress_age(&status.look()).is_some()
        });
        let first = shown.next().unwrap();
        assert!(shown.all(|other| other == first));
        first
    };
    let kept = Held {
        backend: Backend::KeptOther,
        marker: 9,
    };
    status.backend_open();
    assert!(shows(0, Held::OPEN), "the store replays its own log");
    status.rebuild_ends();
    status.applied_below(2);
    assert!(shows(5, Held::OPEN), "slots 2 to 4 are left of the replay");
    assert!(!shows(5, kept), "nothing is applied to it");
    assert!(!shows(2, Held::OPEN), "slots 2 to 4 are live writes");
    // the actor stands still with what it knew, and the store goes on
    status.applied_below(5);
    assert!(!shows(5, Held::OPEN), "the replay is over");
}

/// the begin of a replay is progress, also when nothing was rebuilt before it. the slots of a cold
/// start can be delivered before the backend is open and after it
#[test]
fn a_replay_without_a_first_apply_shows_its_age() {
    let pause = Duration::from_millis(20);
    for open_first in [false, true] {
        let status = status_since(Duration::from_secs(100), Duration::from_secs(2));
        let opened = || {
            status.backend_open();
            status.rebuild_ends();
        };
        let age = || status.rebuild_progress_age(&status.look());
        if open_first {
            opened();
            std::thread::sleep(pause);
        }
        let open = Turn {
            held: Held::OPEN,
            ..Turn::default()
        };
        let waits = Turn {
            oldest: status.now(),
            cursor: 5,
            replay_end: 5,
            ..open
        };
        if !open_first {
            std::thread::sleep(pause);
            opened();
        }
        // nothing to apply is no replay
        status.turn(open);
        assert_eq!(age(), None);
        let before = status.now();
        status.turn(waits);
        let first = age().unwrap();
        let since = Duration::from_micros(status.now() - before);
        assert!(first < pause + since, "it began just now: {first:?}");
        std::thread::sleep(pause);
        // the turns go on, and nothing is applied
        status.turn(waits);
        assert!(age().unwrap() >= first + pause);
        let before = status.now();
        status.progressed();
        let last = age().unwrap();
        let since = Duration::from_micros(status.now() - before);
        assert!(last <= since, "it went on just now: {last:?}");
    }
}

/// the state of the backend takes 8 bits of the word. a marker that does not fit is never shown as another one
#[test]
fn a_marker_is_shown_whole_or_as_the_limit() {
    let status = status();
    let limit = "72057594037927935 or higher";
    for (marker, shown) in [
        (0, json!(0)),
        (MARKER_LIMIT - 1, json!(MARKER_LIMIT - 1)),
        (MARKER_LIMIT, json!(limit)),
        (MARKER_LIMIT + 1, json!(limit)),
        (Slot::MAX, json!(limit)),
    ] {
        for (kept, log) in [
            (Backend::KeptAhead, "missing"),
            (Backend::KeptOther, "other"),
            (Backend::KeptUnproved, "unproved"),
            (Backend::NoBaseTEff, "no_base_t_eff"),
        ] {
            status.backend_kept(marker, kept);
            let json: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
            assert_eq!(json["backend"]["marker"], shown, "{marker}");
            assert_eq!(json["backend"]["state"], "kept");
            assert_eq!(json["backend"]["log_at_marker"], log);
        }
    }
}

/// the slot of a peer and the time since it moved are of one heartbeat
#[test]
fn a_heartbeat_with_the_same_slot_leaves_its_age() {
    let status = status();
    let peer = || {
        let json: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
        let peer = &json["peers"][0];
        let age = peer["first_open_slot_moved_s"].as_f64();
        (
            peer["first_open_slot"].as_u64(),
            age,
            peer["witness"] == true,
        )
    };
    assert_eq!(peer(), (None, None, false));
    let pause = Duration::from_millis(20);
    // slot 0 is a slot too
    for slot in [0, 7] {
        let before = Instant::now();
        status.heartbeat(0, slot, false);
        let (shown, age, witness) = peer();
        assert_eq!((shown, witness), (Some(slot), false));
        assert!(age.unwrap() <= before.elapsed().as_secs_f64());
        std::thread::sleep(pause);
        status.heartbeat(0, slot, true);
        let (shown, age, witness) = peer();
        assert_eq!((shown, witness), (Some(slot), true));
        assert!(age.unwrap() >= pause.as_secs_f64());
    }
}

/// /status is JSON with the facts of the node, and shows no address, no path and no name but the one of the
/// cluster
/// a build that is heard and that no turn has shown yet stands beside nothing of an older turn
#[test]
fn a_build_comes_with_its_turn() {
    let status = status();
    let shown = || {
        let all: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
        all["peers"][1]["build"].clone()
    };
    for peer in status.peers() {
        status.said(peer, linked());
    }
    status.peer_build(2, "old");
    status.turn(turn(None));
    status.peer_build(2, "new");
    assert_eq!(shown(), "old");
    status.turn(turn(None));
    assert_eq!(shown(), "new");
}

/// a peer comes and goes with the table: an id is a u16, a list has gaps, and an answer shows the peers of its turn.
/// the voters are those of the newest ring
#[test]
fn an_answer_has_the_peers_of_its_turn_by_their_ids() {
    let status = status();
    let shown = || {
        let all: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
        let ids = all["peers"].as_array().unwrap().iter();
        let ids: Vec<_> = ids.map(|peer| peer["id"].as_u64().unwrap()).collect();
        let counts = ["/nodes", "/quorum/heard", "/quorum/size", "/quorum/votes"];
        let counts = counts.map(|name| all.pointer(name).unwrap().as_u64());
        let votes = all["quorum"]["held"].is_boolean();
        (ids, counts, votes, all["view"].clone())
    };
    let says = |id, votes, in_view| {
        let place = Place {
            votes,
            in_view,
            ..VOTER
        };
        let peer = status.peer(id).unwrap();
        status.said(peer, Said { place, ..linked() });
        status.heard(id, Instant::now());
    };
    let turn = |votes, in_view| {
        status.turn(Turn {
            place: Place {
                votes,
                in_view,
                ..VOTER
            },
            quorum_votes: 1,
            ..turn(None)
        })
    };
    assert_eq!(shown().0, [0, 2], "those of the file before the first turn");
    says(0, [true, false], true);
    says(2, [true, false], true);
    turn([true, false], true);
    let three = [Some(3), Some(3), Some(2), Some(1)];
    assert_eq!(shown(), (vec![0, 2], three, true, json!([0, 1, 2])));

    // 300 is promoted in the place of 0, and 65 stays a learner. no turn lists them yet
    for id in [300, 65, 300] {
        status.meets(id);
    }
    assert_eq!(shown().0, [0, 2]);
    says(0, [true, false], true);
    says(2, [true, true], true);
    says(300, [false, true], false);
    says(65, [false, false], false);
    turn([true, true], true);
    assert_eq!(
        shown(),
        (vec![0, 2, 65, 300], three, true, json!([0, 1, 2]))
    );

    // it votes in the old ring alone: its lease still counts, and it is none of the newest voters
    turn([true, false], true);
    assert_eq!((shown().1[3], shown().2), (None, true));

    // 0 is gone, and this node votes no more either
    status.said(status.peer(0).unwrap(), Said::default());
    says(300, [true, false], true);
    says(2, [true, false], true);
    turn([false, false], false);
    let two = [Some(2), Some(2), Some(2), None];
    assert_eq!(shown(), (vec![2, 65, 300], two, false, json!([2, 300])));
}

#[test]
fn the_document_holds_the_facts_and_nothing_private() {
    let status = status();
    let json = || serde_json::from_str::<serde_json::Value>(&status.json()).unwrap();
    let starting = json();
    assert_eq!(starting["state"], "starting");
    assert_eq!(starting["reason"], "starting");
    assert_eq!(starting["cluster_name"], "shown-cluster");
    for unknown in [
        "nodes",
        "turn_age_s",
        "uid",
        "lineage",
        "born",
        "votes",
        "first",
        "birth",
        "lost",
        "rolled_back",
        "detail",
    ] {
        assert_eq!(starting[unknown], serde_json::Value::Null, "{unknown}");
    }

    status.log_opens(100);
    status.log_record(40);
    status.heard(0, std::time::Instant::now());
    status.heartbeat(0, 9, true);
    status.peer(0).unwrap().applied.set(Some(8));
    let beat = Beat {
        ready: true,
        ..Beat::default()
    };
    let said = [
        Said {
            beat: Some(beat),
            named: Some(0xab),
            said: Some(true),
            wal: Some((0xab, true, true)),
            ..linked()
        },
        Said {
            place: Place {
                in_view: false,
                ..VOTER
            },
            link_up: false,
            refused: Some("cluster"),
            ..linked()
        },
    ];
    for (peer, said) in status.peers().zip(said) {
        status.said(peer, said);
    }
    status.backend_kept(12, Backend::KeptAhead);
    // 64 characters are shown, and only printable ASCII
    status.peer_build(2, &format!("1.2 \"a\"\n\u{e9}{}", "y".repeat(100)));
    let ring = NotBorn::Wait(Wait::Answers(vec![2]));
    status.joining(Some(&ring));
    let first = First {
        epoch: 0,
        start: 0,
        digest: 0xd1,
        origin: None,
    };
    let uids = vec![(0, 0xab), (1, 0xcd)];
    status.first.set(first).unwrap();
    status.birth.set(Birth { first, uids }).unwrap();
    let mut queue = Queue::default();
    queue.update(status.now(), 9, Some(6));
    status.turn(Turn {
        identity: Identity {
            uid: 0xfedc_ba98_7654_3210,
            lineage: Some([0x0a; 16]),
            born: false,
            votes: 21,
        },
        place: VOTER,
        quorum_votes: 1,
        lease: Lease {
            held: false,
            margin: -1,
            missing: 2,
        },
        held: status.held(),
        oldest: queue.oldest(),
        cursor: 9,
        cursor_moved: queue.moved,
        applied: Some(6),
        target: Some(7),
        fence: Some(4),
        witness: Some(9),
        ..turn(Some(Reason::BackendKept))
    });
    let status = json();
    for (field, expected) in [
        ("/state", "running".into()),
        ("/ready", false.into()),
        ("/reason", "backend_kept".into()),
        ("/role", "data".into()),
        ("/node_id", 1.into()),
        ("/cluster_name", "shown-cluster".into()),
        ("/profile", valkeyraft_backend::PROFILE.into()),
        ("/uid", "fedcba9876543210".into()),
        ("/lineage", "0a".repeat(16).into()),
        ("/born", false.into()),
        ("/first/digest", "00000000000000d1".into()),
        ("/first/origin", serde_json::Value::Null),
        ("/birth/1", "00000000000000cd".into()),
        ("/lost", serde_json::Value::Null),
        ("/rolled_back", serde_json::Value::Null),
        (
            "/detail",
            "not joined: no answer to the join from nodes [2]".into(),
        ),
        ("/votes", 21.into()),
        ("/log/read_bytes", 40.into()),
        ("/log/start_bytes", 100.into()),
        ("/nodes", 3.into()),
        ("/quorum/heard", 2.into()),
        ("/quorum/votes", 1.into()),
        ("/quorum/size", 2.into()),
        ("/quorum/held", false.into()),
        ("/quorum/margin", (-1).into()),
        ("/quorum/missing", 2.into()),
        ("/view", vec![0, 1].into()),
        ("/fence", 4.into()),
        ("/target", 7.into()),
        ("/first_open_slot", 9.into()),
        ("/applied", 6.into()),
        ("/apply/queue", 2.into()),
        ("/backend/state", "kept".into()),
        ("/backend/marker", 12.into()),
        ("/backend/log_at_marker", "missing".into()),
        ("/backend/error_class", serde_json::Value::Null),
        ("/peers/0/first_open_slot", 9.into()),
        ("/peers/0/applied", 8.into()),
        ("/peers/1/last_contact_s", serde_json::Value::Null),
        ("/peers/0/refused", serde_json::Value::Null),
        ("/peers/1/refused", "cluster".into()),
        ("/peers/0/link_up", true.into()),
        ("/peers/1/link_up", false.into()),
        ("/peers/0/build", serde_json::Value::Null),
        ("/peers/0/ready", true.into()),
        ("/peers/0/hears_all", false.into()),
        ("/peers/0/named_uid", "00000000000000ab".into()),
        ("/peers/0/said/born", true.into()),
        ("/peers/0/uid", "00000000000000ab".into()),
        ("/peers/0/joined", true.into()),
        ("/peers/0/born", true.into()),
        // a peer that said nothing has not said no
        ("/peers/1/ready", serde_json::Value::Null),
        ("/peers/1/said", serde_json::Value::Null),
        ("/peers/1/uid", serde_json::Value::Null),
        ("/peers/1/born", serde_json::Value::Null),
        (
            "/peers/1/build",
            format!("1.2 \"a\"??{}", "y".repeat(55)).into(),
        ),
    ] {
        assert_eq!(status.pointer(field), Some(&expected), "{field}");
    }
    assert!(!status.to_string().to_lowercase().contains("private"));
}

/// each reason that keeps a node from its birth, or from its first table, goes away with it
#[test]
fn the_document_names_what_the_join_waits_for() {
    let status = status();
    let shown = || {
        let all: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
        all["detail"].as_str().map(str::to_owned)
    };
    for (why, text) in [
        (
            NotBorn::Wait(Wait::NotHeard(vec![0, 7, 63, 64, 65534])),
            "not joined: no open link of nodes [0, 7, 63, 64, 65534]",
        ),
        (
            NotBorn::Wait(Wait::NotJoined(vec![2])),
            "joined and not born: nodes [2] have not said that they joined",
        ),
        (
            NotBorn::Wait(Wait::Answers(vec![2])),
            "not joined: no answer to the join from nodes [2]",
        ),
        (
            NotBorn::Wait(Wait::OnlyVoter),
            "not joined: a first start needs two voters or more",
        ),
        (
            NotBorn::Table(NoTable::NotAdded),
            "without a table of members: no member knows of an addition of this node",
        ),
        (
            NotBorn::Table(NoTable::Cut { peer: 2, base: 9 }),
            "without a table of members: node 2 lets nobody begin below slot 9, so this node needs a base file",
        ),
        (
            NotBorn::NoFile(NoTable::Cut { peer: 2, base: 9 }),
            "without a table of members: node 2 lets nobody begin below slot 9, so this node needs a base file, and no \
             member has offered a suitable file yet",
        ),
        (
            NotBorn::Bound {
                node: 1,
                named: 0xab,
                uid: u64::MAX,
            },
            "node 1: the first start is bound to uid 00000000000000ab for this id, and this directory has uid \
             ffffffffffffffff. Put the latest directory of this node back, never a copy: a copy has the same uid. Do \
             not start the cluster with empty directories, because the others can have answered writes without this \
             node.",
        ),
    ] {
        status.joining(Some(&why));
        assert_eq!(shown().as_deref(), Some(text));
    }
    status.joining(None);
    assert_eq!(shown(), None);
}

/// a log that has ended says so in `detail` in place of a wait, and names the uids and the way on
#[test]
fn the_document_tells_how_a_log_ended() {
    let named = 0xab;
    let (seen, had) = (9, 4);
    let votes = Why::Votes { had, seen };
    for (record, field, value, words) in [
        (
            PeerRecord::Lost { peer: 2, named },
            "/lost/named_uid",
            serde_json::Value::from("00000000000000ab"),
            &["Node 2 names uid 00000000000000ab", "RING REMOVE 1"][..],
        ),
        (
            PeerRecord::Lost { peer: 1, named },
            "/lost/peer",
            1.into(),
            &["The own table names uid 00000000000000ab"],
        ),
        (
            PeerRecord::RolledBack {
                peer: 2,
                why: votes,
            },
            "/rolled_back/seen",
            9.into(),
            &["move wal_dir aside, do not delete it", "RING REMOVE 1"],
        ),
        (
            PeerRecord::RolledBack {
                peer: 2,
                why: Why::SaidLess,
            },
            "/rolled_back/seen",
            serde_json::Value::Null,
            &["never start this id again"],
        ),
    ] {
        let status = status();
        status.joining(Some(&NotBorn::Wait(Wait::OnlyVoter)));
        status.ended.set(record).unwrap();
        let all: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
        assert_eq!(all.pointer(field), Some(&value), "{field}");
        let detail = all["detail"].as_str().unwrap();
        for word in words {
            assert!(detail.contains(word), "{word}: {detail}");
        }
    }
}

/// the text of an error can repeat a reply, so only its class is shown
#[test]
fn an_error_of_the_backend_gives_its_class() {
    let status = status();
    let refused = std::io::ErrorKind::ConnectionRefused;
    for (error, class) in [
        (BackendError::Io(refused.into()), "connect"),
        (BackendError::Closed, "connect"),
        (
            BackendError::Io(std::io::ErrorKind::TimedOut.into()),
            "timeout",
        ),
        (BackendError::Config("private".into()), "config"),
        (BackendError::Loading, "loading"),
        (BackendError::Backend("private".into()), "other"),
    ] {
        status.backend_failed(&error);
        let json = status.json();
        assert!(
            json.contains(&format!("\"error_class\":\"{class}\"")),
            "{json}"
        );
        assert!(!json.contains("private"), "{json}");
    }
}

#[test]
fn a_long_acl_log_is_told_once() {
    let status = status();
    let told = [99_999, 100_000, 100_001, 100_001, 5, 100_000].map(|n| status.acl_log_is(n));
    assert_eq!(told, [false, true, false, false, false, true]);
    // the first open finds it long already
    assert!(super::tests::status().acl_log_is(100_001));
}
