//! a node that comes to the cluster learns, and counts nowhere

use super::*;
use crate::peers::{Dial, Links, Refusal, Side, Why, hears};

const NEW: NodeId = 901;

pub(super) fn add(id: NodeId) -> Op {
    Op::Add {
        id,
        addr: format!("h:{id}"),
        kind: Kind::Data,
    }
}

/// the hello of a voter
pub(super) const VOTES: Life = Life {
    joined: true,
    born: true,
    ..EMPTY
};

/// a heartbeat of a joined node with a table
pub(super) fn says(cursor: Slot, epoch: u32, digest: u64) -> Heartbeat {
    Heartbeat {
        epoch,
        digest,
        ..beat(cursor, Some(0))
    }
}

pub(super) fn at(at: Slot, current: ConfigState) -> ConfigBase {
    ConfigBase {
        at,
        current,
        pending: None,
    }
}

/// the state after the change at slot 0 has added NEW to IDS
pub(super) fn grown() -> ConfigState {
    let first = state(&IDS, &[]);
    first.change(0, &change(0, 0, add(NEW))).expect("it fits")
}

/// the answer of a member that has delivered the addition
pub(super) fn table() -> Base {
    Base {
        log: at(0, state(&IDS, &[])),
        now: at(1, grown()),
        birth: Some(birth(&state(&IDS, &[]))),
        lineage: Some(history()),
    }
}

pub(super) fn base(core: &mut Core, now: u64, from: NodeId, base: Base) -> Vec<Output> {
    core.on_message(now, from, Msg::Base(Box::new(base)));
    core.drain()
}

/// where the questions for a table went
pub(super) fn base_asked(out: &[Output]) -> Vec<NodeId> {
    let asked = out.iter().filter_map(|out| match out {
        Output::Send {
            to,
            msg: Msg::BaseReq,
            ..
        } => Some(*to),
        _ => None,
    });
    asked.collect()
}

/// a new node with an open question to node 70. node 200 could answer too
pub(super) fn asking(lineage: Option<Lineage>) -> Core {
    let mut cfg = CoreConfig::candidate(NEW, 5);
    cfg.lineage = lineage;
    let mut core = Core::new(cfg);
    core.tick(0);
    assert_eq!(core.table_wait(), Some(NoTable::NotAdded));
    for id in [70, 200] {
        core.on_link_up(0, id);
        hear(&mut core, 0, id, beat(1, Some(0)));
    }
    assert_eq!(base_asked(&core.drain()), []);
    core.tick(50);
    assert_eq!(base_asked(&core.drain()), [70]);
    assert_eq!(core.table_wait(), Some(NoTable::Asked(70)));
    core
}

/// nothing at the decision, the learner from the delivery on, and the same after a restart
#[test]
fn an_addition_holds_from_its_delivery() {
    let mut core = small(200, &[]);
    let named = |core: &mut Core| {
        let beat = core.heartbeat();
        let Msg::Heartbeat(beat) = beat else {
            unreachable!()
        };
        let peer = core.peers.contains_key(&NEW);
        (peer, beat.epoch, beat.digest, beat.config_seen)
    };
    let genesis = core.table().0.digest();
    assert_eq!(named(&mut core), (false, 0, genesis, None));
    let mut log = Vec::new();
    core.on_message(
        0,
        900,
        explicit(vec![(1, Value::Config(change(1, 0, add(NEW))))]),
    );
    log.extend(written(&core.drain()));
    assert_eq!(named(&mut core), (false, 0, genesis, Some(1)));
    core.on_message(0, 900, explicit(vec![(0, Value::Noop)]));
    let out = core.drain();
    log.extend(written(&out));
    let known = |core: &mut Core| {
        let state = core.table().0.clone();
        assert_eq!((state.start, state.ring, state.ring_start), (2, 0, 0));
        assert_eq!(named(core), (true, 1, state.digest(), Some(1)));
        assert_eq!([1, 2].map(|s| core.table.at(s).has(NEW)), [false, true]);
        assert_eq!(core.table.at(2).voters, IDS);
    };
    known(&mut core);
    assert!(log.contains(&WalRecord::Epoch(core.table().0.clone())));
    known(&mut small(200, &log));

    // an id is used once
    let judged = |op| core.table().0.change(2, &change(2, 1, op));
    assert_eq!(judged(add(NEW)), Err(Void::Invalid));
    let without = judged(remove(NEW)).expect("it fits");
    let again = without.change(3, &change(3, 2, add(NEW)));
    assert_eq!(again, Err(Void::Invalid));
}

#[test]
fn a_new_node_takes_the_history_first_and_then_one_table() {
    for known in [None, Some(history())] {
        let mut core = asking(known);
        // nobody asked node 200
        assert_eq!(base(&mut core, 50, 200, table()), []);
        let out = base(&mut core, 50, 70, table());
        let place = |what: &Output| out.iter().position(|out| out == what);
        let record = WalRecord::Base {
            base: 0,
            t_eff: Some(0),
            config: Some(table().log),
        };
        let record_at = place(&Output::Persist(record.clone())).expect("the table");
        let lineage_at = place(&Output::Lineage(history()));
        // a crash between the two left the history alone
        assert_eq!(lineage_at.is_some(), known.is_none());
        assert!(lineage_at.is_none_or(|at| at < record_at));
        // the table of the log, and the addresses of the newest one
        assert_eq!((core.table().0.epoch, core.table_wait()), (0, None));
        assert!(core.peers.keys().eq(&[70, 200, 900, NEW]));
        assert_eq!(core.role(), Role::Candidate);
        // a second answer changes nothing
        let mut second = table();
        second.now.current.members[0].addr = "elsewhere".into();
        assert_eq!(base(&mut core, 51, 70, second), []);

        let mut again = Core::recover(core.cfg.clone(), None, [record]);
        assert_eq!((again.table(), again.table_wait()), (core.table(), None));
        again.tick(0);
        assert_eq!(base_asked(&again.drain()), []);
        // it learns the addition with the log
        again.on_link_up(1, 70);
        again.on_message(
            1,
            70,
            explicit(vec![(0, Value::Config(change(0, 0, add(NEW))))]),
        );
        assert_eq!((again.role(), again.table().0), (Role::Learner, &grown()));
    }
}

#[test]
fn a_table_that_does_not_fit_changes_nothing() {
    type Spoil = fn(&mut Base);
    let cases: [(Spoil, &str); 7] = [
        (|b| b.now = b.log.clone(), "node as Candidate"),
        (|b| drop(b.now.current.members.pop()), "node as Removed"),
        (|b| b.lineage = None, "another history or names none"),
        (|b| b.birth = None, "another history or names none"),
        (
            |b| b.lineage = Some([8; 16]),
            "another history or names none",
        ),
        (|b| b.log.current.lead += 1, "different windows"),
        (
            |b| b.log.current = state(&[70, 200, NEW], &[]),
            "has used its id",
        ),
    ];
    for (spoil, why) in cases {
        let mut core = asking(Some(history()));
        let mut bad = table();
        spoil(&mut bad);
        assert_eq!(base(&mut core, 50, 70, bad), []);
        let wait = core.table_wait().expect("no table").to_string();
        assert!(wait.contains(why) && wait.contains("node 70"), "{wait}");
        // the good one comes too late, and the next node is asked
        assert_eq!(base(&mut core, 50, 70, table()), []);
        core.tick(200);
        assert_eq!(base_asked(&core.drain()), [200]);
        assert!(!base(&mut core, 200, 200, table()).is_empty());
        assert_eq!(core.table_wait(), None);
    }
}

/// all members of the genesis but this one are gone. it hears one that came after them, and from it
/// whom to link to. its own table stays, and so do its votes
#[test]
fn a_member_that_is_behind_reaches_those_that_came_later() {
    let mut core = small(200, &[]);
    // while a word of a joined voter can count for the lease, there is no place for a node that no table
    // here names
    hear(&mut core, 0, 900, beat(0, Some(0)));
    assert_eq!(core.on_hello(0, 902, VOTES), Err(Refusal::UnknownId));
    assert!(!core.peers.contains_key(&902));
    core.tick(5_000);
    core.on_hello(5_000, 902, VOTES).expect("no refusal");
    core.tick(5_000);
    core.on_link_down(902);
    assert!(!core.peers.contains_key(&902) && core.view().len() == 1);
    core.on_hello(5_000, 902, VOTES).expect("no refusal");
    let mut asked = Vec::new();
    for now in (5_000..5_300).step_by(50) {
        hear(&mut core, now, 902, says(9, 4, 1));
        core.tick(now);
        asked.extend(base_asked(&core.drain()));
    }
    assert_eq!(asked[0], 902);
    let mut now = state(&[902, 903], &[903]);
    now.epoch = 4;
    let newest = Base {
        now: at(9, now),
        ..table()
    };
    base(&mut core, 5_300, 902, newest);
    assert!(core.peers.keys().eq(&[70, 200, 900, 902, 903]));
    assert!(!core.has_quorum(5_300));
    assert_eq!(
        (core.table().0.epoch, core.table.newest().voters.as_slice()),
        (0, &IDS[..])
    );
    assert!(core.data_view().eq([200]));

    // a newer report takes the place of the first one, also when the node that brings it is not in it
    let asked = |core: &mut Core, from, now: u64| {
        core.on_hello(now, from, VOTES).expect("no refusal");
        let mut asked = Vec::new();
        for now in (now..now + 200).step_by(50) {
            hear(core, now, from, says(9, 5, 1));
            core.tick(now);
            asked.extend(base_asked(&core.drain()));
        }
        asked
    };
    assert_eq!(asked(&mut core, 903, 5_400)[0], 903);
    let mut now = state(&[902, 904], &[904]);
    now.epoch = 5;
    let newest = Base {
        now: at(9, now),
        ..table()
    };
    base(&mut core, 5_600, 903, newest);
    assert!(core.peers.keys().eq(&[70, 200, 900, 902, 904]));
}

/// a guest that a report names too comes back over a new link. from then on no link of it is over, also when it
/// loses its place and gets it back while that one is up
#[test]
fn a_new_link_ends_what_was_said_of_the_last_one() {
    let mut core = small(200, &[]);
    let asked = |core: &mut Core, from, now: u64, epoch, ids: &[NodeId]| {
        core.on_hello(now, from, VOTES).expect("no refusal");
        for now in (now..now + 300).step_by(50) {
            hear(core, now, from, says(9, epoch, 1));
            core.tick(now);
        }
        let mut newest = state(ids, &[]);
        newest.epoch = epoch;
        let now_at = at(9, newest);
        base(
            core,
            now + 300,
            from,
            Base {
                now: now_at,
                ..table()
            },
        );
    };
    core.tick(5_000);
    core.on_hello(5_000, NEW, VOTES).expect("no refusal");
    asked(&mut core, 902, 5_000, 4, &[NEW, 902, 903]);
    core.on_link_down(NEW);
    core.on_hello(5_300, NEW, VOTES).expect("no refusal");
    asked(&mut core, 903, 5_400, 5, &[902, 903]);
    assert!(!core.peers.contains_key(&NEW));
    core.on_message(5_701, 70, decided(0, add(NEW)));
    hear(&mut core, 5_702, NEW, says(1, 0, 0));
    assert!(core.peers[&NEW].heartbeat_seen);
}

pub(super) fn participants(out: &[Output]) -> Vec<NodeId> {
    let named = out.iter().rev().find_map(|out| match out {
        Output::ConfigChanged { participants, .. } => Some(participants),
        _ => None,
    });
    let named = named.expect("the table changes").iter();
    named.map(|(id, _)| *id).collect()
}

/// a learner has its link before the table here names it. from its addition on it is a member with the
/// same link, and from its removal on it is nobody, although the link is still up
#[test]
fn the_table_decides_about_a_guest_once_it_knows_the_id() {
    let mut core = small(200, &[]);
    core.tick(5_000);
    let unjoined = EMPTY;
    core.on_hello(5_000, NEW, unjoined).expect("no refusal");
    hear(&mut core, 5_000, NEW, beat(1, None));
    core.on_message(5_001, 70, decided(0, add(NEW)));
    assert_eq!(participants(&core.drain()), [70, 900, NEW]);
    let link = &core.peers[&NEW];
    assert!(core.link(NEW).life == Some(unjoined) && link.heartbeat_seen && link.cursor == 1);

    let gone = Value::Config(change(2, 1, remove(NEW)));
    core.on_message(5_002, 70, explicit(vec![(1, Value::Noop), (2, gone)]));
    assert_eq!(participants(&core.drain()), [70, 900]);
    let refused = core.on_hello(5_003, NEW, unjoined);
    assert_eq!(refused, Err(Refusal::UnknownId));
    core.on_link_down(NEW);
    assert!(core.peers.keys().eq(&IDS) && core.view().len() == 2);
}

/// a guest goes with its link, and no output tells of that. so the list of the links never names it
#[test]
fn a_guest_is_no_participant() {
    let mut core = small(200, &[]);
    core.tick(5_000);
    core.on_hello(5_000, 902, VOTES).expect("no refusal");
    let moved = Op::SetAddr {
        id: 70,
        addr: "h:70".into(),
    };
    core.on_message(5_001, 70, decided(0, moved));
    assert_eq!(participants(&core.drain()), [70, 900]);
    assert_eq!(core.participants()[0], (70, "h:70".into()));
    assert!(core.peers.contains_key(&902));
}

/// only a member can order the removal of this node
#[test]
fn a_guest_and_a_removed_node_let_nobody_leave() {
    let asks = |core: &mut Core, from| {
        let id = change(1, 0, remove(200)).id;
        core.on_message(5_002, from, Msg::Leave { id, expects: 0 });
        let out = core.drain();
        let refused = answers(&out, from).into_iter().find_map(|msg| match msg {
            Msg::LeaveRefused { reason, .. } => Some(reason),
            _ => None,
        });
        (refused, out.contains(&Output::Leaving))
    };
    let mut core = small(200, &[]);
    core.tick(5_000);
    core.on_hello(5_000, NEW, VOTES).expect("no refusal");
    for id in [70, 900] {
        hear(&mut core, 5_001, id, beat(0, Some(0)));
    }
    core.drain();
    let stays = (Some(LeaveRefusal::NotMember), false);
    assert_eq!(asks(&mut core, NEW), stays);
    assert_eq!(asks(&mut core, 900), (None, true));
    assert_eq!(asks(&mut sealing(200), 70), stays);
}

/// the table passes the id of a guest that nobody added
#[test]
fn a_guest_whose_id_is_passed_leaves_nothing_behind() {
    let mut core = small(200, &[]);
    core.tick(5_000);
    core.on_hello(5_000, 902, VOTES).expect("no refusal");
    let asked = |core: &mut Core, from, now: u64| {
        let mut asked = Vec::new();
        for now in (now..now + 200).step_by(50) {
            hear(core, now, from, says(9, 4, 1));
            core.tick(now);
            asked.extend(base_asked(&core.drain()));
        }
        asked
    };
    assert_eq!(asked(&mut core, 902, 5_000)[0], 902);
    let mut now = state(&[903, 904], &[]);
    now.epoch = 4;
    let newest = Base {
        now: at(9, now),
        ..table()
    };
    base(&mut core, 5_200, 902, newest);

    core.on_message(5_201, 70, decided(0, add(903)));
    assert_eq!(participants(&core.drain()), [70, 900, 903, 904]);
    core.on_hello(5_300, 903, VOTES).expect("no refusal");
    assert!(core.peers.contains_key(&903));
}

/// what a node said before it has a vote waits for its vote, for its own address and no longer than its id can come
#[test]
fn an_early_word_waits_as_long_as_its_id_and_its_address() {
    let mut core = small(200, &[]);
    let waits = |core: &Core| core.joins.early.keys().copied().collect::<Vec<_>>();
    let says = |core: &mut Core, id| {
        core.on_refused(1, id, Refusal::RolledBack(Why::SaidLess));
        waits(core)
    };
    let delivers = |core: &mut Core, at: u32, op| {
        let change = Value::Config(change(at.into(), at, op));
        core.on_message(1, 70, explicit(vec![(at.into(), change)]));
        assert_eq!(core.table().0.epoch, at + 1);
        waits(core)
    };
    says(&mut core, NEW);
    assert_eq!(says(&mut core, 950), [NEW, 950]);
    assert_eq!(delivers(&mut core, 0, add(NEW)), [NEW, 950]);
    let addr = "right:1".into();
    let moved = Op::SetAddr { id: NEW, addr };
    assert_eq!(delivers(&mut core, 1, moved), [950]);
    assert_eq!(says(&mut core, NEW), [NEW, 950]);
    assert_eq!(delivers(&mut core, 2, remove(NEW)), [950]);
    assert!(delivers(&mut core, 3, add(951)).is_empty());
    assert!(core.stopped().is_none());
}

#[test]
fn a_peer_with_another_table_of_the_same_epoch_counts_for_nothing() {
    let mut core = small(200, &[]);
    let told = |core: &mut Core| {
        let out = core.drain();
        out.iter()
            .any(|out| matches!(out, Output::OtherTable { peer: 900, .. }))
    };
    let own = core.table().0.digest();
    for fine in [says(0, 0, own), says(0, 3, own + 1), says(0, 0, 0)] {
        hear(&mut core, 0, 900, fine);
        assert!(!told(&mut core) && core.has_quorum(0));
    }
    hear(&mut core, 1, 900, says(0, 0, own + 1));
    assert!(told(&mut core) && !core.has_quorum(1));
    // what its link still brings keeps it in no view
    core.heard(900, 600);
    core.tick(601);
    assert!(!core.view().contains(&900));
    let refused = Err(Refusal::OtherTable { epoch: 0 });
    assert_eq!(core.on_hello(2, 900, VOTES), refused);
    hear(&mut core, 2, 900, says(0, 0, own));
    core.on_message(2, 900, propose(2, 0));
    assert!(!core.has_quorum(2) && core.max_seen().is_none());
    // it may have been right about the state that comes next
    core.on_message(3, 70, decided(0, add(NEW)));
    assert_eq!(core.on_hello(3, 900, VOTES), Ok(()));
    let next = core.table().0.digest();
    hear(&mut core, 3, 900, says(0, 1, next));
    assert!(!told(&mut core) && core.has_quorum(3));
}

/// whatever a learner says about itself: no lease, no majority, no duty, and nobody waits for it
#[test]
fn a_learner_counts_nowhere() {
    let table = state(&[1, 70, 200, 900], &[1]);
    let mut core = Core::rebuild(
        config(70, table),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    core.tick(0);
    let claims = || Heartbeat {
        votes: 9,
        witness: true,
        hears: vec![(70, hears::NEUTRAL), (200, hears::NEUTRAL)],
        ..beat(0, Some(0))
    };
    hear(&mut core, 0, 1, claims());
    assert_eq!((core.quorum_votes(0), core.has_quorum(0)), (1, false));
    core.tick(600);
    hear(&mut core, 600, 1, claims());
    core.tick(601);
    assert!(core.view().contains(&1) && !core.active_majority(0));
    assert!(core.data_view().eq([70]));
    // a voter that has joined and is not born holds up no `full` write
    let unborn = Heartbeat {
        born: false,
        ..beat(0, Some(0))
    };
    hear(&mut core, 601, 200, unborn);
    assert!(core.view().contains(&200) && core.data_view().eq([70]));
    hear(&mut core, 601, 200, beat(0, Some(0)));
    let far = Heartbeat {
        base: 1_000,
        ..claims()
    };
    hear(&mut core, 601, 1, far);
    core.tick(602);
    assert!(core.has_quorum(602) && core.has_duty());
    assert!(core.data_view().eq([70, 200]));
    core.drain();

    let vote = |slot| Msg::Accepted {
        slot,
        ballot: Ballot::implicit(70),
        skip: Skip::default(),
    };
    core.propose(602, numbered(70, 1));
    let slot = placed(&core.drain())[0].1;
    let chosen = |core: &mut Core| {
        let out = core.drain();
        out.iter().any(|out| matches!(out, Output::Chosen { .. }))
    };
    core.on_message(602, 1, vote(slot));
    assert!(!chosen(&mut core));
    core.on_message(602, 200, vote(slot));
    assert!(chosen(&mut core));
}

/// r6: `Leaving` leaves no word that can count, so a guest comes at once. one that says it is gone
/// with its link, and a node without a table asks the next peer
#[test]
fn a_node_that_leaves_makes_room_for_a_guest() {
    let mut core = small(200, &[]);
    hear(&mut core, 0, 900, beat(0, Some(0)));
    for left in [false, true] {
        if left {
            core.on_message(100, 900, Msg::Leaving);
        }
        assert_eq!(core.on_hello(100, 902, VOTES).is_ok(), left);
        assert_eq!(core.peers.contains_key(&902), left);
        assert_eq!(core.has_quorum(100), !left);
    }
    hear(&mut core, 100, 902, says(0, 0, 0));
    assert!(core.view().contains(&902));
    for _ in 0..2 {
        core.on_message(100, 902, Msg::Leaving);
        assert!(!core.peers.contains_key(&902) && !core.view().contains(&902));
    }

    let mut core = asking(None);
    core.on_message(60, 70, Msg::Leaving);
    core.tick(100);
    assert_eq!(base_asked(&core.drain()), [200]);
}

/// r6: the first table names a node that said `Leaving` before. it comes with the log or with a base file, and only
/// the next link brings that node back
#[test]
fn the_first_table_brings_back_no_node_that_left() {
    for cut in [false, true] {
        let mut core = asking(None);
        core.on_message(60, 70, Msg::Leaving);
        core.tick(100);
        let log = if cut { at(1, grown()) } else { table().log };
        base(&mut core, 110, 200, Base { log, ..table() });
        if cut {
            core.install(110, at(1, grown()), Some(0));
        }
        assert_eq!(core.table_wait(), None);
        let word = Heartbeat {
            uid: 70,
            ..says(1, 0, 0)
        };
        for _ in 0..2 {
            assert!(core.view().eq(&BTreeSet::from([200, 900, NEW])), "{cut}");
            hear(&mut core, 120, 70, word.clone());
        }
        let life = Life {
            uid: 70,
            lineage: Some(history()),
            ..VOTES
        };
        core.on_hello(130, 70, life).expect("no refusal");
        hear(&mut core, 130, 70, word);
        assert!(core.view().contains(&70));
    }
}

/// a change can take a peer away while this node still works for it
#[test]
fn a_peer_that_goes_in_the_middle_of_a_call_stops_no_node() {
    // the reservation of the last life is settled, and slot 4 waits for the next claim. that is the one for the
    // new link, and it delivers the removal
    let mut core = small(200, &[WalRecord::Reserved(2)]);
    let mut values: Vec<_> = (1..4).map(|s| (s, Value::Noop)).collect();
    values.push((0, Value::Config(change(0, 0, add(NEW)))));
    values.push((5, Value::Config(change(5, 1, remove(NEW)))));
    values.sort_by_key(|(s, _)| *s);
    core.on_message(0, 70, explicit(values));
    core.tick(50);
    assert!(core.cursor() == 4 && core.peers.contains_key(&NEW));
    core.on_link_up(50, NEW);
    assert!(core.cursor() == 6 && !core.peers.contains_key(&NEW));

    // a guest is refused, because its cluster began with another state
    let mut core = small(200, &[]);
    core.tick(5_000);
    let first = Some(birth(&state(&FIVE, &[])).first);
    let other = Life { first, ..VOTES };
    let refused = core.on_hello(5_000, 902, other);
    assert_eq!(refused, Err(Refusal::FirstState));
    assert!(!core.peers.contains_key(&902));
}

/// two processes have the new id. a member keeps the link to the first one, and hears the other one when that
/// link has ended. neither has a vote, and what a member says about the learner names the wal
#[test]
fn two_processes_with_the_new_id_never_share_a_link() {
    let life = |uid| Life { uid, ..EMPTY };
    let dial = |run| Dial {
        run,
        dial: 1,
        votes: 0,
    };
    let mut links = Links::new(70);
    let mut core = Core::rebuild(
        config(70, grown()),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    let says = |core: &mut Core, uid| {
        core.on_hello(0, NEW, life(uid)).expect("no refusal");
        let word = Heartbeat {
            uid,
            ..beat(1, None)
        };
        hear(core, 0, NEW, word);
        core.progress(NEW).map(|p| p.uid)
    };
    links.opened(NEW, life(5), dial(1));
    assert_eq!(says(&mut core, 5), Some(5));
    // the second one has its own wal, or a copy of the first
    for uid in [6, 5] {
        let verdict = links.judge(NEW, Side::Accepted, life(uid), dial(2), false);
        assert_eq!(verdict, Err(Refusal::DuplicateId { run: 1 }));
    }
    links.ended(NEW);
    core.on_link_down(NEW);
    assert_eq!(core.progress(NEW), None);
    let verdict = links.judge(NEW, Side::Accepted, life(6), dial(2), false);
    assert!(verdict.is_ok());
    assert_eq!(says(&mut core, 6), Some(6));
}

/// it is far behind and then down: no window, no kept proposal and no ring waits for it. it comes back, also
/// without its log, learns all of it, and is removed while it is down
#[test]
fn a_learner_holds_nobody_up() {
    let mut world = World::new(&IDS, 8);
    world.run(200);
    world.add(NEW);
    world.run(200);
    world.order(200, add(NEW)).expect("a lease");
    world.run(500);
    assert_eq!(world.core(NEW).role(), Role::Learner);
    let top = world.core(200).cursor();
    assert_eq!(world.core(NEW).cursor(), top);
    let progress = world.core(200).progress(NEW).expect("a heartbeat");
    assert_eq!((progress.uid, progress.cursor), (NEW.into(), top));

    for id in IDS {
        world.cut(id, NEW);
    }
    for _ in 0..10 {
        for id in IDS {
            world.propose(id);
        }
        world.run(100);
    }
    assert_eq!(world.chosen.len(), 30);
    world.order(200, remove(70)).expect("a lease");
    world.run(1_000);
    for id in [200, 900] {
        let core = world.core(id);
        assert!(core.cursor() > top + 3 * 8 && core.pending.is_empty());
        assert!(core.peers[&NEW].owed.is_empty());
        assert_eq!(core.retiring(), [(70, true)]);
        assert!(core.data_view().eq([200, 900]));
    }

    // another wal, so another uid
    world.crash(NEW, 0);
    let node = world.nodes.get_mut(&NEW).expect("a node");
    (node.wal, node.notes) = (Vec::new(), Vec::new());
    node.cfg = CoreConfig::candidate(NEW, 77);
    world.heal();
    world.start(NEW);
    world.run(3_000);
    let top = world.core(200).cursor();
    assert_eq!(world.core(NEW).cursor(), top);
    assert_eq!(world.core(200).progress(NEW).expect("a heartbeat").uid, 77);

    world.crash(NEW, usize::MAX);
    world.order(200, remove(NEW)).expect("a lease");
    world.run(500);
    for id in [200, 900] {
        let core = world.core(id);
        assert_eq!(core.table().0.role(NEW), Role::Removed);
        assert!(!core.peers.contains_key(&NEW));
    }
    // what it misses it does not get: nobody here has a place for it
    world.start(NEW);
    world.run(500);
    assert!(!world.core(200).peers.contains_key(&NEW));
    assert_eq!(world.core(NEW).role(), Role::Learner);
}
