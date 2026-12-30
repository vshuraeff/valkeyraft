use valkeyraft_proto::ChangeId;

use super::*;

fn change(expects: u32, op: Op) -> ConfigChange {
    let id = ChangeId {
        origin: 1,
        incarnation: 2,
        seq: 3,
    };
    ConfigChange { id, expects, op }
}

fn add(id: NodeId, kind: Kind) -> Op {
    let addr = format!("192.0.2.{id}:7100");
    Op::Add { id, addr, kind }
}

fn promote(id: NodeId) -> Op {
    Op::Promote { id, uid: 9 }
}

fn remove(id: NodeId) -> Op {
    Op::Remove { id }
}

fn set_addr(id: NodeId, addr: String) -> Op {
    Op::SetAddr { id, addr }
}

fn data(id: NodeId, voting: bool) -> Member {
    Member {
        id,
        kind: Kind::Data,
        voting,
        uid: None,
        addr: String::new(),
    }
}

/// the state after the changes, the first one decided at slot 100 and each next one at the start
/// of the state before it
fn after(mut state: ConfigState, ops: impl IntoIterator<Item = Op>) -> ConfigState {
    for op in ops {
        let slot = state.start.max(100);
        state = state.change(slot, &change(state.epoch, op)).unwrap();
    }
    state
}

fn void(state: &ConfigState, op: Op) -> Void {
    let slot = state.start;
    state
        .change(slot, &change(state.epoch, op))
        .expect_err("void")
}

#[test]
fn the_genesis_owns_the_slots_as_the_core_does() {
    for n in [3u8, 5, 7] {
        let genesis = ConfigState::genesis(n);
        for slot in 0..10_000 {
            assert_eq!(genesis.owner(slot), Some((slot % u64::from(n)) as NodeId));
        }
        assert_eq!(genesis.majority(), usize::from(n) / 2 + 1);
        assert_eq!(genesis.period(), u64::from(n));
        assert_eq!(genesis.next_id, NodeId::from(n));
    }
}

#[test]
fn a_light_change_starts_at_the_next_slot_and_keeps_the_ring() {
    let genesis = ConfigState::genesis(3);
    let added = genesis.change(40, &change(0, add(7, Kind::Data))).unwrap();
    let mut expected = genesis.clone();
    expected.epoch = 1;
    expected.start = 41;
    expected.next_id = 8;
    let addr = "192.0.2.7:7100".to_owned();
    expected.members.push(Member {
        addr,
        ..data(7, false)
    });
    assert_eq!(added, expected);

    let moved = added
        .change(41, &change(1, set_addr(2, "h:1".into())))
        .unwrap();
    expected.epoch = 2;
    expected.start = 42;
    expected.members[2].addr = "h:1".into();
    assert_eq!(moved, expected);

    // a learner has no slot and no vote, so its removal is light too. its id stays used
    let removed = moved.change(90, &change(2, remove(7))).unwrap();
    expected.epoch = 3;
    expected.start = 91;
    expected.members.pop();
    assert_eq!(removed, expected);
    assert_eq!((removed.ring, removed.ring_start), (0, 0));
}

#[test]
fn a_ring_change_starts_after_the_lead_with_a_new_ring() {
    let added = after(ConfigState::genesis(3), [add(3, Kind::Data)]);
    let promoted = added.change(200, &change(1, promote(3))).unwrap();
    let mut expected = added.clone();
    expected.epoch = 2;
    expected.start = 200 + LEAD;
    expected.ring = 2;
    expected.ring_start = 200 + LEAD;
    expected.members[3].voting = true;
    expected.members[3].uid = Some(9);
    assert_eq!(promoted, expected);
    assert_eq!((promoted.majority(), promoted.period()), (3, 4));

    let slot = promoted.start;
    let removed = promoted.change(slot, &change(2, remove(1))).unwrap();
    expected.epoch = 3;
    expected.start = slot + LEAD;
    expected.ring = 3;
    expected.ring_start = slot + LEAD;
    expected.members.remove(1);
    assert_eq!(removed, expected);
    // the origin of the map is the start of the ring, and the ids need no order without gaps
    let owners = [0, 2, 3, 0].map(Some);
    let first = removed.ring_start;
    assert_eq!([0, 1, 2, 3].map(|s| removed.owner(first + s)), owners);
    assert_eq!(removed.owner(first - 1), None);
}

#[test]
fn an_arbiter_votes_and_owns_no_slot() {
    let ops = [add(3, Kind::Arbiter), promote(3)];
    let state = after(ConfigState::genesis(3), ops);
    assert_eq!((state.voters().count(), state.period()), (4, 3));
    assert_eq!(state.majority(), 3);
    assert_eq!(void(&state, add(4, Kind::Arbiter)), Void::Invalid);
    let next = after(state, [remove(3), add(4, Kind::Arbiter)]);
    assert_eq!(next.next_id, 5);
}

#[test]
fn a_change_for_another_epoch_or_before_the_start_is_superseded() {
    let added = after(ConfigState::genesis(3), [add(3, Kind::Data)]);
    let verdict = |expects, slot| added.change(slot, &change(expects, remove(3)));
    assert_eq!(verdict(0, 500), Err(Void::Superseded));
    assert_eq!(verdict(2, 500), Err(Void::Superseded));
    assert_eq!(verdict(1, added.start - 1), Err(Void::Superseded));
    assert!(verdict(1, added.start).is_ok());

    // while a ring change is pending every change is void, also one that is invalid as well
    let pending = after(added, [promote(3)]);
    for op in [
        add(9, Kind::Data),
        remove(9),
        set_addr(0, String::new()),
        promote(3),
    ] {
        let verdict = pending.change(pending.start - 1, &change(2, op));
        assert_eq!(verdict, Err(Void::Superseded));
    }
}

#[test]
fn a_change_that_does_not_fit_is_invalid() {
    let long = "x".repeat(MAX_ADDR_LEN + 1);
    let genesis = ConfigState::genesis(3);
    let learner = after(genesis.clone(), [add(5, Kind::Data)]);
    for op in [
        // used ids, also one that was never a member
        add(5, Kind::Data),
        add(4, Kind::Data),
        add(NO_NODE, Kind::Data),
        Op::Add {
            id: 6,
            addr: long.clone(),
            kind: Kind::Data,
        },
        // no member, and a voter
        promote(4),
        promote(0),
        remove(4),
        set_addr(4, String::new()),
        set_addr(0, long.clone()),
    ] {
        assert_eq!(void(&learner, op.clone()), Void::Invalid, "{op:?}");
    }
    let longest = set_addr(0, long[1..].to_owned());
    assert!(learner.change(200, &change(1, longest)).is_ok());

    let arbiter = after(genesis, [add(3, Kind::Arbiter)]);
    assert_eq!(void(&arbiter, add(4, Kind::Arbiter)), Void::Invalid);
}

#[test]
fn the_last_data_voter_stays() {
    let mut state = after(ConfigState::genesis(3), [remove(0), remove(1)]);
    assert_eq!(void(&state, remove(2)), Void::Invalid);
    // neither a learner nor an arbiter takes its place
    state = after(
        state,
        [add(3, Kind::Data), add(4, Kind::Arbiter), promote(4)],
    );
    assert_eq!(void(&state, remove(2)), Void::Invalid);
    after(state, [promote(3), remove(2)]);
}

#[test]
fn members_and_voters_have_a_limit() {
    let mut state = ConfigState::genesis(3);
    state = after(state, (3..63).map(|id| add(id, Kind::Data)));
    state = after(state, (3..62).map(promote));
    assert_eq!((state.members.len(), state.voters().count()), (63, 62));
    state = after(state, [promote(62), add(63, Kind::Data)]);
    assert_eq!((state.members.len(), state.voters().count()), (64, 63));
    assert_eq!(void(&state, promote(63)), Void::Invalid);
    assert_eq!(void(&state, add(64, Kind::Data)), Void::Invalid);
    after(state, [remove(63), add(64, Kind::Data)]);
}

#[test]
fn a_sum_that_does_not_fit_is_invalid() {
    let mut state = ConfigState::genesis(3);
    let last = change(0, remove(0));
    assert_eq!(state.change(Slot::MAX, &last), Err(Void::Invalid));
    let light = change(0, set_addr(0, String::new()));
    assert_eq!(state.change(Slot::MAX, &light), Err(Void::Invalid));
    assert!(state.change(Slot::MAX - 1, &light).is_ok());
    state.epoch = u32::MAX;
    assert_eq!(void(&state, set_addr(0, String::new())), Void::Invalid);
}

#[test]
fn the_digest_names_the_state_without_its_addresses() {
    // the published values of FNV-1a
    assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(fnv1a(b"foobar"), 0x8594_4171_f739_67e8);

    let state = after(ConfigState::genesis(3), [add(3, Kind::Arbiter), promote(3)]);
    let mut moved = state.clone();
    moved.members[0].addr = "elsewhere:1".into();
    assert_eq!(moved.digest(), state.digest());

    let edits: [fn(&mut ConfigState); 12] = [
        |s| s.epoch += 1,
        |s| s.start += 1,
        |s| s.ring += 1,
        |s| s.ring_start += 1,
        |s| s.lead += 1,
        |s| s.next_id += 1,
        |s| s.members[0].id += 9,
        |s| s.members[3].kind = Kind::Data,
        |s| s.members[3].voting = false,
        |s| s.members[3].uid = Some(10),
        |s| s.members[0].uid = Some(0),
        |s| s.members.truncate(3),
    ];
    let mut seen = std::collections::BTreeSet::from([state.digest()]);
    for edit in edits {
        let mut other = state.clone();
        edit(&mut other);
        assert!(seen.insert(other.digest()), "{other:?}");
    }
    // part of the hello and of a heartbeat: another value here is another protocol
    assert_eq!(ConfigState::genesis(3).digest(), 0xc510_1ea8_9a3c_b666);
}

/// the cursor of the origin is 1000 in windows of 100 slots
#[test]
fn a_change_of_the_ring_needs_a_majority_after_it() {
    let refused = |alive, voters, needed| {
        Err(NoMajority {
            alive,
            voters,
            needed,
        })
    };
    let here = Some(1_000);
    let rows = [
        // the others are 0 and 2
        (3, remove(1), here, Ok(())),
        (3, remove(1), None, refused(1, 2, 2)),
        // far behind
        (3, remove(1), Some(951), Ok(())),
        (3, remove(1), Some(950), refused(1, 2, 2)),
        // the learner that the change names counts
        (1, promote(5), None, Ok(())),
        (3, promote(5), None, Ok(())),
    ];
    for (nodes, op, two, verdict) in rows {
        let mut state = ConfigState::genesis(nodes);
        state.lead = 100;
        let state = after(state, [add(5, Kind::Data)]);
        let promoted = matches!(op, Op::Promote { .. }).then_some(5);
        let next = after(state, [op.clone()]);
        let word = |id| match id {
            0 | 1 => here,
            2 => two,
            _ => None,
        };
        assert_eq!(
            alive_after(&next, promoted, 1_000, word),
            verdict,
            "{nodes} {op:?} {two:?}"
        );
    }
    let next = after(ConfigState::genesis(3), [add(5, Kind::Data), promote(5)]);
    let alone = alive_after(&next, Some(5), 0, |id| (id == 0).then_some(0));
    assert_eq!(alone, refused(2, 4, 3));
}

fn birth() -> Birth {
    Birth {
        first: First::of(&ConfigState::genesis(3), None),
        uids: vec![(0, 70), (1, 71), (2, 72)],
    }
}

#[test]
fn a_voter_is_named_by_the_birth_list_or_by_its_promotion() {
    let first = ConfigState::genesis(3);
    let learner = after(first.clone(), [add(3, Kind::Data)]);
    let voter = after(learner.clone(), [promote(3)]);
    let gone = after(voter.clone(), [remove(3)]);
    let birth = birth();
    let named = |states: &[&ConfigState], birth: Option<&Birth>, id| {
        named_uid(states.iter().copied(), birth, id)
    };
    // a node that has no list yet knows no wal of the first state
    assert_eq!(named(&[&first], None, 1), None);
    assert_eq!(named(&[&first], Some(&birth), 1), Some(71));
    assert_eq!(named(&[&first, &learner], Some(&birth), 3), None);
    assert_eq!(named(&[&first, &learner, &voter], Some(&birth), 3), Some(9));
    // its votes below its removal still count
    assert_eq!(named(&[&voter, &gone], None, 3), Some(9));
    assert_eq!(named(&[&gone], Some(&birth), 3), None);
}

/// two clusters, or two first starts of one, never have the same history
#[test]
fn each_part_of_a_birth_makes_another_lineage() {
    let lineage = birth().lineage("c");
    let hex: String = lineage.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(hex, "ad0b1600fd36082ed2cb0df5116943cc");
    assert_ne!(birth().lineage("d"), lineage);
    let changes: [fn(&mut Birth); 6] = [
        |b| b.first.epoch += 1,
        |b| b.first.start += 1,
        |b| b.first.digest += 1,
        |b| b.first.origin = Some(Lineage::default()),
        |b| b.uids[2].1 += 1,
        |b| b.uids[2].0 += 1,
    ];
    for change in changes {
        let mut other = birth();
        change(&mut other);
        assert_ne!(other.lineage("c"), lineage, "{other:?}");
    }
}

#[test]
fn a_restored_state_begins_a_ring_of_the_listed_voters() {
    let members = [data(1, true), data(4, true), data(6, false), data(9, true)];
    let mut old = ConfigState {
        next_id: 12,
        members: members.into(),
        ..ConfigState::genesis(0)
    };
    old.members[0].uid = Some(77);
    old.members[1].addr = "h:4".into();
    old = after(old, [remove(9), add(12, Kind::Arbiter), promote(6)]);
    // in the slots before its start the promotion is pending, and it counts all the same
    let next = old.start - 1;
    let state = old.restored(next, &[6, 1, 4]).expect("voters");
    let voter = |id, addr: &str| Member {
        addr: addr.into(),
        ..data(id, true)
    };
    let right = ConfigState {
        epoch: 4,
        start: next,
        ring: 4,
        ring_start: next,
        lead: old.lead,
        next_id: 13,
        members: vec![voter(1, ""), voter(4, "h:4"), voter(6, "")],
    };
    assert_eq!(state, right);
    assert_eq!(
        [0, 1, 2, 3].map(|s| state.owner(next + s)),
        [1, 4, 6, 1].map(Some)
    );
    // the order of the list is nothing, and one voter is enough
    assert_eq!(old.restored(next, &[1, 4, 6]), Ok(right));
    let one = old.restored(next, &[4]).expect("a voter");
    assert_eq!((one.voters().count(), one.majority()), (1, 1));
    // two runs with one backup are two histories, and neither is the old one
    let first = |origin| First::of(&state, Some([origin; 16]));
    assert!(first(1) != first(2) && first(1) != First::of(&old, None));

    // a removed node, a learner, and one that never was
    for id in [9, 12, 13] {
        assert_eq!(old.restored(next, &[1, id]), Err(NoRestore::NotVoter(id)));
    }
    assert_eq!(old.restored(next, &[]), Err(NoRestore::NoOwner));
    old.members[0].kind = Kind::Arbiter;
    assert_eq!(old.restored(next, &[1]), Err(NoRestore::NoOwner));
    old.epoch = u32::MAX;
    assert_eq!(old.restored(next, &[4]), Err(NoRestore::Epochs));
}
#[test]
fn a_promoted_survivor_keeps_its_ring_and_gets_a_first_without_the_uid() {
    let mut state = ConfigState::genesis(1);
    let old = [1; 16];
    let r = Recovery {
        old,
        next: 8,
        uid: 42,
        origin: [3; 16],
    };
    let expected = state.digest();
    state.members[0].uid = Some(42);
    let birth = r.birth(Some(old), 0, 42, 8, &state).unwrap();
    assert_eq!((birth.first.start, birth.first.digest), (8, expected));
    assert_ne!(state.digest(), expected);
    assert_eq!(birth.uids, [(0, 42)]);
    assert!(
        r.birth(Some(old), 0, 42, 8, &ConfigState::genesis(2))
            .is_err()
    );
    state.members[0].uid = Some(17);
    assert!(r.birth(Some(old), 0, 42, 8, &state).is_err());
    state.members[0].uid = None;
    // the arbiter of the old ring is removed too, and it is no survivor
    let mut dual = ConfigState::genesis(2);
    dual.members[1].kind = Kind::Arbiter;
    for me in [0, 1] {
        assert!(r.birth(Some(old), me, 42, 8, &dual).is_err());
    }
    state.members[0].kind = Kind::Arbiter;
    assert!(r.birth(Some(old), 0, 42, 8, &state).is_err());
}
