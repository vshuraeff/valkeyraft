//! the bytes of the shapes that later units give a meaning to, and what this build does with them

mod common;

use std::fmt::Debug;

use serde::Serialize;
use serde::de::DeserializeOwned;
use valkeyraft_core::config::{Base, Birth, ConfigBase, ConfigState, First, Member};
use valkeyraft_core::{
    Ballot, Checkpoint, Core, CoreConfig, Heartbeat, Hold, LeaveRefusal, Msg, Output, Skip,
    WalRecord,
};
use valkeyraft_proto::{CONTROL_LEVEL, ChangeId, ConfigChange, EntryId, Kind, Lineage, Op, Value};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// the value has these bytes and they decode to it. shorter and changed bytes give an error or a
/// value and no panic
fn kept<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T, bytes: &str) {
    let encoded = postcard::to_allocvec(value).unwrap();
    assert_eq!(hex(&encoded), bytes, "{value:?}");
    let (decoded, rest) = postcard::take_from_bytes::<T>(&encoded).unwrap();
    assert_eq!((&decoded, rest), (value, &[][..]));
    for cut in 0..encoded.len() {
        assert!(postcard::from_bytes::<T>(&encoded[..cut]).is_err());
    }
    let mut changed = encoded.clone();
    for at in 0..encoded.len() {
        for byte in 0..=u8::MAX {
            changed[at] = byte;
            let _ = postcard::take_from_bytes::<T>(&changed);
        }
        // a length that no memory holds
        changed.splice(at..=at, [&[0xff; 8][..], &[0x0f]].concat());
        let _ = postcard::take_from_bytes::<T>(&changed);
        changed.clone_from(&encoded);
    }
}

const CHANGE: ChangeId = ChangeId {
    origin: 300,
    incarnation: 2,
    seq: 3,
};

fn change(op: Op) -> ConfigChange {
    ConfigChange {
        id: CHANGE,
        expects: 4,
        op,
    }
}

fn set_addr() -> ConfigChange {
    let addr = "h:1".to_owned();
    change(Op::SetAddr { id: 6, addr })
}

fn control() -> Value {
    Value::Control {
        kind: CONTROL_LEVEL,
        body: postcard::to_allocvec(&2u16).unwrap().into(),
    }
}

fn state(epoch: u32) -> ConfigState {
    ConfigState {
        epoch,
        start: 2,
        ring: 3,
        ring_start: 4,
        lead: 5,
        next_id: 6,
        members: vec![
            Member {
                id: 7,
                kind: Kind::Data,
                voting: true,
                uid: None,
                addr: String::new(),
            },
            Member {
                id: 8,
                kind: Kind::Arbiter,
                voting: false,
                uid: Some(9),
                addr: "h:1".into(),
            },
        ],
    }
}

fn base(at: u64, pending: Option<ConfigState>) -> ConfigBase {
    ConfigBase {
        at,
        current: state(1),
        pending,
    }
}

const BALLOT: Ballot = Ballot { round: 1, node: 2 };

const LINEAGE: Lineage = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

fn birth() -> Birth {
    let first = First {
        epoch: 1,
        start: 2,
        digest: 3,
        origin: None,
    };
    Birth {
        first,
        uids: vec![(4, 5)],
    }
}

#[test]
fn values_keep_their_bytes() {
    for (op, bytes) in [
        (
            Op::Add {
                id: 6,
                addr: "h:1".into(),
                kind: Kind::Arbiter,
            },
            "02ac02020304000603683a3101",
        ),
        (Op::Promote { id: 6, uid: 7 }, "02ac02020304010607"),
        (Op::Remove { id: 6 }, "02ac020203040206"),
        (set_addr().op, "02ac02020304030603683a31"),
    ] {
        kept(&Value::Config(change(op)), bytes);
    }
    kept(&control(), "03010102");
}

#[test]
fn messages_keep_their_bytes() {
    kept(
        &Msg::Accepted {
            slot: 1,
            ballot: BALLOT,
            skip: Skip { from: 3, to: 4 },
        },
        "010101020304",
    );
    kept(
        &Msg::Propose {
            slot: 1,
            value: Value::Config(set_addr()),
            skip_from: 2,
            ring: 3,
        },
        "000102ac02020304030603683a310203",
    );
    kept(
        &Msg::Heartbeat(Heartbeat {
            skip: Skip { from: 1, to: 2 },
            cursor: 4,
            applied: Some(5),
            max_seen: Some(6),
            accepted: Some(9),
            witness: true,
            epoch: 10,
            digest: 11,
            config_seen: Some(12),
            durable: 13,
            fsync: true,
            uid: 14,
            joined: true,
            born: true,
            fence: Some(15),
            base: 16,
            have: Some(17),
            wall_ms: 18,
            votes: 19,
            ready: true,
            hears_all: true,
            hears: vec![(20, 1), (21, 0)],
            durables: vec![(22, 23, 24)],
            hold: Hold::Seen,
            gives_way: true,
        }),
        "02010204010501060109010a0b010c0d010e0101010f100111121301010214011500011617180201",
    );
    kept(
        &Msg::Prepare {
            ballot: BALLOT,
            owner: 3,
            from: 4,
            to: 5,
            ring: 6,
        },
        "04010203040506",
    );
    kept(
        &Msg::Promise {
            ballot: BALLOT,
            owner: 3,
            from: 4,
            to: 5,
            accepted: vec![(6, BALLOT, control())],
            decided: vec![(7, control())],
            noops: vec![(8, 9, None), (10, 11, Some(BALLOT))],
        },
        "0501020304050106010203010102010703010102020809000a0b010102",
    );
    kept(
        &Msg::Accept {
            ballot: BALLOT,
            owner: 3,
            from: 4,
            to: 5,
            values: vec![(6, control())],
            ring: 7,
        },
        "06010203040501060301010207",
    );
    kept(
        &Msg::Entries {
            entries: vec![(1, Value::Noop)],
            noops: vec![(2, 3)],
        },
        "0a010100010203",
    );
    kept(&Msg::BaseReq, "0b");
    kept(
        &Msg::Base(Box::new(Base {
            log: base(11, None),
            now: base(12, Some(state(13))),
            birth: Some(birth()),
            lineage: Some(LINEAGE),
        })),
        "0c0b010203040506020700010000080100010903683a31000c010203040506020700010000080100010903683a31010d0203040506020700010000080100010903683a31010102030001040501000102030405060708090a0b0c0d0e0f",
    );
    kept(
        &Msg::Leave {
            id: CHANGE,
            expects: 4,
        },
        "0dac02020304",
    );
    for (reason, bytes) in [
        (LeaveRefusal::NoQuorum, "0eac02020300"),
        (LeaveRefusal::NotJoined, "0eac02020301"),
        (LeaveRefusal::Leaving, "0eac02020302"),
        (LeaveRefusal::Pending, "0eac02020303"),
        (LeaveRefusal::Superseded, "0eac02020304"),
        (LeaveRefusal::NotMember, "0eac02020305"),
    ] {
        kept(&Msg::LeaveRefused { id: CHANGE, reason }, bytes);
    }
    kept(&Msg::Compacted { base: 1 }, "0f01");
    kept(&Msg::Join { birth: birth() }, "1001020300010405");
    kept(
        &Msg::JoinAck { birth: LINEAGE },
        "11000102030405060708090a0b0c0d0e0f",
    );
    kept(&Msg::Leaving, "12");
}

#[test]
fn records_keep_their_bytes() {
    kept(&WalRecord::Joined { fence: 1, round: 2 }, "050102");
    kept(&WalRecord::Born, "0b");
    kept(
        &WalRecord::Epoch(state(1)),
        "07010203040506020700010000080100010903683a31",
    );
    kept(
        &WalRecord::Base {
            base: 1,
            t_eff: Some(3),
            config: Some(base(2, None)),
        },
        "080101030102010203040506020700010000080100010903683a3100",
    );
    kept(&WalRecord::NoopRun { from: 1, to: 2 }, "090102");
    kept(
        &Checkpoint {
            base: 1,
            base_t_eff: Some(12),
            cursor: 2,
            max_round: 3,
            revoked_to: vec![4, 5],
            next_own: 6,
            noop_from: 7,
            reserved: 8,
            max_accepted: Some(9),
            max_seen: Some(10),
            born: true,
        },
        "01010c02030204050607080109010a01",
    );
}

#[test]
fn a_new_ballot_repeats_the_whole_join() {
    let joined = |round| WalRecord::Joined { fence: 0, round };
    let records = [joined(0), WalRecord::Born];
    let mut core = Core::recover(CoreConfig::new(0, 3), None, records);
    core.tick(0);
    // node 2 is silent, so its slots below 100 are revoked
    let beat = Heartbeat {
        max_seen: Some(100),
        joined: true,
        born: true,
        fence: Some(0),
        ..Heartbeat::default()
    };
    core.on_message(601, 1, Msg::Heartbeat(beat));
    let out = core.drain();
    assert!(out.contains(&Output::Persist(joined(1))), "{out:?}");
}

#[test]
fn a_heartbeat_has_the_neutral_values() {
    let mut core = Core::recover(
        CoreConfig::new(1, 3),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    core.tick(0);
    let beat = core.drain().into_iter().find_map(|out| match out {
        Output::Send {
            msg: Msg::Heartbeat(beat),
            ..
        } => Some(beat),
        _ => None,
    });
    let expected = Heartbeat {
        skip: Skip::new(0, 0),
        witness: true,
        joined: true,
        born: true,
        fence: Some(0),
        hears: vec![(0, 3), (2, 3)],
        digest: ConfigState::genesis(3).digest(),
        ..Heartbeat::default()
    };
    assert_eq!(beat, Some(expected));
}

/// each one an answer without its question, or without a rule
fn new_messages() -> Vec<Msg> {
    vec![
        Msg::Base(Box::new(Base {
            log: base(0, None),
            now: base(0, None),
            birth: None,
            lineage: None,
        })),
        Msg::LeaveRefused {
            id: CHANGE,
            reason: LeaveRefusal::Pending,
        },
        Msg::Compacted { base: 100 },
        Msg::Join { birth: birth() },
        Msg::JoinAck { birth: LINEAGE },
    ]
}

#[test]
fn a_core_ignores_the_new_messages() {
    let mut core = Core::recover(
        CoreConfig::new(1, 3),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    core.tick(0);
    core.drain();
    for msg in new_messages() {
        core.on_message(1, 0, msg);
        assert_eq!(core.drain(), []);
    }
}

/// a node that cannot order its removal says so
#[test]
fn a_leave_without_a_quorum_is_refused() {
    let mut core = Core::recover(
        CoreConfig::new(1, 3),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    core.tick(0);
    core.drain();
    let ask = Msg::Leave {
        id: CHANGE,
        expects: 0,
    };
    core.on_message(1, 0, ask);
    let refused = Msg::LeaveRefused {
        id: CHANGE,
        reason: LeaveRefusal::NoQuorum,
    };
    let answer = Output::Send {
        to: 0,
        msg: refused,
        early: false,
    };
    assert_eq!(core.drain(), [answer]);
}

/// no content is read. a message of any kind shows that its sender lives (r6), and only a heartbeat that
/// it has votes (r7)
#[test]
fn a_new_message_is_evidence_of_life_and_nothing_else() {
    let views_and_outputs = |heard: Vec<Msg>| {
        let mut core = Core::recover(
            CoreConfig::new(1, 3),
            None,
            [WalRecord::joined(0, 0), WalRecord::Born],
        );
        let mut outputs = Vec::new();
        for now in (0..2_000).step_by(100) {
            for msg in &heard {
                core.on_message(now, 0, msg.clone());
            }
            if now == 1_000 {
                let id = EntryId {
                    origin: 1,
                    incarnation: 1,
                    seq: 1,
                };
                core.propose(now, common::entry(id));
            }
            core.tick(now);
            outputs.extend(core.drain());
        }
        (core.view().clone(), core.has_quorum(1_900), outputs)
    };
    let silent = views_and_outputs(Vec::new());
    assert_eq!((silent.0, silent.1), ([1].into(), false));
    // a fetch of a log that is empty has no other effect either
    let alive = views_and_outputs(vec![Msg::Fetch { from: 100 }]);
    assert_eq!((alive.0.clone(), alive.1), ([0, 1].into(), false));
    for msg in new_messages() {
        assert_eq!(views_and_outputs(vec![msg.clone()]), alive, "{msg:?}");
    }
}

/// the owner of a log refuses them by this name: the core would lose what they say
#[test]
fn records_without_a_rule_are_named() {
    let config = || Value::Config(set_addr());
    let entry = |origin| {
        let id = EntryId {
            origin,
            incarnation: 1,
            seq: 1,
        };
        Value::Entry(common::entry(id).into())
    };
    let (known, new) = (vec![(0, entry(0)), (3, Value::Noop)], (6, control()));
    let mixed = [known.clone(), vec![new]].concat();
    let voted = |values| WalRecord::Accept {
        ballot: BALLOT,
        owner: 0,
        from: 0,
        to: 9,
        values,
    };
    for (record, name) in [
        (WalRecord::joined(1, 2), None),
        (WalRecord::Born, None),
        (voted(known.clone()), None),
        (voted(mixed.clone()), None),
        (WalRecord::Decided { values: known }, None),
        (WalRecord::Decided { values: mixed }, None),
        (WalRecord::Epoch(state(1)), None),
        (
            WalRecord::Decided {
                values: vec![(0, config())],
            },
            None,
        ),
        (
            WalRecord::Base {
                base: 0,
                t_eff: Some(0),
                config: None,
            },
            None,
        ),
        (
            WalRecord::NoopRun { from: 0, to: 1 },
            Some("WalRecord::NoopRun"),
        ),
    ] {
        assert_eq!(record.unsupported(), name, "{record:?}");
    }
}
