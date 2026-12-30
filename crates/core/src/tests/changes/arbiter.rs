//! an arbiter votes. it has no slot, no store and no client

use super::learner::VOTES;
use super::learner::{add, asking, at, base, grown, says, table};
use super::promote::{applied, ask_for, core, enlist, near, order};
use super::*;
use crate::peers::Refusal;

/// two masters and the arbiter at this place of IDS
pub(super) fn dual(place: usize) -> ConfigState {
    let mut state = state(&IDS, &[]);
    state.members[place].kind = Kind::Arbiter;
    state
}

pub(super) fn add_arbiter(id: NodeId) -> Op {
    let addr = format!("h:{id}");
    let kind = Kind::Arbiter;
    Op::Add { id, addr, kind }
}

/// a new node follows the log
pub(super) fn learner(net: &mut Net, id: NodeId, op: Op) {
    enlist(net, id);
    order(net, 70, op);
    net.link(id);
    net.run(1_000);
    applied(net);
    synced(net);
}

/// every disk has all that is decided there, and the others hear of it
pub(super) fn synced(net: &mut Net) {
    for core in net.cores.values_mut() {
        core.wal_durable();
    }
    net.run(200);
}

pub(super) fn promote(net: &mut Net, id: NodeId) {
    let uid = id.into();
    order(net, 70, Op::Promote { id, uid });
    net.run(3_000);
    assert!(matches!(
        net.cores[&id].role(),
        Role::Member | Role::Arbiter
    ));
}

/// a member goes, and its process with it. what is under way to it is lost
pub(super) fn leave(net: &mut Net, id: NodeId) {
    order(net, 70, remove(id));
    net.run(3_000);
    // the others let it go when each has the log on its disk
    synced(net);
    net.cores.remove(&id);
    net.delivered.remove(&id);
}

/// one master alone after an offline recovery
fn survivor() -> Net {
    let mut net = Net::of(&state(&[70], &[]), near);
    let old = birth(&net.cores[&70].cfg.first_state()).lineage("");
    core(&mut net, 70).cfg.lineage = Some(old);
    let values = vec![(0, Value::Noop)];
    let recovery = Recovery {
        old,
        uid: 70,
        next: 1,
        origin: [9; 16],
    };
    let records = vec![
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Decided { values },
        WalRecord::Recovery(recovery),
    ];
    net.restart(70, records);
    net
}

pub(super) fn needs_base(out: &[Output]) -> bool {
    out.iter().any(|out| matches!(out, Output::NeedBase { .. }))
}

/// it votes with one master when the other one is down, and what it says and writes is of others alone
#[test]
fn an_arbiter_orders_nothing_and_claims_nothing() {
    for place in [0, 2] {
        let mut net = Net::of(&dual(place), near);
        net.run(500);
        let (me, now) = (IDS[place], net.now);
        let arbiter = core(&mut net, me);
        assert!(arbiter.has_quorum(now));
        arbiter.propose(now, entry(me));
        arbiter.propose_control(now, 1, bytes::Bytes::from_static(b"control"));
        let reason = RejectReason::Arbiter;
        let id = entry(me).id;
        assert_eq!(arbiter.drain(), [Output::ProposeRejected { id, reason }]);
        let refused = ask_for(&mut net, me, remove(200));
        assert_eq!(refused, Err(ConfigRefusal::Rejected(reason)));
        assert!(core(&mut net, me).waiting.is_empty());

        let masters: Vec<NodeId> = IDS.into_iter().filter(|id| *id != me).collect();
        for master in &masters {
            assert!(net.cores[master].data_view().eq(masters.iter().copied()));
        }
        net.propose(masters[1]);
        net.stopped.insert(masters[0]);
        net.run(2_000);
        net.propose(masters[1]);
        assert_eq!(net.entries().len(), 2);
        let wal = net.wals[&me].clone();
        let votes = |r: &WalRecord| matches!(r, WalRecord::Accept { owner, .. } if *owner != me);
        assert!(wal.iter().any(votes));
        let claims = |r: &WalRecord| match r {
            WalRecord::NextOwnSlot(_) | WalRecord::Reserved(_) => true,
            WalRecord::Accept { owner, .. } => *owner == me,
            _ => false,
        };
        assert!(!wal.iter().any(claims), "{wal:?}");
        net.restart(me, wal);
        assert_eq!(net.cores[&me].uncertain, None);
        net.run(500);
        net.propose(masters[1]);
        assert_eq!(net.entries().len(), 3);
    }
}

/// three masters, two masters and an arbiter, another arbiter, and three masters again
#[test]
fn the_ways_between_the_shapes() {
    let mut net = Net::of(&state(&IDS, &[]), near);
    let shape = |net: &Net, masters: usize, voters: usize| {
        for core in net.cores.values() {
            let state = core.table().0;
            assert_eq!(
                (state.owners().count(), state.voters().count()),
                (masters, voters)
            );
        }
    };
    net.run(500);
    for _ in 0..12 {
        for id in IDS {
            net.propose(id);
        }
    }
    learner(&mut net, 901, add_arbiter(901));
    assert_eq!(net.cores[&901].role(), Role::ArbiterLearner);
    let second = ask_for(&mut net, 70, add_arbiter(902));
    assert_eq!(second, Err(ConfigRefusal::Limit));
    // its log counts, and it has no other word of what it has
    let origin = core(&mut net, 70);
    assert!(origin.cursor > 32 && origin.peers[&901].applied.is_none());
    origin.cursor += 31;
    assert_eq!(origin.may_promote(901, 901), Ok(()));
    origin.cursor += 1;
    let behind = Err(ConfigRefusal::Behind(32));
    assert_eq!(origin.may_promote(901, 901), behind);
    origin.cursor -= 32;
    promote(&mut net, 901);
    shape(&net, 3, 4);
    let second = ask_for(&mut net, 70, add_arbiter(902));
    assert_eq!(second, Err(ConfigRefusal::Limit));
    leave(&mut net, 900);
    shape(&net, 2, 3);

    leave(&mut net, 901);
    shape(&net, 2, 2);
    learner(&mut net, 903, add_arbiter(903));
    promote(&mut net, 903);
    shape(&net, 2, 3);

    learner(&mut net, 904, add(904));
    promote(&mut net, 904);
    shape(&net, 3, 4);
    leave(&mut net, 903);
    shape(&net, 3, 3);
    net.propose(904);
    assert_eq!(net.entries().last().map(|(_, id)| *id), Some(904));
}

/// a master goes down before it hears that an arbiter gets its vote, and then another master goes. it comes back
/// when the last master that it knows is down too, and the arbiter alone brings it to the ring in which the two are a majority
#[test]
fn a_master_that_was_down_learns_the_ring_from_an_arbiter() {
    for cut in [false, true] {
        let mut net = Net::of(&state(&IDS, &[]), near);
        net.run(500);
        net.propose(200);
        learner(&mut net, 901, add_arbiter(901));
        let promotion = Op::Promote { id: 901, uid: 901 };
        assert_eq!(ask_for(&mut net, 70, promotion), Ok(()));
        let old = net.wals[&200].clone();
        let down = net.cores.remove(&200).expect("a member");
        net.run(3_000);
        assert_eq!(net.cores[&901].role(), Role::Arbiter);
        order(&mut net, 70, remove(900));
        net.run(3_000);
        net.propose(70);
        synced(&mut net);
        let head = net.cores[&901].cursor();
        if cut {
            // it takes nothing that the disk of the lost master lacks
            let arbiter = core(&mut net, 901);
            arbiter.trim_arbiter();
            assert!(arbiter.base() > 0 && arbiter.base() <= down.durable());
        }
        net.stopped.extend([70, 900]);
        net.run(2_000);
        assert!(!net.cores[&901].has_quorum(net.now));

        net.cores.insert(200, down);
        net.cores.retain(|id, _| [200, 901].contains(id));
        net.restart(200, old);
        assert_eq!(net.cores[&200].table().0.role(901), Role::ArbiterLearner);
        net.run(5_000);
        let back = &net.cores[&200];
        assert!(back.has_quorum(net.now) && back.cursor() >= head, "{cut}");
        assert_eq!(back.table().0.role(901), Role::Arbiter);
        let before = net.entries().len();
        net.propose(200);
        assert_eq!(net.entries().len(), before + 1);
    }
}

/// an operator has restored two voters of three. the ring starts, and an arbiter is its third voter
#[test]
fn a_restored_pair_takes_an_arbiter() {
    let pairs: [fn(&mut CoreConfig); 2] = [|cfg| cfg.base.at = 0, |cfg| cfg.base.at = 9];
    for (next, pair) in [0, 9].into_iter().zip(pairs) {
        let first = state(&IDS, &[]).restored(next, &[70, 200]).expect("voters");
        let mut net = Net::of(&first, pair);
        for id in [70, 200] {
            let mut cfg = net.cores[&id].cfg.clone();
            near(&mut cfg);
            (cfg.pair_first, cfg.origin) = (false, Some([9; 16]));
            net.cores.insert(id, Core::new(cfg));
        }
        net.link(70);
        net.run(500);
        net.propose(70);
        enlist(&mut net, 901);
        core(&mut net, 901).cfg.pair_first = false;
        order(&mut net, 70, add_arbiter(901));
        net.link(901);
        net.run(1_000);
        applied(&mut net);
        synced(&mut net);
        promote(&mut net, 901);
        assert_eq!(net.cores[&901].role(), Role::Arbiter);
        // each master can stop now
        net.stopped.insert(200);
        net.run(2_000);
        net.propose(70);
        assert_eq!(net.entries().len(), 2);
    }
}

/// the same from a backup of a dual ring: only the masters know the time below the first slot
#[test]
fn a_restored_dual_ring_starts() {
    let first = dual(2).restored(9, &IDS).expect("voters");
    let mut net = Net::of(&first, |cfg| {
        near(cfg);
        (cfg.base.at, cfg.origin) = (9, Some([9; 16]));
    });
    for (id, t_eff) in [(70, Some(5)), (200, Some(5)), (900, None)] {
        let old = &net.cores[&id];
        let (mut head, states, _) = old.checkpoint();
        head.base_t_eff = t_eff;
        let core = Core::rebuild(old.cfg.clone(), Some((head, states)), []);
        net.cores.insert(id, core);
        net.link(id);
        assert_eq!(
            (net.cores[&id].base(), net.cores[&id].base_t_eff()),
            (9, t_eff)
        );
    }
    net.run(500);
    net.propose(70);
    net.stopped.insert(200);
    net.run(2_000);
    net.propose(70);
    assert_eq!(net.entries().len(), 2);
    assert_eq!(net.cores[&900].base_t_eff(), None);
}

/// one master after recover-one, or three. the link of the new arbiter was down while they cut their logs, and by
/// the lag alone it could be promoted. it would never deliver that, and one master alone would stop
#[test]
fn an_arbiter_that_no_log_reaches_is_not_promoted() {
    for alone in [false, true] {
        let mut net = if alone {
            survivor()
        } else {
            Net::of(&state(&IDS, &[]), near)
        };
        net.run(500);
        learner(&mut net, 901, add_arbiter(901));
        net.stopped.insert(901);
        for _ in 0..4 {
            net.propose(70);
        }
        net.stopped.remove(&901);
        let base = net.cores[&70].cursor();
        for core in net.cores.values_mut().filter(|core| core.cursor == base) {
            core.trim(base, Some(0));
        }
        net.run(300);
        // a claim of noops can move it, and no value comes
        let has = net.cores[&901].cursor();
        assert!(net.cores[&70].cursor() < has + 32);
        assert_eq!(net.cores[&901].behind_bases(), Some(base));
        // one log that goes from there up to the base here is enough, when its node has said so
        if !alone {
            assert!(has + 1 < base);
            let origin = core(&mut net, 70);
            for (from, to, said, right) in [
                (has, base, true, true),
                (0, base, false, false),
                // another learner, as far as this one, and one slot further: a gap stays below the base here
                (0, has, true, false),
                (0, has + 1, true, false),
                (base, base, true, false),
            ] {
                let other = origin.peers.get_mut(&900).expect("it is here");
                (other.base, other.cursor, other.heartbeat_seen) = (from, to, said);
                assert_eq!(
                    origin.may_promote(901, 901).is_ok(),
                    right,
                    "{from} to {to}"
                );
            }
        }
        let promote = Op::Promote { id: 901, uid: 901 };
        let refused = ask_for(&mut net, 70, promote);
        let behind = net.cores[&70].cursor() - has;
        assert_eq!(refused, Err(ConfigRefusal::Behind(behind)), "{alone}");
        // it can be replaced
        order(&mut net, 70, remove(901));
        learner(&mut net, 902, add_arbiter(902));
        self::promote(&mut net, 902);
    }
}

/// its last ring lies below its base, so no state names it, and still it claims nothing
#[test]
fn an_arbiter_that_was_removed_claims_nothing() {
    let mut net = Net::of(&dual(2), near);
    net.run(500);
    order(&mut net, 70, remove(900));
    net.run(3_000);
    synced(&mut net);
    net.run(1_000);
    let gone = core(&mut net, 900);
    gone.trim_to(gone.cursor, None);
    assert_eq!(gone.kind(), None);
    gone.drain();
    gone.bound += 10;
    assert_eq!(gone.claim(), Skip::default());
    let claims = |out: &Output| matches!(out, Output::Persist(WalRecord::NextOwnSlot(_)));
    assert!(!gone.drain().iter().any(claims));
}

/// the members have cut their logs, or an offline recovery has ended an older history. the table is enough
#[test]
fn an_arbiter_takes_its_table_without_a_file() {
    for recovered in [false, true] {
        let mut net = if recovered {
            survivor()
        } else {
            Net::of(&state(&IDS, &[]), near)
        };
        net.run(500);
        net.propose(70);
        let mut base = 1;
        if !recovered {
            base = net.cores[&70].cursor();
            for core in net.cores.values_mut() {
                core.trim(base, Some(0));
            }
        }
        learner(&mut net, 901, add_arbiter(901));
        let arbiter = &net.cores[&901];
        assert_eq!(arbiter.role(), Role::ArbiterLearner, "{recovered}");
        assert_eq!(arbiter.cursor(), net.cores[&70].cursor());
        assert_eq!((arbiter.base(), arbiter.table_wait()), (base, None));
        let first = net.wals[&901].iter().find_map(|r| match r {
            WalRecord::Base { base, t_eff, .. } => Some((*base, *t_eff)),
            _ => None,
        });
        assert_eq!(first, Some((base, None)));
        let wal = net.wals[&901].clone();
        net.restart(901, wal);
        net.run(500);
        promote(&mut net, 901);
        net.propose(70);
        let votes = |r: &WalRecord| matches!(r, WalRecord::Accept { .. });
        assert!(net.wals[&901].iter().any(votes));
    }
}

/// no file helps it. it votes at the head, and it goes on when it gets the slots below the bases
#[test]
fn an_arbiter_behind_every_base_says_so() {
    let far = |base| Heartbeat {
        base,
        ..beat(100, Some(0))
    };
    let node = |me| {
        let log = [WalRecord::joined(0, 0), WalRecord::Born];
        let mut node = Core::rebuild(config(me, dual(2)), None, log);
        node.tick(0);
        for (peer, base) in [(70, 50), (200, 60)] {
            if peer != me {
                hear(&mut node, 0, peer, far(base));
            }
        }
        node.drain();
        node.tick(50);
        node.tick(300);
        node
    };
    let mut master = node(70);
    assert!(needs_base(&master.drain()) && master.behind_bases().is_none());
    let mut arbiter = node(900);
    assert!(!needs_base(&arbiter.drain()));
    assert_eq!(arbiter.behind_bases(), Some(50));
    arbiter.on_message(300, 70, propose(100, 0));
    let accepted = |out: &Output| {
        let Output::Send { to, msg, .. } = out else {
            return false;
        };
        *to == 70 && matches!(msg, Msg::Accepted { slot: 100, .. })
    };
    assert!(arbiter.drain().iter().any(accepted));
    let below = (0..50).map(|s| (s, Value::Noop)).collect();
    arbiter.on_message(300, 200, explicit(below));
    assert_eq!((arbiter.cursor(), arbiter.behind_bases()), (50, None));
}

/// the log of a new node begins before its addition. after a start it does not know what it is, and it asks for a
/// file when somebody has told it that it is a master
#[test]
fn a_new_node_that_starts_again_asks_what_it_is() {
    for kind in [Kind::Data, Kind::Arbiter] {
        let first = WalRecord::Base {
            base: 0,
            t_eff: Some(0),
            config: Some(table().log),
        };
        let mut node = Core::rebuild(CoreConfig::candidate(901, 5), None, [first]);
        node.tick(0);
        node.on_link_up(0, 70);
        let far = Heartbeat {
            base: 50,
            ..says(100, 1, 0)
        };
        for now in (0..1_000).step_by(50) {
            hear(&mut node, now, 70, far.clone());
            node.tick(now);
        }
        let out = node.drain();
        assert!(!needs_base(&out));
        assert!(!super::learner::base_asked(&out).is_empty());
        let mut now = grown();
        now.members[3].kind = kind;
        base(
            &mut node,
            1_000,
            70,
            Base {
                now: at(1, now),
                ..table()
            },
        );
        for now in (1_000..2_000).step_by(50) {
            hear(&mut node, now, 70, far.clone());
            node.tick(now);
        }
        let arbiter = kind == Kind::Arbiter;
        assert_eq!(needs_base(&node.drain()), !arbiter);
        assert_eq!(node.behind_bases(), arbiter.then_some(50));
    }
}

/// recover-one: only a master survives, and the arbiter goes with the other one
#[test]
fn an_offline_recovery_of_a_dual_ring_leaves_one_master() {
    let mut cfg = config(70, dual(2));
    near(&mut cfg);
    let old = birth(&cfg.first_state()).lineage("");
    (cfg.uid, cfg.lineage) = (70, Some(old));
    let recover = |gone: &[NodeId]| {
        let mut values = Vec::new();
        for (epoch, id) in (0..).zip(gone) {
            let at = values.len() as Slot;
            values.push((at, Value::Config(change(at, epoch, remove(*id)))));
            values.extend((at + 1..at + 64).map(|s| (s, Value::Noop)));
        }
        let recovery = Recovery {
            old,
            uid: 70,
            next: values.len() as Slot,
            origin: [9; 16],
        };
        let records = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Decided { values },
            WalRecord::Recovery(recovery),
        ];
        Core::try_recover(cfg.clone(), None, records)
    };
    let core = recover(&[200, 900]).expect("one master is left");
    assert!(core.table().0.members.iter().map(|m| m.id).eq([70]));
    for gone in [200, 900] {
        assert!(recover(&[gone]).is_err());
    }
}

/// a node that has another one for the arbiter, or none, began with another first state
#[test]
fn the_kinds_are_part_of_the_first_state() {
    let same = birth(&dual(2)).first;
    let others = [dual(0), dual(1), state(&IDS, &[])].map(|state| birth(&state).first);
    let log = [WalRecord::joined(0, 0), WalRecord::Born];
    let mut core = Core::rebuild(config(70, dual(2)), None, log);
    for first in others.map(Some).into_iter().chain([Some(same)]) {
        let right = first == Some(same);
        let verdict = core.on_hello(0, 200, Life { first, ..VOTES });
        assert_eq!(verdict, right.then_some(()).ok_or(Refusal::FirstState));
    }
}

/// the first table refuses two guests that are of other wals than the birth names, and it has passed the id of the
/// second one
#[test]
fn a_table_that_ends_two_links_stops_no_new_node() {
    let mut node = asking(None);
    for (peer, uid) in [(200, 5), (900, 6)] {
        node.on_link_down(peer);
        node.on_hello(50, peer, Life { uid, ..EMPTY })
            .expect("no table yet");
        let word = Heartbeat {
            uid,
            ..beat(1, None)
        };
        hear(&mut node, 50, peer, word);
    }
    let grown = state(&IDS, &[]).change(0, &change(0, 0, add_arbiter(901)));
    let shrunk = grown.and_then(|state| state.change(1, &change(1, 1, remove(900))));
    let shrunk = shrunk.expect("it fits");
    let log = at(shrunk.start, shrunk);
    let answer = Base {
        now: log.clone(),
        log,
        ..table()
    };
    let out = base(&mut node, 50, 70, answer);
    let refused = |out: &Output| matches!(out, Output::Refused { peer: 200, .. });
    assert!(out.iter().any(refused));
    assert_eq!(node.role(), Role::ArbiterLearner);
}
