//! planned stops on links that lose nothing: `Leaving` comes to each node, so nobody waits for
//! suspect_ms. the walks of the sim and of processes.rs have stops beside every other fault.
use super::common::{Faults, Rng, Sim, entry};
use std::collections::BTreeSet;
use valkeyraft_core::{Core, Heartbeat, Msg, Output};
use valkeyraft_proto::{EntryId, NodeId};

const SUSPECT_MS: u64 = 500;
/// one way
const DELAY_MS: u64 = 5;

fn load(s: &mut Sim, rng: &mut Rng, ppm: u64) {
    for i in 0..s.n() as NodeId {
        if s.is_up(i) && rng.ppm(ppm) {
            s.propose(i);
        }
    }
}

/// as many nodes stop one after another as the others can do without, on half the seeds with own slots that
/// are still open, and then one more. gives the longest time that a write of the others took
fn stops_in_a_row(seed: u64, nodes: u8) -> u64 {
    // with a lead of its own a node is judged by the oracles of the membership, O14 and O15 among them
    let mut sim = Sim::cluster(seed, nodes, |c| {
        c.lead_override = Some(16_384);
        c.suspect_ms = SUSPECT_MS;
        // as the server sets it
        c.revoke_window = Some(u64::from(nodes));
    });
    sim.faults = Faults {
        min_delay: 1,
        max_delay: DELAY_MS,
        fifo: true,
        ..Faults::default()
    };
    sim.run_for(300);
    let mut rng = Rng::new(!seed);
    let ppm = [5_000, 20_000, 60_000][rng.below(3) as usize];
    let stop = |sim: &mut Sim, rng: &mut Rng| {
        let up: Vec<_> = (0..sim.n() as NodeId).filter(|&i| sim.is_up(i)).collect();
        let i = up[rng.below(up.len() as u64) as usize];
        for _ in 0..rng.below(2) * (1 + rng.below(20)) {
            sim.propose(i);
        }
        sim.stop(i, u64::MAX);
    };
    for _ in 0..nodes / 2 {
        let pause = rng.below(SUSPECT_MS / 2);
        sim.run_until(sim.now + pause, |s| load(s, &mut rng, ppm));
        stop(&mut sim, &mut rng);
    }
    sim.run_until(sim.now + SUSPECT_MS / 2, |s| load(s, &mut rng, ppm));
    sim.run_for(SUSPECT_MS / 2);
    let up: Vec<_> = (0..sim.n() as NodeId).filter(|&i| sim.is_up(i)).collect();
    let mut longest = 0;
    for (id, at) in sim
        .proposed
        .iter()
        .filter(|(id, _)| up.contains(&id.origin))
    {
        let done = sim.delivered_at.get(&(id.origin, *id));
        let done = done.unwrap_or_else(|| panic!("{id:?} is open"));
        longest = longest.max(done - at);
    }
    assert!(up.iter().all(|&i| sim.core(i).has_quorum(sim.now)));
    // the lease ends with the word and not lease_ms later
    stop(&mut sim, &mut rng);
    sim.run_for(DELAY_MS);
    for i in up.into_iter().filter(|&i| sim.is_up(i)) {
        assert!(!sim.core(i).has_quorum(sim.now), "node {i}");
    }
    // more than half of the time of a walk, and the walks of the sim with their stops do it on each seed
    if seed.is_multiple_of(8) {
        sim.heal();
        sim.quiesce(60_000).unwrap();
    }
    longest
}

fn run_seeds(nodes: u8, index: u64) {
    let (first, count) = super::selected_seeds(nodes, 2, index);
    let mut longest = (0, first);
    for seed in (0..count).map(|offset| first + offset) {
        match std::panic::catch_unwind(|| stops_in_a_row(seed, nodes)) {
            Ok(ms) => longest = longest.max((ms, seed)),
            Err(panic) => {
                eprintln!("stops: n={nodes} VR_SIM_SEED={seed}");
                std::panic::resume_unwind(panic);
            }
        }
    }
    let (ms, seed) = longest;
    eprintln!("stops n={nodes} first={first} count={count} longest write={ms} ms, seed {seed}");
    assert!(ms < SUSPECT_MS, "n={nodes} VR_SIM_SEED={seed}: {ms} ms");
}

#[test]
fn simulation_seeds_stops_three_nodes_0() {
    run_seeds(3, 0);
}

#[test]
fn simulation_seeds_stops_three_nodes_1() {
    run_seeds(3, 1);
}

#[test]
fn simulation_seeds_stops_five_nodes_0() {
    run_seeds(5, 0);
}

#[test]
fn simulation_seeds_stops_five_nodes_1() {
    run_seeds(5, 1);
}

#[test]
fn simulation_seeds_stops_seven_nodes_0() {
    run_seeds(7, 0);
}

#[test]
fn simulation_seeds_stops_seven_nodes_1() {
    run_seeds(7, 1);
}

/// r6, r7: nothing of the old link brings the node back, in whatever order it comes. the next link does, once
/// something is heard on it
#[test]
fn only_a_new_link_brings_back_a_node_that_left() {
    let mut sim = Sim::cluster(1, 3, |_| {});
    sim.run_for(1_000);
    let life = sim.core(2).life();
    let now = sim.now;
    let core = sim.nodes[0].core.as_mut().unwrap();
    let beat = Msg::Heartbeat(Heartbeat {
        cursor: core.cursor(),
        fence: Some(0),
        uid: life.uid,
        joined: true,
        born: true,
        ..Heartbeat::default()
    });
    let view = |core: &Core| core.view().iter().copied().collect::<Vec<_>>();
    let id = EntryId {
        origin: 0,
        incarnation: 9,
        seq: 1,
    };
    core.propose(now, entry(id));
    core.drain();

    core.on_message(now, 2, Msg::Leaving);
    assert_eq!((view(core), core.quorum_votes(now)), (vec![0, 1], 2));
    // its slots are revoked with the word, and not a tick later
    let asks = |out: &Output| {
        matches!(
            out,
            Output::Send {
                msg: Msg::Prepare { owner: 2, .. },
                ..
            }
        )
    };
    assert!(core.drain().iter().any(asks));

    core.on_message(now, 1, Msg::Leaving);
    let alone =
        |core: &Core, at| view(core) == [0] && core.quorum_votes(at) == 1 && !core.has_quorum(at);
    assert!(alone(core, now));
    for step in 1..=4 {
        let at = now + step;
        match step {
            1 => core.heard(2, at),
            2 => core.on_message(at, 2, beat.clone()),
            3 => core.on_message(at, 2, Msg::Leaving),
            _ => core.on_link_down(2),
        }
        core.tick(at);
        assert!(alone(core, at), "step {step}");
    }
    // the hello of a joined node is no evidence that its actor runs
    core.on_hello(now + 5, 2, life).unwrap();
    core.tick(now + 5);
    assert!(alone(core, now + 5));
    core.on_message(now + 6, 2, beat);
    assert_eq!(core.view(), &BTreeSet::from([0, 2]));
    assert!(core.has_quorum(now + 6));
}

/// `Leaving` is no sign of life: it brings nobody back who is out of the view, not for a moment
#[test]
fn the_goodbye_of_a_node_that_is_out_changes_no_view() {
    for silent in [true, false] {
        let mut sim = Sim::cluster(2, 3, |_| {});
        sim.run_for(1_000);
        let suspect = sim.cfgs[0].suspect_ms;
        let now = sim.now;
        let core = sim.nodes[0].core.as_mut().unwrap();
        let at = if silent { now + suspect + 1 } else { now };
        if silent {
            core.heard(1, at);
        } else {
            core.on_message(at, 2, Msg::Leaving);
            core.on_link_up(at, 2);
        }
        core.tick(at);
        assert_eq!(core.view(), &BTreeSet::from([0, 1]));
        core.drain();
        core.on_message(at, 2, Msg::Leaving);
        core.tick(at);
        let moved = |out: &Output| matches!(out, Output::ViewChanged { .. });
        assert!(!core.drain().iter().any(moved), "silent: {silent}");
    }
}
