//! nodes with slow disks. each node stands still again and again, for as long as a sync takes, and all links
//! stay up. up to the bound of a15 no node leaves a view, no revocation starts and no lease ends.
//! VR_SIM_SEEDS=<count> overrides the default seed count, VR_SIM_SEED=<seed> runs one seed.

mod common;

use common::{Faults, Rng, Sim};
use valkeyraft_proto::NodeId;

/// a15: what a turn may wait for its disk with the timers of the product (50, 500 and 1500 ms)
const BOUND_MS: u64 = 200;
const DEFAULT_SEEDS: u64 = 20;
const LOAD_MS: u64 = 10_000;

/// what a seed did to the ring, and what the test saw of it
struct Seen {
    /// drops from a view, messages of a revocation, and turns that found no lease once they had taken what
    /// waited
    parted: (usize, u64, u64),
    /// proposals in turns that followed a stall without a pause
    busy_writes: u64,
}

fn ring(seed: u64, nodes: u8) -> Seen {
    // with a lead of its own a node is judged by the oracles of the membership, O14 and O15 among them
    let mut sim = Sim::cluster(seed, nodes, |c| c.lead_override = Some(16_384));
    sim.faults = Faults {
        min_delay: 1,
        max_delay: 5,
        fifo: true,
        ..Faults::default()
    };
    // the views, the fences and the first leases
    sim.run_for(1_000);
    sim.views.clear();
    let prepares = |s: &Sim| s.kinds.get("prepare").copied().unwrap_or(0);
    let before = prepares(&sim);
    let mut rng = Rng::new(!seed);
    // on some seeds hardly any write comes, on others each node has several for one sync
    let propose_ppm = [2_000, 50_000, 500_000][rng.below(3) as usize];
    let busy = rng.below(2) == 0;
    let mut lost = 0;
    let mut busy_turns = vec![0; usize::from(nodes)];
    let mut busy_writes = 0;
    sim.run_until(sim.now + LOAD_MS, |s| {
        for i in 0..s.n() as NodeId {
            // on a busy node the next sync follows at once
            let follows = s.stands(i);
            if follows && (!busy || s.next_turn(i).is_none()) {
                continue;
            }
            lost += u64::from(!s.core(i).has_quorum(s.now));
            // what this turn has to say, its proposal too, waits for its sync
            let ms = if follows {
                BOUND_MS
            } else {
                1 + rng.below(BOUND_MS)
            };
            s.stand(i, ms);
            let writes = rng.ppm(propose_ppm);
            if writes {
                s.propose(i);
            }
            busy_turns[i as usize] += u64::from(follows);
            busy_writes += u64::from(follows && writes);
        }
    });
    assert!(
        !busy || busy_turns.iter().all(|&n| n > LOAD_MS / BOUND_MS / 2),
        "n={nodes} seed {seed}: the test looked at {busy_turns:?} busy turns"
    );
    let after = prepares(&sim);
    let full = usize::from(nodes);
    let drops = sim.views.iter().filter(|(_, v)| v.len() < full).count();
    sim.heal();
    if let Err(error) = sim.quiesce(60_000) {
        panic!("n={nodes} seed {seed} (VR_SIM_SEED={seed}): {error}");
    }
    Seen {
        parted: (drops, after - before, lost),
        busy_writes,
    }
}

fn seeds() -> Vec<u64> {
    let number = |name| std::env::var(name).ok().map(|s| s.parse().expect(name));
    match number("VR_SIM_SEED") {
        Some(seed) => vec![seed],
        None => (0..number("VR_SIM_SEEDS").unwrap_or(DEFAULT_SEEDS)).collect(),
    }
}

fn no_node_parts(nodes: u8) {
    let seeds = seeds();
    let mut busy_writes = 0;
    for &seed in &seeds {
        let seen = ring(seed, nodes);
        let what = format!("n={nodes} seed {seed} (VR_SIM_SEED={seed})");
        assert_eq!(seen.parted, (0, 0, 0), "{what}");
        busy_writes += seen.busy_writes;
    }
    assert!(seeds.len() == 1 || busy_writes > 0);
}

#[test]
fn slow_disks_part_no_node_of_three() {
    no_node_parts(3);
}

#[test]
fn slow_disks_part_no_node_of_five() {
    no_node_parts(5);
}

#[test]
fn slow_disks_part_no_node_of_seven() {
    no_node_parts(7);
}

/// one stall far above the bound: the others drop the node and go on without it, and it is back as soon as
/// it is heard again
#[test]
fn a_node_that_stood_too_long_is_back_at_once() {
    let mut sim = Sim::cluster(1, 3, |_| {});
    sim.run_for(1_000);
    sim.stand(0, 2_000);
    sim.run_for(600);
    assert!(!sim.core(1).view().contains(&0) && !sim.core(2).view().contains(&0));
    let id = sim.propose(1).expect("node 1 runs");
    sim.run_for(300);
    assert!(sim.delivered_at.contains_key(&(2, id)));
    sim.run_until(3_100, |_| {});
    // what waited shows that both others were there all the time
    for i in 0..3 {
        assert_eq!(sim.core(i).view().len(), 3, "node {i}");
        assert!(sim.core(i).has_quorum(sim.now), "node {i}");
    }
    assert!(sim.delivered_at.contains_key(&(0, id)));
}
