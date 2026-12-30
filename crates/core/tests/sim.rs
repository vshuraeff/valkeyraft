//! g1: seeded randomized simulation of the ordering core (drop, dup, reorder, delay, partitions,
//! crash-restart losing unpersisted state, on a quarter of the seeds a minority that loses its logs and never
//! comes back, nodes that stand still on half of them, planned stops on half of them, whole-cluster crashes
//! that lose every unsynced learned record on another quarter, and on a third one outages that take the wal of
//! one node while proposals are under way; on most seeds nodes take base files, cut their logs to them, take
//! over those of peers and install one when they are behind every base; on a quarter the links are slow and
//! close when they get too much), then heal and check safety and liveness.
//! VR_SIM_SEEDS sets the budget of changing rings, of two masters with an arbiter, and of static N=3 and N=5.
//! other static sizes use one fifth.
//! VR_SIM_AFTER skips the prefix run by sim and extends N=7 to the full budget.
//! VR_SIM_SEED selects a single seed per size.

mod common;

#[path = "ahead/schedules.rs"]
mod gives_way;
#[path = "ahead/latency.rs"]
#[cfg(not(debug_assertions))]
mod latency;

/// the walks of growth have two masters and an arbiter, or 3, 5 and 7 masters at the start, and all sizes have the
/// same seeds
macro_rules! grown_sizes {
    () => {
        grown_sizes!(dual = crate::DUAL, three = 3, five = 5, seven = 7);
    };
    ($($size:ident = $voters:expr),+) => {
        $(mod $size {
            #[test]
            fn range_0() { super::super::walks($voters, 0) }
            #[test]
            fn range_1() { super::super::walks($voters, 1) }
            #[test]
            fn range_2() { super::super::walks($voters, 2) }
            #[test]
            fn range_3() { super::super::walks($voters, 3) }
        })+
    };
}
use grown_sizes;

#[path = "membership/arbiter.rs"]
mod arbiter;
#[path = "membership/growth.rs"]
mod growth;
#[path = "membership/learners.rs"]
mod learners;
#[path = "membership/schedules.rs"]
mod membership;
#[path = "membership/one_log.rs"]
mod one_log;
#[path = "membership/processes.rs"]
mod processes;
#[path = "membership/stops.rs"]
mod stops;

use common::links::unit;
use common::{DUAL, Faults, Rng, Sim, entry};
use valkeyraft_core::{Msg, Output, WalRecord};
use valkeyraft_proto::{EntryId, NodeId, Value};

const DEFAULT_SEEDS: u64 = if cfg!(debug_assertions) { 10 } else { 500 };
const CHAOS_MS: u64 = 3000;

#[derive(Default, Debug)]
struct Stats {
    proposed: usize,
    rejected: usize,
    chosen: usize,
    slots: usize,
    crashes: u64,
    stops: u64,
    stalls: u64,
    gone: usize,
    /// walks whose arbiter waits for a lost master at the end
    waits: usize,
    outages: u64,
    losses: u64,
    redelivery_checks: u64,
    messages: u64,
    settle_ms: u64,
    reproposals: u64,
    cuts: u64,
    adopts: u64,
    installs: u64,
    needs: u64,
    woken: u64,
    unknown: usize,
    heartbeat_wait: u64,
    kinds: std::collections::BTreeMap<&'static str, u64>,
}

fn run_seed(seed: u64, nodes: u8) -> Result<Stats, String> {
    let lead = [8, 64, 512, 16_384][(seed % 4) as usize];
    run_seed_with_lead(seed, nodes, common::ahead::lead(lead))
}

fn run_seed_with_lead(seed: u64, size: u8, lead: u64) -> Result<Stats, String> {
    let nodes = common::nodes(size);
    // a quarter of the seeds of each window have links with a rate and a queue that holds sixteen entries (a3)
    let slow = seed / 4 % 4 == 3;
    let mut sim = Sim::cluster(seed, size, |c| {
        c.lead_override = Some(lead);
        c.heartbeat_ms = 50;
        c.suspect_ms = 400;
        c.lease_ms = 1200;
        c.revoke_window = Some(16);
        if slow {
            c.revoke_window = Some(u64::from(nodes));
            c.link_bytes = 16 * unit();
        }
    });
    if slow {
        sim.links.budget = Some(16 * unit());
        let all = sim.rng.below(2) == 0;
        let ms = 1 + sim.rng.below(30);
        for (a, b) in pairs(nodes).filter(|pair| all || *pair == (0, 1)) {
            sim.links.ms_per_entry.insert((a, b), ms);
        }
    }
    let r = &mut sim.rng;
    // half the seeds use fifo links where loss only comes from link resets (decisions a3), the
    // other half reorder and drop independently, which the core must survive as well
    let fifo = r.below(2) == 0;
    let faults = Faults {
        drop_ppm: if fifo { 0 } else { r.below(100_000) },
        // a link with a queue is a stream, which gives nothing twice
        dup_ppm: if fifo || slow { 0 } else { r.below(50_000) },
        min_delay: 1,
        max_delay: 2 + r.below(40),
        fifo,
    };
    let reset_ppm = r.below(10_000);
    let crash_ppm = r.below(2_000);
    let lose_ppm = if r.below(4) == 0 { r.below(1_000) } else { 0 };
    let propose_ppm = 5_000 + r.below(30_000) * if slow { 4 } else { 1 };
    // whole-cluster crashes, some of them power losses that drop every unsynced learned record
    let outage_ppm = if r.below(4) == 0 { r.below(400) } else { 0 };
    sim.lazy_sync_ms = match r.below(3) {
        0 => None,
        1 => Some(20 + r.below(200)),
        _ => Some(r.below(2_000)),
    };
    // half the seeds merge drains into one written batch like the server's group commit
    sim.merge_drains = r.below(2) == 0;
    // base files, on seven seeds of eight; an install can wait, so that its node stays behind
    let r = &mut sim.rng;
    let (take_ppm, adopt_ppm) = match r.below(8) {
        0 => (0, 0),
        _ => (r.below(20_000), r.below(10_000)),
    };
    sim.hold_ms = r.below(1_000);
    sim.rotate_logs = true;
    let mut rotation_rng = common::Rng::new(seed ^ 0x0004_711b);
    sim.faults = faults;
    // outages that also take the wal of one node, while proposals are under way
    let loss_ppm = if r.below(4) == 0 { r.below(3_000) } else { 0 };
    let mut losses = 0;
    let mut loss: Option<(u64, NodeId, bool)> = None;
    let mut outages = 0;
    // let the cluster form before the faults start
    sim.run_for(200);
    let mut partition_until = 0;
    // nodes that stand still for up to twice the lease. a generator of its own: the other faults of a seed
    // stay as they were
    let mut stalls = Rng::new(!seed);
    let stall_ppm = if stalls.below(2) == 0 {
        stalls.below(10_000)
    } else {
        0
    };
    let stall_ms = 1 + stalls.below(2_400);
    let mut stops = Rng::new(seed ^ 0x57_09);
    let stop_ppm = if stops.below(2) == 0 {
        stops.below(3_000)
    } else {
        0
    };
    sim.run_until(sim.now + CHAOS_MS, |s| {
        s.bursts();
        let n = s.n() as NodeId;
        for i in 0..n {
            if stalls.ppm(stall_ppm) {
                s.stand(i, 1 + stalls.below(stall_ms));
            }
            if stops.ppm(stop_ppm) {
                s.stop(i, 50 + stops.below(500));
            }
        }
        if s.rng.ppm(reset_ppm) {
            let a = s.rng.below(n as u64) as NodeId;
            s.reset_link(a, (a + 1) % n);
        }
        if s.now >= partition_until {
            s.clear_cut();
            if s.rng.ppm(20_000) {
                partition_until = s.now + 100 + s.rng.below(1500);
                let a = s.rng.below(n as u64) as NodeId;
                match s.rng.below(5) {
                    // 1 | rest
                    0 => s.partition(&[a]),
                    // 2 | rest
                    1 => s.partition(&[a, (a + 1) % n]),
                    // bridge: a and b cannot talk, the third talks to both
                    2 => s.cut_pair(a, (a + 1) % n),
                    // any nonempty bipartition, including nonadjacent voters
                    3 => {
                        let mask = 1 + s.rng.below((1 << n) - 2);
                        let group: Vec<_> = (0..n).filter(|i| mask & (1 << i) != 0).collect();
                        s.partition(&group);
                    }
                    // one-way loss
                    _ => {
                        s.cut.insert((a, (a + 1) % n));
                    }
                }
            }
        }
        if s.rng.ppm(outage_ppm) {
            outages += 1;
            // the outage may lose every learned record: the recovered cores must deliver every
            // slot through the highest chosen one again, at the same slot and value
            s.expect_redelivery();
            let power = s.rng.below(2) == 0;
            for i in 0..n {
                if s.is_up(i) {
                    let down = 50 + s.rng.below(500);
                    if power {
                        s.power_loss(i, down);
                    } else {
                        s.crash(i, down);
                    }
                }
            }
        }
        // a minority of a born cluster
        let can_lose = |s: &Sim| {
            let born = |n: &common::Node| n.wal.contains(&WalRecord::Born);
            2 * (s.gone.len() + 1) < s.n() && s.nodes.iter().all(born)
        };
        if loss.is_none() && s.rng.ppm(loss_ppm) {
            // the power of one node fails in the batch of a proposal, after its early Propose has left
            // for the node that loses its wal. that of one or all of the others fails in the batch that
            // comes of it
            let lost = s.rng.below(n as u64) as NodeId;
            let first = (lost + 1 + s.rng.below(n as u64 - 1) as NodeId) % n;
            let all = s.rng.below(2) == 0;
            if s.is_up(first) && s.is_up(lost) {
                for i in (0..n).filter(|&i| i != lost && i != first) {
                    s.cut.insert((first, i));
                    s.nodes[i as usize].power_armed = all || i == (lost + 1) % n;
                }
                s.nodes[first as usize].power_armed = true;
                s.propose(first);
            }
            loss = Some((s.now + s.rng.below(60), lost, all));
        }
        if let Some((_, lost, all)) = loss.take_if(|(at, ..)| *at <= s.now)
            && s.is_up(lost)
            && can_lose(s)
        {
            losses += 1;
            // the power comes back for all at once, or not
            let down = 50 + s.rng.below(500);
            let once = s.rng.below(4) != 0;
            s.lose(lost);
            for i in s.living() {
                if s.is_up(i) && all {
                    s.power_loss(i, down);
                }
                if !s.is_up(i) && !once {
                    s.nodes[i as usize].down_until = s.now + 50 + s.rng.below(500);
                } else if !s.is_up(i) {
                    s.nodes[i as usize].down_until = s.now + down;
                }
            }
        }
        for i in 0..n {
            if s.is_up(i) && !s.stands(i) {
                if rotation_rng.ppm(2500) {
                    s.rotate(i);
                }
                if rotation_rng.ppm(1000) {
                    s.check_flush(i);
                }
                if s.rng.ppm(lose_ppm) && can_lose(s) {
                    s.lose(i);
                    continue;
                }
                if s.rng.ppm(crash_ppm) {
                    s.arm_crash(i);
                }
                if s.rng.ppm(take_ppm) {
                    s.take_base(i);
                }
                if s.rng.ppm(adopt_ppm) {
                    let from = s.rng.below(n as u64) as NodeId;
                    s.adopt(i, from);
                }
                if s.rng.ppm(propose_ppm) {
                    if s.rng.below(4) == 0 {
                        let body = bytes::Bytes::copy_from_slice(&s.now.to_be_bytes());
                        // a base file above can end in an armed crash
                        if let Some(core) = &mut s.nodes[i as usize].core {
                            core.propose_control(s.now, 7, body);
                            s.process(i);
                        }
                    } else {
                        s.propose(i);
                    }
                }
            }
        }
    });
    if slow {
        // more open entries on each node than a queue holds
        for i in sim.living() {
            sim.partition(&[i]);
            for _ in 0..24 {
                sim.propose(i);
            }
        }
    }
    sim.heal();
    // a11: the server syncs a learned record after a second at most, and the heartbeats say so. an arbiter needs that word
    sim.lazy_sync_ms = Some(sim.lazy_sync_ms.map_or(1_000, |ms| ms.min(1_000)));
    let settle_ms = sim.quiesce(60_000)?;
    sim.propose_everywhere()?;
    if sim.links.closings > 0 {
        return Err(format!("{} links got too much", sim.links.closings));
    }
    Ok(Stats {
        proposed: sim.proposed.len(),
        rejected: sim.rejected.len(),
        chosen: sim.chosen.len(),
        slots: sim.nodes.iter().map(|n| n.delivered.len()).max().unwrap(),
        crashes: sim.crashes,
        stops: sim.stops,
        stalls: sim.stalls,
        gone: sim.gone.len(),
        waits: sim.waits().len(),
        outages,
        losses,
        redelivery_checks: u64::from(sim.redelivery.is_some()),
        messages: sim.messages,
        settle_ms,
        reproposals: sim.reproposals,
        cuts: sim.cuts,
        adopts: sim.adopts,
        installs: sim.installs,
        needs: sim.needs,
        woken: sim.woken,
        unknown: sim.unknown.len(),
        heartbeat_wait: sim.links.heartbeat_wait,
        kinds: sim.kinds.clone(),
    })
}

// membership 12.1: every size has a full budget of changing rings, including n=7.
// the large windows cost their whole length at each seal. exercise them also in s3.
fn changing_ring(seed: u64, size: u8) {
    use valkeyraft_proto::Op;
    let count = common::nodes(size);
    let lead = match seed % 1024 {
        0 => 16_384,
        n if n % 32 == 0 => 512,
        n if n % 4 == 0 => 64,
        _ => 8,
    };
    let lead = common::ahead::lead(lead);
    // the never walks are half of those with a second change
    let fsync = seed % 20 >= 5;
    let slow_links = seed % 4 == 1;
    let mut s = Sim::changing_with_sync(seed, size, lead, fsync, slow_links.then(|| 16 * unit()));
    s.run_for(200);
    let n = u64::from(count);
    let target = s.rng.below(n) as NodeId;
    let origin = s.rng.below(n) as NodeId;
    let mut others = (1..).map(|k| (target + k) % NodeId::from(count));
    let other = others.find(|id| !s.arbiter(*id)).expect("a master stays");
    let remove = Op::Remove { id: target };
    let addr = Op::SetAddr {
        id: other,
        addr: format!("peer-{seed}:7000"),
    };
    let fifo = s.rng.below(2) == 0 || slow_links;
    s.faults = Faults {
        min_delay: 1,
        max_delay: 2 + s.rng.below(20),
        drop_ppm: if fifo { 0 } else { s.rng.below(50_000) },
        dup_ppm: if fifo { 0 } else { s.rng.below(40_000) },
        fifo,
    };
    if slow_links {
        s.links.budget = Some(16 * unit());
        for pair in pairs(count) {
            s.links.ms_per_entry.insert(pair, 1 + seed % 30);
        }
    }
    let mut group: Vec<_> = (0..NodeId::from(count))
        .filter(|_| s.rng.below(2) == 0)
        .collect();
    if group.is_empty() || group.len() == count as usize {
        group = vec![target];
    }
    let first_tick = s.now + s.tick_every;
    let mut at = |ticks| first_tick + s.tick_every * s.rng.below(ticks);
    let cut = at(50);
    let change = at(70);
    let address = at(70);
    let fail = at(100);
    let victim = s.rng.below(n) as NodeId;
    // half the walks change the ring twice. the first target can still order
    // the second removal before it learns its own
    let twice = seed % 10 < 5;
    let second = (twice && count > 3).then_some((other + 1) % NodeId::from(count));
    let second_at = second.map(|_| change + s.tick_every * s.rng.below(181));
    let request_second = |s: &mut Sim| {
        if let Some(id) = second
            && second_at == Some(s.now)
            && s.is_up(target)
        {
            s.try_change(target, Op::Remove { id });
        }
    };
    let mut rotation_rng = common::Rng::new(seed ^ 0x0004_711b);
    let cuts = rotation_rng.below(2) == 0;
    s.run_until(s.now + 800, |s| {
        s.bursts();
        for i in 0..NodeId::from(count) {
            if rotation_rng.ppm(5000) {
                s.rotate(i);
            }
            // the log is cut to the older one of two files
            if cuts && rotation_rng.ppm(60_000) {
                s.take_base(i);
            }
        }
        if s.now == change && s.is_up(origin) {
            s.try_change(origin, remove.clone());
        }
        request_second(s);
        if s.now == address && s.is_up(other) {
            s.try_change(other, addr.clone());
        }
        if s.now == cut {
            s.partition(&group);
        }
        if s.now == fail {
            match seed % 3 {
                0 if fsync => s.power_loss(victim, 150),
                0 | 1 => s.crash(victim, 150),
                _ => s.arm_crash(victim),
            }
        }
        if s.rng.ppm(70_000) {
            let client = s.rng.below(n) as NodeId;
            s.propose(client);
        }
    });
    s.heal();
    s.faults.fifo = slow_links;
    // after healing, let a refused, lost or superseded request try again
    let start = s.now;
    let mut next = start + 500;
    let later = format!("next-{seed}:7000");
    loop {
        s.run_until(s.now + 50, request_second);
        assert!(
            s.now - start <= 30_000,
            "{}",
            s.describe("O8: changing ring")
        );
        let last = s.history().last();
        let ready = last.members.iter().all(|m| {
            let core = s.core(m.id);
            core.table() == (last, None) && core.has_quorum(s.now)
        });
        if !ready || second_at.is_some_and(|at| s.now < at) {
            continue;
        }
        let address = &last.members.iter().find(|m| m.id == other).unwrap().addr;
        let pending = std::iter::once(target)
            .chain(second)
            .find(|id| last.members.iter().any(|m| m.id == *id));
        let op = if let Some(id) = pending {
            Op::Remove { id }
        } else if address.is_empty() {
            addr.clone()
        } else if twice && count == 3 && address != &later {
            Op::SetAddr {
                id: other,
                addr: later.clone(),
            }
        } else {
            break;
        };
        if s.now >= next {
            s.try_change(other, op);
            next = s.now + 500;
        }
    }

    let live: Vec<_> = s.history().last().members.iter().map(|m| m.id).collect();
    let mut probes = Vec::new();
    for &i in live.iter().filter(|i| !s.arbiter(**i)).collect::<Vec<_>>() {
        probes.push(s.propose(i).unwrap());
    }
    loop {
        s.run_for(100);
        assert!(
            s.now - start <= 60_000,
            "{probes:?} {}",
            s.describe("O8: writes after removal")
        );
        // a restarted owner can have a lease before it settles the slots of the old life.
        // retry a refusal, never a request that might already be chosen
        for id in &mut probes {
            if s.rejected.contains(id) {
                assert!(
                    !s.history().removed.contains(id),
                    "live voter refused as removed"
                );
                *id = s.propose(id.origin).unwrap();
            }
        }
        let cursor = s.core(other).cursor();
        if live
            .iter()
            .all(|&i| s.core(i).cursor() == cursor && s.applied(i) == cursor)
            && probes.iter().all(|id| s.chosen.contains_key(id))
            && s.nothing_above(cursor)
        {
            break;
        }
    }
    s.check_changes();
}

mod simulation_seeds_changes {
    use super::*;

    fn walks(index: u64) {
        let read = |key| std::env::var(key).ok().map(|s| s.parse::<u64>().unwrap());
        let first = read("VR_SIM_AFTER").unwrap_or(0);
        let end = read("VR_SIM_SEEDS").unwrap_or(DEFAULT_SEEDS);
        assert!(first <= end, "VR_SIM_AFTER exceeds the seed budget");
        let (start, len) = seed_range(first..end, 4, index, read("VR_SIM_SEED"));
        for seed in (0..len).map(|offset| start + offset) {
            for count in [DUAL, 3, 5, 7] {
                if let Err(panic) = std::panic::catch_unwind(|| changing_ring(seed, count)) {
                    eprintln!("changing n={count} VR_SIM_SEED={seed}");
                    std::panic::resume_unwind(panic);
                }
                // the walk of growth has the learners of that ring
                if count == DUAL {
                    continue;
                }
                if let Err(panic) = std::panic::catch_unwind(|| learners::walk(seed, count)) {
                    eprintln!("learners n={count} VR_SIM_SEED={seed}");
                    std::panic::resume_unwind(panic);
                }
            }
        }
        eprintln!("changing n={DUAL},3,5,7 first={start} count={len}");
    }

    #[test]
    fn range_0() {
        walks(0)
    }
    #[test]
    fn range_1() {
        walks(1)
    }
    #[test]
    fn range_2() {
        walks(2)
    }
    #[test]
    fn range_3() {
        walks(3)
    }
}

/// 5815: a node decides a change by its own vote, and the skip in the same batch goes by the new ring. 8167: the
/// skip below a new slot delivers a change after the admission of that slot
#[test]
fn fixed_red_seeds_of_changes() {
    changing_ring(5815, 3);
    changing_ring(8167, 5);
}

/// the word of a removed voter counted for a removal, and an own base file did not
#[test]
fn fixed_red_seeds_of_growth() {
    growth::walk(5096, 7);
    growth::walk(1536, DUAL);
    // an arbiter delivers and jumps in one step
    growth::walk(6771, 3);
    // a removal above an open slot of a lost master
    growth::walk(5843, 3);
    // a near arbiter that no log leads up to the head
    growth::walk(1455, DUAL);
    growth::walk(7779, 3);
    // a promotion beside a lost master
    growth::walk(6065, DUAL);
    // the origin of an answer is lost with the only log
    growth::walk(213, DUAL);
    growth::walk(293, 3);
    // of two lost masters only the second one can go first
    growth::walk(4339, 3);
    growth::walk(6699, 3);
    // the answer tells an arbiter of its own removal, and the ring still needs its vote
    growth::walk(8591, 3);
    // only a master that leaves can tell what the disk of another one has
    growth::walk(3803, 3);
    growth::walk(6299, 3);
    growth::walk(5048, 5);
    // a master stands longer than suspect_ms, and what it says of the full log is of the time before
    growth::walk(2005, 5);
    growth::walk(9989, 5);
}

// libtest schedules each range independently under the same thread limit as the named cases.
macro_rules! seed_ranges {
    ($nodes:expr, $parts:literal; $($name:ident = $index:literal),+) => {
        $(
            #[test]
            fn $name() {
                $crate::run_seeds($nodes, $parts, $index);
            }
        )+
    };
    ($nodes:expr, 4) => {
        seed_ranges!($nodes, 4; range_0 = 0, range_1 = 1, range_2 = 2, range_3 = 3);
    };
    ($nodes:expr, 8) => {
        seed_ranges!($nodes, 8; range_0 = 0, range_1 = 1, range_2 = 2, range_3 = 3,
            range_4 = 4, range_5 = 5, range_6 = 6, range_7 = 7);
    };
}

/// two masters and an arbiter
mod simulation_seeds_dual {
    seed_ranges!(crate::DUAL, 8);
}

mod simulation_seeds_three_nodes {
    seed_ranges!(3, 8);
}

mod simulation_seeds_five_nodes {
    seed_ranges!(5, 8);
}

mod simulation_seeds_seven_nodes {
    seed_ranges!(7, 4);
}

mod simulation_seeds_even_nodes {
    mod two_nodes {
        seed_ranges!(2, 4);
    }
    mod four_nodes {
        seed_ranges!(4, 4);
    }
    mod six_nodes {
        seed_ranges!(6, 4);
    }
}

/// entry e is chosen at slot 2 before any node delivers or durably decides slot 2,
/// then the whole cluster goes down. recovered cores that deliver a noop at slot 2 and e at slot
/// 3 pass i1 to i3; i4 must reject them
#[test]
fn i4_rejects_a_chosen_entry_redelivered_at_another_slot() {
    let mut sim = Sim::cluster(1, 3, |_| {});
    let id = EntryId {
        origin: 2,
        incarnation: 1,
        seq: 1,
    };
    sim.effect(
        2,
        Output::Chosen {
            id,
            slot: 2,
            early: false,
        },
    );
    sim.expect_redelivery();
    for node in 0..3 {
        for slot in 0..3 {
            let value = Value::Noop;
            sim.effect(
                node,
                Output::Deliver {
                    slot,
                    value,
                    early: false,
                },
            );
        }
        let value = Value::Entry(entry(id).into());
        sim.effect(
            node,
            Output::Deliver {
                slot: 3,
                value,
                early: false,
            },
        );
    }
    let error = sim
        .check_final()
        .expect_err("e moved from slot 2 to slot 3");
    assert!(
        error.starts_with("I4: node 0 delivered Noop at slot 2"),
        "{error}"
    );
}

#[test]
fn i4_compares_the_full_value_chosen_before_delivery() {
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    let replay = |db| {
        let mut sim = Sim::cluster(1, 3, |_| {});
        sim.effect(
            0,
            Output::Chosen {
                id,
                slot: 0,
                early: false,
            },
        );
        sim.expect_redelivery();
        let mut delivered = entry(id);
        delivered.db = db;
        for node in 0..3 {
            sim.effect(
                node,
                Output::Deliver {
                    slot: 0,
                    value: Value::Entry(delivered.clone().into()),
                    early: false,
                },
            );
        }
        sim.check_final()
    };
    let db = entry(id).db;
    assert_eq!(replay(db), Ok(()));
    let error = replay(db + 1).expect_err("replayed in a different database");
    assert!(error.starts_with("I4:"), "{error}");
}

/// over the history noop, noop, e a recovered core that delivers slots 0, 0, 2
/// repeats slot 0 and skips slot 1, yet its values line up with the history; i4 must reject it
#[test]
fn i4_rejects_a_recovered_core_that_skips_a_slot() {
    let mut sim = Sim::cluster(1, 3, |_| {});
    let id = EntryId {
        origin: 2,
        incarnation: 1,
        seq: 1,
    };
    let chosen = Value::Entry(entry(id).into());
    let history = [(0, Value::Noop), (1, Value::Noop), (2, chosen.clone())];
    sim.effect(
        2,
        Output::Chosen {
            id,
            slot: 2,
            early: false,
        },
    );
    for node in 0..3 {
        for (slot, value) in history.clone() {
            sim.effect(
                node,
                Output::Deliver {
                    slot,
                    value,
                    early: false,
                },
            );
        }
    }
    sim.expect_redelivery();
    let redeliver = |sim: &mut Sim, node: NodeId, slots: [u64; 3]| {
        sim.nodes[node as usize].fresh.clear();
        for (slot, (_, value)) in slots.into_iter().zip(history.clone()) {
            sim.effect(
                node,
                Output::Deliver {
                    slot,
                    value,
                    early: false,
                },
            );
        }
    };
    for node in 0..3 {
        redeliver(&mut sim, node, [0, 1, 2]);
    }
    assert_eq!(sim.check_final(), Ok(()));
    redeliver(&mut sim, 0, [0, 0, 2]);
    let error = sim.check_final().expect_err("slot 1 skipped");
    assert!(
        error.starts_with("I4: node 0 delivered slot 0 as its delivery 1"),
        "{error}"
    );
}

fn pairs(nodes: u8) -> impl Iterator<Item = (NodeId, NodeId)> {
    let nodes = NodeId::from(nodes);
    (0..nodes).flat_map(move |a| (a + 1..nodes).map(move |b| (a, b)))
}

/// each node has 72 open entries when the links come back after four seconds, and the queue of a link
/// holds 64. returns when all is settled
fn come_back(seed: u64, nodes: u8, ms_per_entry: u64, all: bool) -> u64 {
    let mut sim = Sim::cluster(seed, nodes, |c| {
        c.link_bytes = 64 * unit();
        // as the server sets it
        c.revoke_window = Some(u64::from(nodes));
    });
    sim.faults.max_delay = 3;
    sim.faults.fifo = true;
    sim.run_for(200);
    for (a, b) in pairs(nodes) {
        sim.cut_pair(a, b);
    }
    for i in 0..nodes as NodeId {
        for _ in 0..72 {
            sim.propose(i);
        }
    }
    sim.run_for(4_000);
    sim.links.budget = Some(64 * unit());
    for pair in pairs(nodes).filter(|pair| all || *pair == (0, 1)) {
        sim.links.ms_per_entry.insert(pair, ms_per_entry);
    }
    sim.clear_cut();
    for (a, b) in pairs(nodes) {
        sim.reset_link(a, b);
    }
    let settled = sim.quiesce(600_000);
    let what = format!("{nodes} nodes, seed {seed}, {ms_per_entry} ms, all {all}");
    assert_eq!(sim.links.closings, 0, "links got too much: {what}");
    let settled = settled.unwrap_or_else(|e| panic!("{what}: {e}"));
    let beat = sim.links.heartbeat_wait;
    println!("{what}: settled after {settled} ms, a heartbeat waited for {beat} ms");
    settled
}

/// a3: with 1 MiB for an entry, from 100 to 3 MiB in a second. before the limits a link closed, came up and
/// closed again for ever, or the ring sent the same values again and again
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_ring_with_more_open_entries_than_its_links_hold_comes_back() {
    for nodes in [3, 5] {
        for ms in [10, 40, 160, 320] {
            for seed in 0..3 {
                come_back(seed, nodes, ms, false);
                // about two times what the slowest of these runs needs
                let settled = come_back(seed, nodes, ms, true);
                assert!(settled <= 5_000 + 450 * ms, "{settled} ms at {ms}");
            }
        }
    }
}

/// a3: node 1 misses an old decision, and node 0, which it asks, sends it new values without an end. they
/// keep more than an eighth of the link busy, so an answer that only takes room when it finds some never goes
#[test]
fn an_old_decision_comes_through_a_stream_of_new_ones() {
    const MS: u64 = 10;
    const BUSY: usize = 12;
    let mut sim = Sim::cluster(1, 3, |c| {
        c.link_bytes = 64 * unit();
        c.revoke_window = Some(3);
    });
    sim.faults.max_delay = 3;
    sim.faults.fifo = true;
    sim.run_for(200);
    sim.links.budget = Some(64 * unit());
    sim.links.ms_per_entry.insert((0, 1), MS);
    // node 1 gets the votes of node 2 and no more, so it knows of node 0 alone that it is ahead
    sim.lost = Some(|from, to, msg| (from, to) == (2, 1) && !matches!(msg, Msg::Accepted { .. }));
    for _ in 0..BUSY {
        sim.propose(0);
    }
    // and then as many as the link carries
    let busy = |sim: &mut Sim| {
        if sim.now.is_multiple_of(MS) {
            sim.propose(0);
        }
    };
    sim.run_until(sim.now + 1_000, busy);
    assert!(sim.links.queued(0, 1) > 8 * unit());
    let id = sim.propose(2).expect("node 2 is up");
    let start = sim.now;
    let mut learned = None;
    sim.run_until(start + 10_000, |sim| {
        busy(sim);
        if learned.is_none() && sim.delivered_at.contains_key(&(1, id)) {
            learned = Some(sim.now - start);
        }
    });
    let learned = learned.expect("node 1 learns the decision");
    // three rounds until it asks, what waits then, one round, and the answer with what stays before it
    let beat = 50;
    let bound = 3 * beat + BUSY as u64 * MS + beat + 2 * 9 * MS + 10;
    assert!(learned <= bound, "{learned} ms, bound {bound}");
    assert!(
        sim.chosen.len() > 500,
        "the stream went on: {}",
        sim.chosen.len()
    );
}

/// a3: node 2 stops for good, and node 1 alone has the value of its last slot. node 0 needs the promise of
/// node 1 for it, and new values of node 1 keep more than an eighth of the link busy without an end. a promise
/// that only takes room when it finds some came when the window was full, after 56 s
#[test]
fn a_range_is_revoked_through_a_stream_of_new_values() {
    const MS: u64 = 10;
    const BUSY: usize = 12;
    let mut sim = Sim::cluster(1, 3, |c| {
        c.link_bytes = 64 * unit();
        c.revoke_window = Some(3);
    });
    sim.faults.max_delay = 3;
    sim.faults.fifo = true;
    sim.run_for(200);
    sim.links.budget = Some(64 * unit());
    sim.links.ms_per_entry.insert((0, 1), MS);
    let busy = |sim: &mut Sim| {
        for _ in sim.links.queued(1, 0) / unit()..BUSY {
            sim.propose(1);
        }
    };
    sim.run_until(sim.now + 1_000, busy);
    // the proposal reaches node 1 alone, and no vote for it leaves node 2
    sim.lost = Some(|from, to, msg| from == 2 && (to == 0 || matches!(msg, Msg::Accepted { .. })));
    let id = sim.propose(2).expect("node 2 is up");
    sim.run_until(sim.now + 5, busy);
    sim.crash(2, u64::MAX);
    let start = sim.now;
    let mut delivered = [None; 2];
    sim.run_until(start + 3_000, |sim| {
        busy(sim);
        for (node, at) in delivered.iter_mut().enumerate() {
            if at.is_none() && sim.delivered_at.contains_key(&(node as NodeId, id)) {
                *at = Some(sim.now - start);
            }
        }
    });
    // the suspicion and a round, what waits before the promise with a round, the accept, what waits before the
    // vote, and the decision
    let (suspect, beat, queue) = (500, 50, (BUSY as u64 + 1) * MS);
    let bound = suspect + beat + queue + beat + MS + queue + MS + 20;
    for (node, at) in delivered.into_iter().enumerate() {
        let at =
            at.unwrap_or_else(|| panic!("node {node} stands still at {}", sim.core(0).cursor()));
        assert!(at <= bound, "node {node}: {at} ms, bound {bound}");
    }
}

/// on such links a heartbeat waits behind values for longer than the lease, so the nodes suspect each
/// other all the time. the unit that lets it overtake them takes this mark away
#[test]
#[ignore = "a heartbeat waits behind values for longer than lease_ms. the unit after u7 lets it overtake them and switches this on"]
fn a_ring_on_very_slow_links_comes_back() {
    for nodes in [3, 5] {
        for seed in 0..3 {
            come_back(seed, nodes, 640, true);
        }
    }
}

fn seed_span(nodes: u8, budget: u64, after: Option<u64>) -> std::ops::Range<u64> {
    let divisor = if matches!(nodes, DUAL | 3 | 5) { 1 } else { 5 };
    let first = after.unwrap_or(0) / divisor;
    let end = if nodes == 7 && after.is_some() {
        budget
    } else {
        budget / divisor
    };
    assert!(first <= end, "VR_SIM_AFTER exceeds the seed budget");
    first..end
}

/// first seed and number of seeds; a replay can name even u64::MAX
fn seed_range(
    span: std::ops::Range<u64>,
    parts: u64,
    index: u64,
    replay: Option<u64>,
) -> (u64, u64) {
    if let Some(seed) = replay {
        return (seed, u64::from(index == 0));
    }
    let count = span.end - span.start;
    let width = count / parts;
    let remainder = count % parts;
    (
        span.start + index * width + index.min(remainder),
        width + u64::from(index < remainder),
    )
}

#[test]
fn seed_ranges_cover_each_budget_once() {
    for (nodes, parts, divisor) in [
        (2, 4, 5),
        (DUAL, 8, 1),
        (3, 8, 1),
        (4, 4, 5),
        (5, 8, 1),
        (6, 4, 5),
        (7, 4, 5),
    ] {
        let prefix = seed_span(nodes, 1000, None);
        let tail = seed_span(nodes, 10_000, Some(1000));
        assert_eq!(prefix.end, 1000 / divisor);
        assert_eq!(tail.start, prefix.end);
        assert_eq!(tail.end, if nodes % 2 == 0 { 2000 } else { 10_000 });
        for span in (0..50)
            .chain([500, 10_000, 50_000, 100_000, u64::MAX])
            .map(|budget| seed_span(nodes, budget, None))
            .chain([prefix, tail])
        {
            let count = span.end - span.start;
            let mut next = span.start;
            for i in 0..parts {
                let (start, len) = seed_range(span.clone(), parts, i, None);
                assert_eq!(start, next);
                assert!((count / parts..=count.div_ceil(parts)).contains(&len));
                next += len;
                assert_eq!(
                    seed_range(span.clone(), parts, i, Some(u64::MAX)),
                    (u64::MAX, u64::from(i == 0))
                );
            }
            assert_eq!(next, span.end);
        }
    }
}

fn selected_seeds(nodes: u8, parts: u64, index: u64) -> (u64, u64) {
    let replay = std::env::var("VR_SIM_SEED")
        .ok()
        .map(|s| s.parse().expect("VR_SIM_SEED"));
    let budget = std::env::var("VR_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_SEEDS);
    let after = std::env::var("VR_SIM_AFTER")
        .ok()
        .map(|s| s.parse().expect("VR_SIM_AFTER"));
    seed_range(seed_span(nodes, budget, after), parts, index, replay)
}

/// of the growth and promotion walks: a tenth of the prefix in `sim`, and all the others up to the budget in `seeds`
const GROWN_PREFIX: u64 = 10;

type Reached = std::collections::BTreeMap<&'static str, u64>;

/// the least count of an event for a dual ring and 3, 5 and 7 masters at the start: at least a tenth of what 10,000 walks
/// met. an event that falls to zero makes a walk blind
type Floors = [(&'static str, [u64; 4])];

/// what the ranges of each walk and size have reached until now
static REACHED: std::sync::Mutex<std::collections::BTreeMap<(&str, u8), Reached>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// the floors hold for the seeds of the slow stages, 9,000 or more, and the range that ends last judges them. no number
/// of walks may meet an end more often than `most` says
fn check_floors(name: &'static str, size: u8, range: &Reached, floors: &Floors, most: &Floors) {
    let mut reached = REACHED.lock().expect("no range panics here");
    let all = reached.entry((name, size)).or_default();
    for (what, times) in range {
        *all.entry(what).or_default() += times;
    }
    let all = all.clone();
    drop(reached);
    let count = |what| all.get(what).copied().unwrap_or(0);
    let at = [DUAL, 3, 5, 7].iter().position(|n| *n == size);
    let at = at.expect("a size of these walks");
    for (end, most) in most {
        let (walks, most) = (count(*end), most[at]);
        assert!(
            walks <= most,
            "{name} n={size}: {walks} walks: {end}, at most {most}"
        );
    }
    if count("walks") < 9_000 {
        return;
    }
    let low = floors
        .iter()
        .filter(|(what, least)| count(what) < least[at]);
    let low: Vec<_> = low
        .map(|(what, least)| (what, count(what), least[at]))
        .collect();
    assert!(
        low.is_empty(),
        "{name} n={size} reaches too little, (event, count, least): {low:?}"
    );
}

/// the ranges of a walk share the bounds on the walks that end shut, or without a repair
#[test]
fn the_ranges_of_a_walk_meet_a_bad_end_only_so_often_together() {
    let bounds = growth::MOST;
    for (end, bound) in bounds {
        let range = |size, walks| {
            let range = Reached::from([(end, walks)]);
            std::panic::catch_unwind(|| check_floors(end, size, &range, &[], &bounds)).is_ok()
        };
        for (size, most) in [DUAL, 3, 5, 7].into_iter().zip(bound) {
            assert!(range(size, most / 2) && range(size, most - most / 2));
            assert!(!range(size, 1));
        }
    }
}

fn walk_seeds(
    name: &'static str,
    size: u8,
    index: u64,
    walk: impl Fn(u64, u8) -> Reached,
    floors: &Floors,
    most: &Floors,
) {
    let read = |key| std::env::var(key).ok().map(|s| s.parse::<u64>().unwrap());
    let budget = read("VR_SIM_SEEDS").unwrap_or(DEFAULT_SEEDS);
    let span = match read("VR_SIM_AFTER") {
        Some(after) => after / GROWN_PREFIX..budget,
        None => 0..budget.div_ceil(GROWN_PREFIX),
    };
    let (first, count) = seed_range(span, 4, index, read("VR_SIM_SEED"));
    let mut all = Reached::new();
    for seed in (0..count).map(|offset| first + offset) {
        let seen = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| walk(seed, size)));
        let seen = seen.unwrap_or_else(|panic| {
            eprintln!("{name} n={size} VR_SIM_SEED={seed}");
            std::panic::resume_unwind(panic)
        });
        for (what, times) in seen {
            *all.entry(what).or_default() += times;
        }
    }
    eprintln!("{name} n={size} first={first} count={count}: {all:?}");
    check_floors(name, size, &all, floors, most);
}

fn run_seeds(nodes: u8, parts: u64, index: u64) {
    let (first, count) = selected_seeds(nodes, parts, index);
    if count == 0 {
        return;
    }
    let started = std::time::Instant::now();
    let mut total = Stats::default();
    for offset in 0..count {
        let seed = first + offset;
        let result = std::panic::catch_unwind(|| run_seed(seed, nodes));
        match result {
            Ok(Ok(s)) => {
                total.proposed += s.proposed;
                total.rejected += s.rejected;
                total.chosen += s.chosen;
                total.slots += s.slots;
                total.crashes += s.crashes;
                total.stops += s.stops;
                total.stalls += s.stalls;
                total.gone += s.gone;
                total.waits += s.waits;
                total.outages += s.outages;
                total.losses += s.losses;
                total.redelivery_checks += s.redelivery_checks;
                total.messages += s.messages;
                total.settle_ms = total.settle_ms.max(s.settle_ms);
                total.reproposals += s.reproposals;
                total.cuts += s.cuts;
                total.adopts += s.adopts;
                total.installs += s.installs;
                total.needs += s.needs;
                total.woken += s.woken;
                total.unknown += s.unknown;
                total.heartbeat_wait = total.heartbeat_wait.max(s.heartbeat_wait);
                for (k, v) in s.kinds {
                    *total.kinds.entry(k).or_default() += v;
                }
            }
            Ok(Err(e)) => {
                panic!("n={nodes} seed {seed} failed (reproduce with VR_SIM_SEED={seed}): {e}")
            }
            Err(p) => {
                eprintln!("n={nodes} seed {seed} panicked (reproduce with VR_SIM_SEED={seed})");
                std::panic::resume_unwind(p);
            }
        }
    }
    eprintln!(
        "n={nodes}: simulated {count} seeds starting at {first} in {:.1?}; totals {total:?} (settle_ms = max)",
        started.elapsed()
    );
}
