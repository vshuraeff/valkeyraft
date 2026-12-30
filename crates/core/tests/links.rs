//! walks over cut and slow links on a ring of data voters, with the timers of the product. each walk prints its
//! numbers, and its bounds are what the core keeps today. safety is judged in every walk: at each step by the
//! ledger, and at the end by `Walk::judge`.
//! the stage seeds, which sets VR_SIM_AFTER, runs all graphs of five voters, more seeds and the high rates.
//! VR_SIM_SEED=<seed> runs one seed of `random_graph`

mod common;
#[path = "links/dual.rs"]
mod dual;

use std::collections::{BTreeMap, BTreeSet};

use common::ahead::{MODE, Mode};
use common::{DUAL, Faults, Rng, Sim, nodes};
use valkeyraft_core::{Ahead, CoreConfig, Msg};
use valkeyraft_proto::{EntryId, NodeId, Slot};

const LEAD: Slot = 16_384;

struct Walk {
    /// names a red walk
    what: String,
    sim: Sim,
    /// node, writes each second, and the part of a write that is left, in thousandths
    load: Vec<(NodeId, u64, u64)>,
    /// each write and when its client sent it. `Sim::proposed` has the time of its first slot, and a write can
    /// wait for that
    writes: Vec<(EntryId, u64)>,
    /// sender, owner and first slot of each revocation
    starts: BTreeSet<(NodeId, NodeId, Slot)>,
}

impl Drop for Walk {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("red at t={}: {}", self.sim.now, self.what);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Counts {
    prepares: u64,
    /// revocations of slots of another owner
    other: u64,
    /// and of own slots
    own: u64,
    /// entries that got one more slot
    again: u64,
    fetches: u64,
}

/// the writes of one node in a window of time, answered or not
#[derive(Debug, Default)]
struct Answers {
    sent: usize,
    refused: usize,
    open: usize,
    p50: u64,
    max: u64,
}

impl Walk {
    /// `way` is the time of a message on the link of a and b, a < b
    fn new(what: String, seed: u64, size: u8, way: impl Fn(NodeId, NodeId) -> u64) -> Walk {
        println!("== {what}");
        let mut sim = Sim::cluster(seed, size, |c| {
            // as the server has it: one period of the ring
            c.revoke_window = None;
            // the default, but set it switches on the oracles of the membership
            c.lead_override = Some(LEAD);
        });
        sim.faults = Faults {
            min_delay: 1,
            max_delay: 1,
            fifo: true,
            ..Faults::default()
        };
        for (a, b) in pairs(nodes(size)) {
            let extra = way(a, b) - sim.faults.min_delay;
            sim.slow.extend([((a, b), extra), ((b, a), extra)]);
        }
        sim.prepared = Some(Vec::new());
        Walk {
            what,
            sim,
            load: Vec::new(),
            writes: Vec::new(),
            starts: BTreeSet::new(),
        }
    }

    fn write(&mut self, node: NodeId) -> EntryId {
        let id = self.sim.propose(node).expect("node up");
        self.writes.push((id, self.sim.now));
        id
    }

    fn run(&mut self, ms: u64) {
        let Walk {
            sim, load, writes, ..
        } = self;
        sim.run_until(sim.now + ms, |s| {
            for (node, rate, left) in load.iter_mut() {
                *left += *rate * s.tick_every;
                while *left >= 1000 {
                    *left -= 1000;
                    writes.extend(s.propose(*node).map(|id| (id, s.now)));
                }
            }
        });
        let sent = std::mem::take(self.sim.prepared.as_mut().expect("switched on"));
        let starts = sent.iter().map(|p| (p.sender, p.owner, p.from));
        self.starts.extend(starts);
    }

    fn counts(&self) -> Counts {
        let kind = |k| self.sim.kinds.get(k).copied().unwrap_or(0);
        let own = self.starts.iter().filter(|(node, owner, _)| node == owner);
        let own = own.count() as u64;
        Counts {
            prepares: kind("prepare"),
            other: self.starts.len() as u64 - own,
            own,
            again: self.sim.reproposals,
            fetches: kind("fetch"),
        }
    }

    fn since(&self, old: Counts) -> Counts {
        let new = self.counts();
        Counts {
            prepares: new.prepares - old.prepares,
            other: new.other - old.other,
            own: new.own - old.own,
            again: new.again - old.again,
            fetches: new.fetches - old.fetches,
        }
    }

    /// what became of the writes that clients sent to the node in a time
    fn answers(&self, node: NodeId, time: std::ops::Range<u64>) -> Answers {
        let mut found = Answers::default();
        let mut took = Vec::new();
        let of_node = |(id, at): &&(EntryId, u64)| id.origin == node && time.contains(at);
        for (id, at) in self.writes.iter().filter(of_node) {
            found.sent += 1;
            if let Some(end) = self.sim.delivered_at.get(&(node, *id)) {
                took.push(end - at);
            } else if self.sim.rejected.contains(id) {
                found.refused += 1;
            } else {
                found.open += 1;
            }
        }
        took.sort_unstable();
        if let Some(max) = took.last() {
            (found.p50, found.max) = (took[(took.len() - 1) / 2], *max);
        }
        found
    }

    /// these nodes give way from here on. a setting comes with a start of the process
    fn give_way(&mut self, nodes: &[NodeId], set: Ahead) {
        for &i in nodes {
            self.sim.cfgs[usize::from(i)].ahead = Some(set);
            self.sim.power_loss(i, 1);
        }
    }

    /// the walk has compared what it names: these nodes have the setting and have claimed ahead, and no other one
    fn gave_way(&self, nodes: &[NodeId]) {
        let set = |i: &NodeId| self.sim.cfgs[usize::from(*i)].ahead.is_some();
        let set: Vec<NodeId> = (0..self.sim.n() as NodeId).filter(set).collect();
        assert_eq!(set, nodes, "the nodes with the setting");
        assert!(self.sim.claims.by.iter().eq(nodes), "those that claimed");
    }

    fn cursor(&self, i: NodeId) -> Slot {
        self.sim.core(i).cursor()
    }

    /// how far the node is behind the furthest one
    fn lag(&self, i: NodeId) -> Slot {
        let all = 0..self.sim.n() as NodeId;
        all.map(|j| self.cursor(j)).max().unwrap() - self.cursor(i)
    }

    /// all links and nodes come back: one value for each slot, and every answered write is on every node
    fn judge(mut self) {
        let answered = |id: &EntryId| self.sim.delivered_at.contains_key(&(id.origin, *id));
        let answered: Vec<EntryId> = self
            .writes
            .iter()
            .map(|(id, _)| *id)
            .filter(answered)
            .collect();
        self.sim.heal();
        if let Err(error) = self.sim.quiesce(60_000) {
            panic!("{error}");
        }
        for (i, node) in self.sim.nodes.iter().enumerate() {
            let lost = answered.iter().find(|id| !node.delivered_ids.contains(id));
            assert_eq!(lost, None, "an answered write is not on node {i}");
        }
    }
}

fn pairs(n: u8) -> impl Iterator<Item = (NodeId, NodeId)> {
    let n = NodeId::from(n);
    (0..n).flat_map(move |a| (a + 1..n).map(move |b| (a, b)))
}

/// the ways of the links 0-1, 0-2 and 1-2
fn three(ways: [u64; 3]) -> impl Fn(NodeId, NodeId) -> u64 {
    move |a, b| ways[usize::from(a + b - 1)]
}

/// whether the stage seeds runs, or the short one
fn long() -> bool {
    std::env::var_os("VR_SIM_AFTER").is_some()
}

// every graph of links

/// bit k of `links` is the k-th pair of voters
#[derive(Clone, Copy, Debug)]
struct Graph {
    n: u8,
    links: u32,
}

impl Graph {
    fn all(n: u8) -> impl Iterator<Item = Graph> {
        (0..1 << pairs(n).count()).map(move |links| Graph { n, links })
    }

    fn has(self, bit: usize) -> bool {
        self.links >> bit & 1 == 1
    }

    /// whom each voter hears, itself included
    fn hears(self) -> Vec<BTreeSet<NodeId>> {
        let mut hears: Vec<_> = (0..NodeId::from(self.n))
            .map(|i| BTreeSet::from([i]))
            .collect();
        for (_, (a, b)) in pairs(self.n).enumerate().filter(|(bit, _)| self.has(*bit)) {
            hears[usize::from(a)].insert(b);
            hears[usize::from(b)].insert(a);
        }
        hears
    }

    /// the connected voters: each one and those that it hears are a majority
    fn served(self) -> Vec<NodeId> {
        let hears = self.hears();
        let all = 0..NodeId::from(self.n);
        all.filter(|&i| hears[usize::from(i)].len() > usize::from(self.n / 2))
            .collect()
    }

    /// how long a write of a connected voter can wait, when `way` is the longest way of a link that is whole.
    /// an owner that nobody hears loses its slots after suspect_ms. one that a voter still hears says so itself:
    /// its lists have to show no majority for suspect_ms more. the rest is the time of the messages. every graph
    /// with equal links and 1,400 random ones needed at most 96 of 100 of the sum
    fn patience(self, way: u64, cfg: &CoreConfig) -> u64 {
        let (beat, suspect) = (cfg.heartbeat_ms, cfg.suspect_ms);
        let few = usize::from(self.n / 2);
        let lost = self.hears().into_iter().filter(|hears| hears.len() <= few);
        let silence = lost.map(|hears| match hears.len() {
            1 => suspect,
            _ => 2 * suspect + beat,
        });
        let others = u64::from(self.n) - 2;
        silence.max().unwrap_or(0) + others * (3 * beat + 6 * way)
    }

    /// all voters write, then the graph takes effect at one moment. r15: from then on a voter starts a revocation
    /// only when it is connected and the owner is not, and each connected voter answers all its writes. those of the
    /// first 8 s are judged after 12 s, and none may be refused after 2 s
    fn check(self, seed: Option<u64>) {
        let mut rng = Rng::new(seed.unwrap_or(0));
        // without a seed the walk of the old probe: equal links, and all write at the same moment
        let mut random = |or, n| seed.map_or(or, |_| 1 + rng.below(n));
        let ways: BTreeMap<_, _> = pairs(self.n).map(|pair| (pair, random(5, 40))).collect();
        let way = |a, b| ways[&(a, b)];
        let mut walk = Walk::new(format!("{self:?}, seed {seed:?}"), 7, self.n, way);
        walk.run(1500);
        let writers = 0..NodeId::from(self.n);
        walk.load = writers.map(|i| (i, 20, random(0, 999))).collect();
        walk.run(1500);
        for (_, (a, b)) in pairs(self.n).enumerate().filter(|(bit, _)| !self.has(*bit)) {
            walk.sim.cut_pair(a, b);
        }
        let from = walk.sim.now;
        walk.starts.clear();
        walk.run(12_000);
        let served = self.served();
        let mut starts = walk.starts.iter();
        let wrong = starts.find(|(i, owner, _)| !served.contains(i) || served.contains(owner));
        assert_eq!(wrong, None, "sender, owner and slot of a revocation");
        let (mut open, mut late) = (0, 0);
        for i in served {
            let judged = walk.answers(i, from..from + 8000);
            // it may refuse while the views follow the links
            open += judged.open + walk.answers(i, from + 2000..from + 12_000).refused;
            late = late.max(judged.max);
        }
        let whole = ways.iter().zip(0..).filter(|(_, bit)| self.has(*bit));
        let longest = whole.map(|((_, way), _)| *way).max().unwrap_or(0);
        let most = self.patience(longest, &walk.sim.cfgs[0]);
        println!("  open {open}, latest {late} ms, at most {most}");
        assert_eq!(open, 0, "writes of a connected voter without an answer");
        assert!(late <= most, "latest {late} ms, at most {most}");
        walk.judge();
    }
}

#[test]
fn every_graph_of_three_with_equal_links() {
    Graph::all(3).for_each(|graph| graph.check(None));
}

/// a graph with random ways, from 1 to 40 ms, and writers in random phases
fn random_graph(seed: u64) {
    let mut rng = Rng::new(!seed);
    let n = 3 + rng.below(3) as u8;
    let links = rng.below(1 << pairs(n).count()) as u32;
    Graph { n, links }.check(Some(seed));
}

/// a quarter of the graphs of four voters, and of those of five in the stage seeds. the stage sim has one of 64 of
/// them. then random ones
fn graphs(part: u32) {
    if let Ok(seed) = std::env::var("VR_SIM_SEED") {
        if part == 0 {
            random_graph(seed.parse().expect("VR_SIM_SEED"));
        }
        return;
    }
    let (step, seeds) = if long() { (4, 250) } else { (256, 8) };
    for (n, step) in [(4, 4), (5, step)] {
        let mine = Graph::all(n).filter(|g| g.links % step == part * step / 4);
        mine.for_each(|graph| graph.check(None));
    }
    // here only the owner sees a majority of the votes for its slots, and Fetch brings them. a relay of the slots of
    // others made such a ring half as fast as its writers
    if !long() {
        let links = [126, 221, 380, 483][part as usize];
        Graph { n: 5, links }.check(None);
    }
    (0..seeds).for_each(|k| random_graph(4 * k + u64::from(part)));
}

// one link is cut

/// the ways, the cut link, the writes of each node in a second, and the most that the core of today gives of
/// each of `MEASURES`: the walks repeat exactly, and the bounds leave a quarter of room
type Cut = (
    [u64; 3],
    Option<(NodeId, NodeId)>,
    [u64; 3],
    [u64; MEASURES.len()],
);

/// of the 20 s after the cut
const MEASURES: [&str; 5] = [
    "Prepares",
    "entries again",
    "largest lag at a second",
    "largest p50 of a window",
    "writes of the seconds 1 to 15 without an answer",
];

fn cut(row: &Cut) {
    cut_in(7, 3, row);
}

/// the seed of a dual ring names its arbiter
fn cut_in(seed: u64, size: u8, &(ways, pair, rates, most): &Cut) {
    let what = format!("ways {ways:?}, writes each second {rates:?}, cut {pair:?}");
    // the bounds are those of nodes that do not give way, in the stage seeds too
    MODE.set(Some(Mode::Off));
    let mut walk = Walk::new(what, seed, size, three(ways));
    walk.run(2000);
    walk.load = (0..3).zip(rates).map(|(i, rate)| (i, rate, 0)).collect();
    walk.run(4000);
    if let Some((a, b)) = pair {
        walk.sim.cut_pair(a, b);
    }
    let (from, old) = (walk.sim.now, walk.counts());
    let mut lags = Vec::new();
    for _ in 0..20 {
        walk.run(1000);
        lags.push((0..3).map(|i| walk.lag(i)).max().unwrap());
    }
    let counts = walk.since(old);
    println!("  {counts:?}\n  lag at each second {lags:?}");
    let (mut p50, mut open) = (0, 0);
    for i in (0..3).filter(|&i| rates[usize::from(i)] > 0) {
        for (start, end) in [(1000, 5000), (5000, 10_000), (10_000, 15_000)] {
            let found = walk.answers(i, from + start..from + end);
            println!("  writer {i}, {start} to {end} ms: {found:?}");
            p50 = p50.max(found.p50);
            open += found.open + found.refused;
        }
    }
    let lag = lags.into_iter().max().unwrap();
    let seen = [counts.prepares, counts.again, lag, p50, open as u64];
    println!("  {seen:?}");
    for ((what, seen), most) in MEASURES.iter().zip(seen).zip(most) {
        assert!(seen <= most, "{what}: {seen}, at most {most}");
    }
    walk.gave_way(&[]);
    walk.judge();
}

const AB: Option<(NodeId, NodeId)> = Some((0, 1));
const AC: Option<(NodeId, NodeId)> = Some((0, 2));
const BC: Option<(NodeId, NodeId)> = Some((1, 2));

// behind one cut link nobody revokes, because each voter is connected. the third voter passes the decisions of the two
// ends of the cut on to each other (docs/decisions.md, r6, relay)

/// the voter that hears both ends of the cut has the highest id, the one between them, and the lowest. in the
/// last two rows a writer loses the third voter
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn cut_links_at_low_rates() {
    let rows: [Cut; 5] = [
        ([10, 40, 40], AB, [50, 50, 0], [0, 0, 8, 100, 0]),
        ([40, 10, 40], AC, [50, 0, 50], [0, 0, 8, 100, 0]),
        ([40, 40, 10], BC, [0, 50, 50], [0, 0, 8, 100, 0]),
        // the writer at the cut needs the claim of the far voter for the slots below its write. the write goes there
        // over the third one, and the claim back: 10 + 40 + 40 + 10 ms. it is 80 without a cut
        ([10, 40, 40], AC, [50, 50, 0], [0, 0, 7, 100, 0]),
        ([10, 40, 40], BC, [50, 50, 0], [0, 0, 7, 100, 0]),
    ];
    rows.iter().for_each(cut);
}

/// both ends of a cut link write, and the third voter passes their words on. the slots of the other end below a claim
/// ahead wait for that end, so a node that gives way alone waits for the whole way to it and back. when both do, the
/// claims of the other end are there. an end is behind the third voter by one way, with the setting and without it: the
/// claims only make it more slots
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_cut_link_makes_a_node_that_gives_way_wait_for_the_other_end() {
    const SET: Ahead = Ahead {
        span_ms: 200,
        budget_per_s: 512,
    };
    // the arbiter of a dual ring is node 0 here
    let rows = [
        (3, [10, 20, 60], [0, 1]),
        (3, [10, 40, 40], [0, 1]),
        (DUAL, [20, 60, 10], [1, 2]),
    ];
    for (size, ways, [a, b]) in rows {
        let third = 3 - a - b;
        let way = three(ways);
        let [near, far] = [a, b].map(|i| way(i.min(third), i.max(third)));
        let mut without = [0; 2];
        for gives in [&[] as &[NodeId], &[a], &[b], &[a, b]] {
            let what = format!("size {size}, ways {ways:?}, {gives:?} give way");
            let mut walk = Walk::new(what, 0, size, three(ways));
            walk.give_way(gives, SET);
            walk.run(2000);
            walk.load = vec![(a, 50, 0), (b, 50, 0)];
            walk.run(2000);
            walk.sim.cut_pair(a, b);
            walk.run(1000);
            let (from, first) = (walk.sim.now, walk.cursor(third));
            let mut lag = 0;
            for _ in 0..50 {
                walk.run(100);
                lag = lag.max(walk.lag(a)).max(walk.lag(b));
            }
            let slots = walk.cursor(third) - first;
            let took = [a, b].map(|i| {
                let found = walk.answers(i, from..walk.sim.now - 1000);
                assert_eq!((found.open, found.refused), (0, 0), "node {i}");
                found.max
            });
            println!("  {took:?} ms, {lag} slots behind, {slots} slots in 5 s");
            if gives.is_empty() {
                without = took;
            }
            for (i, (took, without)) in [a, b].into_iter().zip(took.into_iter().zip(without)) {
                let most = if gives == [i] {
                    2 * (near + far)
                } else {
                    without
                };
                assert!(took <= most + 10, "node {i}: {took} ms, at most {most}");
                assert!(gives != [i] || took >= most, "node {i}: {took} ms");
            }
            let most = near.max(far) * slots / 5000 + 1;
            assert!(lag <= most, "{lag} slots behind, at most {most}");
            walk.gave_way(gives);
            walk.judge();
        }
    }
}

/// one write each second, so the bounds have no room
#[test]
fn a_far_voter() {
    let rows: [Cut; 5] = [
        ([10, 150, 150], None, [1, 0, 0], [0, 0, 0, 300, 0]),
        ([10, 200, 200], None, [1, 0, 0], [0, 0, 0, 400, 0]),
        // the write and the claim of the node behind the cut go over the third voter: two round trips
        ([10, 150, 150], AB, [1, 0, 0], [0, 0, 0, 600, 0]),
        ([150, 150, 10], BC, [0, 1, 0], [0, 0, 0, 600, 0]),
        ([10, 200, 200], AB, [1, 0, 0], [0, 0, 0, 800, 0]),
    ];
    rows.iter().for_each(cut);
}

fn cut_links_at_high_rates(rows: [Cut; 2]) {
    if long() {
        rows.iter().for_each(cut);
    } else {
        println!("runs in the stage seeds only");
    }
}

/// the name brings them into the stage seeds
mod simulation_seeds_links {
    use super::*;

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn graphs_0() {
        graphs(0);
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn graphs_1() {
        graphs(1);
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn graphs_2() {
        graphs(2);
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn graphs_3() {
        graphs(3);
    }

    // without the relay the masters of the first test have a lag of 16,384 slots and wait 9,165 ms

    #[test]
    fn both_write_much() {
        cut_links_at_high_rates([
            ([10, 40, 40], AB, [4000, 4000, 0], [0, 0, 600, 100, 0]),
            ([40, 40, 10], BC, [0, 4000, 4000], [0, 0, 600, 100, 0]),
        ]);
    }

    #[test]
    fn one_writes_much() {
        cut_links_at_high_rates([
            ([10, 40, 10], AB, [50, 5000, 0], [0, 0, 750, 125, 0]),
            ([40, 10, 10], BC, [0, 50, 5000], [0, 0, 750, 125, 0]),
        ]);
    }
}
// no fault

/// the rows of the old probe `c2_healthy_idle`: its eight are these five without the switches of that core.
/// nodes 0 and 1 stop writing for 2 s, and the second one begins again `off` ms after the first
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn pauses_start_no_revocation() {
    let (near, across) = ([10, 40, 40], [40, 10, 40]);
    for (ways, off) in [
        (near, 0),
        (near, 10),
        (across, 0),
        (across, 10),
        (across, 30),
    ] {
        let what = format!("pauses, ways {ways:?}, the second writer {off} ms later");
        let mut walk = Walk::new(what, 7, 3, three(ways));
        walk.run(3000);
        let old = walk.counts();
        let mut order = [Vec::new(), Vec::new()];
        for _ in 0..100 {
            // a phase that moves against the heartbeat
            walk.run(2007);
            order[0].extend([walk.write(0), walk.write(0)]);
            walk.run(off);
            order[1].extend([walk.write(1), walk.write(1)]);
            walk.run(300);
            // the last entry before a pause is one of node 0, so the cursor stands at a slot of node 1
            order[0].push(walk.write(0));
        }
        walk.run(2000);
        let entries = walk.sim.ledger.entries();
        let slots: BTreeMap<EntryId, Slot> = entries.map(|(slot, e)| (e.id, slot)).collect();
        for ids in &order {
            assert!(
                ids.is_sorted_by_key(|id| slots[id]),
                "the order of one origin"
            );
        }
        let counts = walk.since(old);
        let late = [0, 1].map(|i| walk.answers(i, 0..u64::MAX).max);
        println!("  {counts:?}, latest {late:?} ms");
        assert_eq!((counts.prepares, counts.again), (0, 0));
        assert!(late.iter().all(|ms| *ms <= 80), "{late:?}");
        walk.judge();
    }
}

#[test]
fn an_idle_ring_with_a_dead_owner_decides_nothing() {
    for dead in 0..3 {
        let mut walk = Walk::new(format!("idle, node {dead} is dead"), 7, 3, |_, _| 1);
        walk.run(500);
        for i in (0..3).cycle().take(60) {
            walk.write(i);
        }
        walk.run(1000);
        walk.sim.crash(dead, u64::MAX);
        walk.run(200);
        for _ in 0..5 {
            walk.write((dead + 1) % 3);
        }
        walk.run(5000);
        let slots = |walk: &Walk| walk.sim.ledger.decided.len();
        let (old, before) = (walk.counts(), slots(&walk));
        walk.run(60_000);
        println!(
            "  {before} slots, then {}, {:?}",
            slots(&walk),
            walk.since(old)
        );
        assert_eq!((walk.since(old).prepares, slots(&walk)), (0, before));
        walk.judge();
    }
}

// many slots of a lost voter at once

/// three nodes, 30 ms apart. node 1 is lost, and node 0 writes so many entries before anybody knows it
fn writes_before_the_loss_is_known(count: usize) -> Walk {
    let mut walk = Walk::new(format!("{count} writes"), 7, 3, |_, _| 30);
    walk.run(1000);
    walk.sim.power_loss(1, u64::MAX);
    walk.run(400);
    for _ in 0..count {
        walk.write(0);
    }
    walk
}

/// r6: one range for each of them, all at once. below the first write lies no slot of node 1, and below the second one
/// a single slot
#[test]
fn many_slots_of_a_lost_voter_take_as_long_as_one() {
    let took = |count| {
        let mut walk = writes_before_the_loss_is_known(count);
        let from = walk.sim.now;
        walk.run(2000);
        let found = walk.answers(0, from..from + 1);
        println!("  {found:?}, {:?}", walk.counts());
        assert_eq!((found.sent, found.open, found.refused), (count, 0, 0));
        walk.judge();
        found.max
    };
    let one = took(2);
    for count in [10, 100, 250] {
        assert_eq!(took(count), one, "{count} writes");
    }
}

/// r17: each write of node 2 passes the slots of so many periods as the other one writes in the span, those of the lost
/// voter too. the last of them is asked for with the first one, so a long jump takes six ways as a short one does
#[test]
fn a_long_claim_beside_a_lost_voter_costs_no_more_than_a_short_one() {
    for span_ms in [200, 2_000] {
        let what = format!("claims over {span_ms} ms");
        let mut walk = Walk::new(what, 7, 3, |_, _| 30);
        let set = Ahead {
            span_ms,
            budget_per_s: 65_536,
        };
        walk.give_way(&[2], set);
        walk.run(1000);
        walk.load = vec![(0, 100, 0), (1, 100, 300), (2, 5, 700)];
        walk.run(3000);
        walk.sim.power_loss(1, u64::MAX);
        walk.run(2000);
        let (from, tick) = (walk.sim.now, walk.sim.tick_every);
        let passed = |walk: &Walk| {
            walk.sim
                .core(2)
                .claims_ahead()
                .expect("it gives way")
                .passed
        };
        let mut jumps = Vec::new();
        while walk.sim.now < from + 3000 {
            let before = passed(&walk);
            walk.run(tick);
            jumps.push(passed(&walk) - before);
        }
        jumps.retain(|slots| *slots > 0);
        walk.run(1000);
        let found = walk.answers(2, from..from + 3000);
        println!("  {found:?}, jumps {jumps:?}");
        // the other one writes each 10 ms, and a jump counts one period less
        // and all ranges of a jump fit into one call
        let right = 3 * (span_ms / 10 - 1)..=3 * 256;
        assert!(
            jumps.len() == 15 && jumps.iter().all(|slots| right.contains(slots)),
            "{jumps:?}"
        );
        assert_eq!((found.sent, found.open, found.refused), (15, 0, 0));
        assert!(found.max <= 6 * 30 + walk.sim.tick_every, "{found:?}");
        walk.gave_way(&[2]);
        walk.judge();
    }
}

/// it hears of the ranges when each is open and none is decided. what it writes then lies above them, and when it is
/// back nobody asks for its slots
#[test]
fn a_voter_comes_back_in_the_middle_of_a_burst() {
    let mut walk = writes_before_the_loss_is_known(250);
    let kind = |walk: &Walk, k| walk.sim.kinds.get(k).copied().unwrap_or(0);
    while kind(&walk, "prepare") == 0 {
        walk.run(1);
    }
    walk.run(20);
    assert!(walk.starts.len() >= 250 && kind(&walk, "decide") == 0);
    walk.sim.restart(1);
    let from = walk.sim.now;
    walk.load = vec![(0, 50, 0), (1, 50, 0), (2, 50, 0)];
    walk.run(3000);
    let back = walk.counts();
    walk.run(3000);
    assert_eq!(walk.since(back).prepares, 0);
    for i in 0..3 {
        let found = walk.answers(i, from + 1000..from + 5000);
        println!("  node {i}: {found:?}");
        assert_eq!((found.sent, found.open, found.refused), (200, 0, 0));
        assert_eq!(walk.answers(i, 0..from + 5000).open, 0);
    }
    walk.judge();
}

/// the last entries of node 1 are chosen, by its own accept and that of node 2, and nobody left knows it: its votes are
/// lost. node 0 asks for these slots and for all behind them at once, and hears of the entries by the promises
#[test]
fn a_burst_keeps_the_last_entries_of_a_lost_voter() {
    let mut walk = Walk::new("entries on one node".into(), 7, 3, |_, _| 30);
    walk.run(1000);
    walk.sim.cut_pair(0, 1);
    walk.sim.lost = Some(|from, _, msg| from == 1 && matches!(msg, Msg::Accepted { .. }));
    let last: Vec<EntryId> = (0..20).map(|_| walk.write(1)).collect();
    walk.run(40);
    walk.sim.power_loss(1, u64::MAX);
    for _ in 0..100 {
        walk.write(0);
    }
    walk.run(3000);
    for i in [0, 2] {
        let has = &walk.sim.nodes[i].delivered_ids;
        assert!(last.iter().all(|id| has.contains(id)), "node {i}");
    }
    walk.judge();
}

/// nodes 0 and 1 do not hear each other, so each of them has the duty. their ballots meet at the other two
#[test]
fn two_voters_ask_for_the_slots_of_a_third_at_the_same_time() {
    let mut walk = Walk::new("two bursts".into(), 7, 5, |_, _| 30);
    walk.run(1000);
    walk.sim.power_loss(4, u64::MAX);
    walk.sim.cut_pair(0, 1);
    walk.run(400);
    let from = walk.sim.now;
    for i in [0, 1].repeat(125) {
        walk.write(i);
    }
    walk.run(8000);
    for i in [0, 1] {
        let asked = walk
            .starts
            .iter()
            .filter(|(by, of, _)| (*by, *of) == (i, 4));
        let (asked, found) = (asked.count(), walk.answers(i, from..from + 1));
        println!("  node {i} asks for {asked} ranges, {found:?}");
        assert!(asked >= 125, "node {i} asks for {asked} ranges");
        assert_eq!((found.sent, found.open, found.refused), (125, 0, 0));
    }
    walk.judge();
}

// a base above the cursor of a receiver

/// node 1 hears nobody for a while. meanwhile the nodes of `bases` cut their logs above its cursor, and then it
/// hears the nodes of `back` again. nothing below such a base is passed on to it
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_base_above_the_cursor_of_a_receiver() {
    let sets: [&[NodeId]; 3] = [&[0], &[2], &[0, 2]];
    let rows = sets
        .iter()
        .flat_map(|bases| sets.map(|back| (200, *bases, back)));
    // the last one is more than LEAD behind
    for (rate, bases, back) in rows.chain([(3000, sets[2], sets[2])]) {
        let what = format!("{rate} writes each second, bases of {bases:?}, node 1 hears {back:?}");
        let mut walk = Walk::new(what, 7, 3, three([40, 10, 40]));
        walk.run(2000);
        walk.load = vec![(0, rate, 0), (1, 50, 0)];
        walk.run(500);
        walk.sim.partition(&[1]);
        walk.run(2000);
        for &i in bases {
            walk.sim.cut_log(i, walk.sim.applied(i));
            assert!(walk.sim.core(i).base() > walk.cursor(1));
        }
        let (behind, head) = (walk.lag(1), walk.cursor(0));
        for &i in back {
            walk.sim
                .cut
                .retain(|link| *link != (i, 1) && *link != (1, i));
            walk.sim.reset_link(i, 1);
        }
        let (from, old) = (walk.sim.now, walk.counts());
        while walk.cursor(1) < head {
            walk.run(10);
            assert!(walk.sim.now < from + 1500, "node 1 stays below {head}");
        }
        let took = walk.sim.now - from;
        walk.run(2000);
        println!(
            "  {behind} slots behind, passed after {took} ms, {} installs, at the end {} behind, {:?}",
            walk.sim.installs,
            walk.lag(1),
            walk.since(old)
        );
        let by_file = back.iter().all(|i| bases.contains(i));
        assert_eq!(walk.sim.installs, u64::from(by_file));
        walk.judge();
    }
}

/// a node 200 ms away hears two of the four others, so it learns the slots of the rest by its questions alone, one for
/// each round trip. four nodes give way, and a write of each jumps over a long claim. the noops there take no question
/// of their own, so the node stays as near as one answer reaches
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_node_that_lives_on_questions_follows_long_claims() {
    let way = |a, _| if a == 0 { 200 } else { 10 };
    let mut walk = Walk::new("four of five give way".into(), 7, 5, way);
    let givers = [0, 2, 3, 4];
    let set = Ahead {
        span_ms: 400,
        budget_per_s: 512,
    };
    walk.give_way(&givers, set);
    walk.run(2000);
    walk.load = (0..5).map(|i| (i, 20, 190 * u64::from(i))).collect();
    walk.run(2000);
    walk.sim.cut_pair(0, 3);
    walk.sim.cut_pair(0, 4);
    let start = walk.cursor(1);
    walk.run(10_000);
    let (slots, lag) = (walk.cursor(1) - start, walk.lag(0));
    println!("  {slots} slots, {lag} behind");
    assert!(
        slots > 10 * 512 * 5 / 2,
        "more than its questions carried when a noop was one of 512"
    );
    assert!(lag <= 4096, "{lag} behind");
    walk.gave_way(&givers);
    walk.judge();
}
