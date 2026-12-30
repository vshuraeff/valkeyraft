//! who starts a revocation (r6, r15) when links are cut: named schedules. `links.rs` walks the
//! graphs of links

mod common;

use common::{Faults, Sim};
use valkeyraft_proto::{EntryId, NodeId};

struct Ring {
    sim: Sim,
    /// the voters that write, and the time between two writes of one
    writers: Vec<NodeId>,
    every: u64,
    writes: Vec<(EntryId, u64)>,
}

/// what became of the writes of a time, and what the ring did meanwhile
#[derive(Debug)]
struct Seen {
    open: usize,
    latest: u64,
    prepares: u64,
    /// entries that got one more slot
    again: u64,
}

impl Ring {
    fn new(n: u8, way: impl Fn(NodeId, NodeId) -> u64, writers: &[NodeId], every: u64) -> Ring {
        let mut sim = Sim::cluster(7, n, |c| {
            // as the server has it: one period of the ring
            c.revoke_window = None;
            c.lead_override = Some(16_384);
        });
        sim.faults = Faults {
            min_delay: 1,
            max_delay: 1,
            fifo: true,
            ..Faults::default()
        };
        let n = NodeId::from(n);
        for (a, b) in (0..n).flat_map(|a| (0..n).map(move |b| (a, b))) {
            sim.slow.insert((a, b), way(a.min(b), a.max(b)) - 1);
        }
        Ring {
            sim,
            writers: writers.to_vec(),
            every,
            writes: Vec::new(),
        }
    }

    fn run(&mut self, ms: u64) {
        let Ring {
            sim,
            writers,
            every,
            writes,
        } = self;
        sim.run_until(sim.now + ms, |s| {
            if s.now.is_multiple_of(*every) {
                for &i in writers.iter() {
                    writes.extend(s.propose(i).map(|id| (id, s.now)));
                }
            }
        });
    }

    fn sent(&self, kind: &str) -> u64 {
        self.sim.kinds.get(kind).copied().unwrap_or(0)
    }

    fn prepares(&self) -> u64 {
        self.sent("prepare")
    }

    /// each voter hears each owner, since the first start on
    fn is_healthy(&self) {
        assert_eq!(self.prepares(), 0, "a healthy ring revokes nothing");
        assert_eq!(self.sent("decide"), 0, "and passes nothing on");
    }

    /// the ring writes for 3 s, then the links are cut. the writes of the voters `served` in the next `ms`, 3 s
    /// after them
    fn cut(&mut self, pairs: &[(NodeId, NodeId)], ms: u64, served: &[NodeId]) -> Seen {
        self.run(3000);
        self.is_healthy();
        for &(a, b) in pairs {
            self.sim.cut_pair(a, b);
        }
        let (from, prepares, again) = (self.sim.now, self.prepares(), self.sim.reproposals);
        self.run(ms + 3000);
        let (mut open, mut latest) = (0, 0);
        for (id, at) in &self.writes {
            if !(from..from + ms).contains(at) || !served.contains(&id.origin) {
                continue;
            }
            match self.sim.delivered_at.get(&(id.origin, *id)) {
                Some(end) => latest = latest.max(end - at),
                None => open += 1,
            }
        }
        let seen = Seen {
            open,
            latest,
            prepares: self.prepares() - prepares,
            again: self.sim.reproposals - again,
        };
        println!("{pairs:?} cut: {seen:?}");
        seen
    }

    /// a voter stops, as planned or by a crash. how long the writes of the others then wait, at most
    fn stop(&mut self, node: NodeId, planned: bool) -> u64 {
        self.run(1000);
        self.is_healthy();
        self.writers.retain(|i| *i != node);
        let from = self.sim.now;
        match planned {
            true => self.sim.stop(node, u64::MAX),
            false => self.sim.crash(node, u64::MAX),
        }
        self.run(2500);
        let after = |(id, at): &&(EntryId, u64)| *at >= from && id.origin != node;
        let ends = &self.sim.delivered_at;
        let took = self.writes.iter().filter(after);
        let took = took.filter(|(_, at)| *at < from + 1000);
        took.map(|(id, at)| ends[&(id.origin, *id)] - at)
            .max()
            .expect("writes")
    }

    /// the links come back, and each node has the same log
    fn heal(mut self) {
        self.sim.heal();
        self.sim.quiesce(60_000).expect("one log");
    }
}

/// the link 0-1 is cut, and 2 hears both. 0 and 1 are each the lowest id of their own view, and neither takes the
/// slots of the other one, because it chooses with 2. what each of them decides comes to the other one through 2, so
/// a write takes two ways there and back and a heartbeat at most
#[test]
fn an_owner_that_another_voter_hears_keeps_its_slots() {
    for far in [40, 150, 200] {
        let way = |_, b| if b == 2 { far } else { 10 };
        let mut ring = Ring::new(3, way, &[0, 1], 1000);
        let seen = ring.cut(&[(0, 1)], 20_000, &[0, 1]);
        assert_eq!(
            (seen.open, seen.prepares, seen.again),
            (0, 0, 0),
            "{seen:?}"
        );
        assert!(seen.latest <= 4 * far + 50, "{far} ms: {seen:?}");
        ring.heal();
    }
}

/// from its last word on an owner has suspect_ms, one that says that it leaves has none. the rest are the ways of the
/// messages: one more after a crash, for the word of the others that they do not hear it either
#[test]
fn a_stopped_owner_loses_its_slots_at_once() {
    for (n, way) in [(3, 1), (3, 40), (5, 40)] {
        let nodes: Vec<NodeId> = (0..NodeId::from(n)).collect();
        for (planned, most) in [(true, 6 * way), (false, 500 + 7 * way)] {
            let took = nodes.iter().map(|&node| {
                let mut ring = Ring::new(n, |_, _| way, &nodes, 20);
                ring.stop(node, planned)
            });
            let took: Vec<u64> = took.collect();
            println!("{n} voters, {way} ms, planned {planned}: {took:?}");
            assert!(took.iter().all(|t| *t <= most), "at most {most}");
        }
    }
}

/// 3 is heard by 0 alone, and two of four are no majority. so 0, which has the lowest id, decides the slots of 3
#[test]
fn an_owner_without_a_majority_holds_nobody_up() {
    for writers in [&[0, 1, 2, 3][..], &[0, 1, 2]] {
        let mut ring = Ring::new(4, |_, _| 5, writers, 50);
        let seen = ring.cut(&[(1, 3), (2, 3)], 8000, &[0, 1, 2]);
        assert_eq!(seen.open, 0, "{seen:?}");
        assert!(seen.latest < 1500, "{seen:?}");
        ring.heal();
    }
}
