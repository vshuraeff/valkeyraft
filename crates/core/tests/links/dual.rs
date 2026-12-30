//! two masters and an arbiter. a link is cut or whole for both ends, as r6 takes it: a link that works in one direction
//! only is closed by its silent end after two leases, and until then the walks judge safety alone

use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;
use valkeyraft_core::config::ConfigState;
use valkeyraft_core::{Ballot, Core, Msg, Output, WalRecord};
use valkeyraft_proto::{Kind, Op, Value};

/// bit 2k of `open` is the k-th pair of nodes, from the lower to the higher one, and bit 2k + 1 the way back
#[derive(Clone, Copy, Debug)]
struct Links {
    arbiter: NodeId,
    open: u32,
}

impl Links {
    fn blocked(self) -> impl Iterator<Item = (NodeId, NodeId)> {
        let ways = pairs(3).flat_map(|(a, b)| [(a, b), (b, a)]);
        let ways = ways
            .enumerate()
            .filter(move |(k, _)| self.open >> k & 1 == 0);
        ways.map(|(_, way)| way)
    }

    fn whole(self) -> Graph {
        let whole = |k: &u32| self.open >> (2 * k) & 3 == 3;
        let links = (0..3).filter(whole).map(|k| 1 << k).sum();
        Graph { n: 3, links }
    }

    /// both masters write, then these ways block. when each half link is closed, r6 and r15 hold: a connected master
    /// answers every write that it did not refuse, also those of the time before, and a voter revokes only when it is
    /// connected and the owner is a master that is not
    fn check(self, seed: Option<u64>) {
        let mut rng = Rng::new(seed.unwrap_or(0));
        let mut random = |or, n| seed.map_or(or, |_| 1 + rng.below(n));
        let ways = [(); 3].map(|_| random(5, 40));
        let what = format!("{self:?}, ways {ways:?}, seed {seed:?}");
        let mut walk = Walk::new(what, self.arbiter.into(), DUAL, three(ways));
        walk.run(1500);
        let masters = (0..3).filter(|i| *i != self.arbiter);
        walk.load = masters.clone().map(|i| (i, 20, random(0, 999))).collect();
        walk.run(1500);
        walk.sim.cut.extend(self.blocked());
        let whole = self.whole();
        let is_half = |k: &usize| [1, 2].contains(&(self.open >> (2 * k) & 3));
        let half: Vec<_> = pairs(3).enumerate().filter(|(k, _)| is_half(k)).collect();
        if !half.is_empty() {
            walk.run(2 * walk.sim.cfgs[0].lease_ms);
            for (_, (a, b)) in half {
                walk.sim.cut_pair(a, b);
                walk.sim.reset_link(a, b);
            }
        }
        let closed = walk.sim.now;
        // those of the time before go on
        let old = std::mem::take(&mut walk.starts);
        let served = whole.served();
        let mut apart = 0;
        while walk.sim.now < closed + 12_000 {
            // no step of the writers
            walk.run(97);
            if walk.sim.now > closed + 2000 {
                apart = apart.max(served.iter().map(|i| walk.lag(*i)).max().unwrap_or(0));
            }
        }
        let lost = |i: &NodeId| *i != self.arbiter && !served.contains(i);
        // an owner settles its own slots as before
        let mut starts = walk
            .starts
            .difference(&old)
            .filter(|(i, owner, _)| i != owner);
        let wrong = starts.find(|(i, owner, _)| !served.contains(i) || !lost(owner));
        assert_eq!(wrong, None, "sender, owner and slot of a revocation");
        let (mut open, mut refused, mut late, mut calm) = (0, 0, 0, 0);
        for i in masters.clone().filter(|i| served.contains(i)) {
            let judged = walk.answers(i, closed..closed + 8000);
            let after = walk.answers(i, closed + 1000..closed + 8000);
            // a write of the time before the cut can wait for the other end of it
            open += judged.open + walk.answers(i, 0..closed).open;
            refused += walk.answers(i, 0..closed + 2000).refused;
            open += walk.answers(i, closed + 2000..closed + 12_000).refused;
            (late, calm) = (late.max(judged.max), calm.max(after.max));
        }
        let longest = (0..3).filter(|k| whole.has(*k)).map(|k| ways[k]).max();
        let longest = longest.unwrap_or(0);
        // as `Graph::patience`, but nobody waits for an arbiter
        let silence = if masters.clone().any(|i| lost(&i)) {
            walk.sim.cfgs[0].suspect_ms
        } else {
            0
        };
        let most = silence + 150 + 6 * longest;
        println!("  open {open}, latest {late} ms of {most}, then {calm} ms, {apart} slots apart");
        println!("  {refused} refused until 2 s after the close");
        assert_eq!(open, 0, "writes of a connected master without an answer");
        assert!(late <= most, "latest {late} ms, at most {most}");
        // the arbiter passes a write on, and the claim of the other master comes back the same way. for the slots of a
        // lost master it is a revocation, two round trips. so four ways, and a heartbeat at most
        // above a claim ahead it is two ways more: `a_jump_beside_a_lost_master_takes_two_ways_more`
        let claim = walk.sim.claims.longest;
        let hops = if claim > 0 { 6 } else { 4 };
        let far = hops * longest + 50;
        assert!(calm <= far, "then {calm} ms, at most {far}");
        // in that time the two masters write 40 entries a second, each in the next slot or above one claim ahead
        let most = (1 + 40 * far / 1000) * (1 + claim);
        assert!(apart <= most, "{apart} slots apart, at most {most}");
        walk.judge();
    }
}

/// each graph of the links, in one direction too, with the arbiter as the lowest and as the highest id
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn every_graph_of_two_masters_and_an_arbiter() {
    for (arbiter, open) in [0, 2].iter().flat_map(|a| (0..64).map(|open| (*a, open))) {
        Links { arbiter, open }.check(None);
    }
}

/// the arbiter settles the slots of a lost master one period ahead of the highest slot, so a write of the other one finds
/// them settled or on their way, four ways at most. a write above a claim ahead lies past them. only its proposal lets
/// the arbiter ask: one way there, two round trips, and one way back
#[test]
fn a_jump_beside_a_lost_master_takes_two_ways_more() {
    const FAR: u64 = 30;
    for gives in [false, true] {
        let what = format!("gives way: {gives}");
        let mut walk = Walk::new(what, 0, DUAL, three([FAR; 3]));
        let givers: &[NodeId] = if gives { &[2] } else { &[] };
        let set = Ahead {
            span_ms: 200,
            budget_per_s: 512,
        };
        walk.give_way(givers, set);
        walk.run(1000);
        walk.sim.power_loss(1, u64::MAX);
        walk.run(2000);
        let start = walk.sim.now;
        walk.load = vec![(2, 20, 0)];
        walk.run(5000);
        let found = walk.answers(2, start..walk.sim.now - 1000);
        println!("  {found:?}");
        assert_eq!((found.open, found.refused), (0, 0));
        // less than one way more is the clock of the nodes
        let ways = found.max / FAR;
        let right = if gives { 5..=6 } else { 2..=4 };
        assert!(right.contains(&ways), "{found:?}, {ways} ways");
        walk.gave_way(givers);
    }
}

/// the places of the arbiter
const LAST: u64 = 2;
const FIRST: u64 = 0;

/// the ways and the rates of the masters are those of the ring of three, and the bounds leave a quarter of room, as there.
/// between the masters: a write needs one vote, that of the arbiter 40 ms away. between a master and the arbiter: the
/// other master is 10 ms away, and it passes the slots on to the arbiter
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn one_cut_link_of_a_dual_ring() {
    for (arbiter, row) in [
        (LAST, ([10, 40, 40], AB, [50, 50, 0], [0, 0, 5, 100, 0])),
        (FIRST, ([40, 40, 10], BC, [0, 50, 50], [0, 0, 5, 100, 0])),
        (LAST, ([10, 40, 40], AC, [50, 50, 0], [0, 0, 5, 25, 0])),
        (FIRST, ([40, 40, 10], AB, [0, 50, 50], [0, 0, 5, 25, 0])),
    ] {
        cut_in(arbiter, DUAL, &row);
    }
}

/// each node knows many slots of this master. then `to` hears one message more
fn after_writes(arbiter: NodeId, to: NodeId) -> (Walk, NodeId) {
    let what = format!("arbiter {arbiter}, node {to} hears it");
    let mut walk = Walk::new(what, arbiter.into(), DUAL, three([5; 3]));
    let master = (arbiter + 1) % 3;
    walk.run(500);
    walk.load = vec![(master, 100, 0)];
    walk.run(1000);
    walk.load.clear();
    walk.run(500);
    (walk, master)
}

/// a voter has nothing to say of a slot below its base, and a promise without the value would let another one be chosen.
/// nor does it promise for a ring that its table does not have there. the last question shows that nothing else
/// keeps it from a promise: it is born, the ballot is high and the link has room
#[test]
fn no_promise_below_the_base_and_none_for_another_ring() {
    for (arbiter, to) in (0..3).flat_map(|a| (0..3).map(move |to| (a, to))) {
        let (mut walk, master) = after_writes(arbiter, to);
        if to == arbiter {
            walk.sim.take_base(to);
        } else {
            walk.sim.cut_log(to, walk.sim.applied(to));
        }
        let (base, ring) = (walk.sim.core(to).base(), walk.sim.core(to).table().0.ring);
        let old = walk.sim.ledger.entries().map(|(slot, _)| slot);
        let old = old.filter(|slot| *slot < base).last().expect("a cut log");
        let mut slots = walk.cursor(to)..;
        let open = slots.find(|slot| walk.sim.ledger.owner(*slot) == master);
        let open = open.expect("a slot of the master");
        let (now, from) = (walk.sim.now, (to + 1) % 3);
        let core = walk.sim.nodes[usize::from(to)].core.as_mut().expect("up");
        core.drain();
        let mut ask = |slot, ring| {
            let prepare = Msg::Prepare {
                ballot: Ballot {
                    round: 9,
                    node: from,
                },
                owner: master,
                from: slot,
                to: slot + 1,
                ring,
            };
            core.on_message(now, from, prepare);
            core.drain()
        };
        // in the log, and in a reply
        let promises = |out: &[Output]| {
            let kept = |o: &Output| matches!(o, Output::Persist(WalRecord::Promise { .. }));
            let sent = |o: &Output| {
                matches!(
                    o,
                    Output::Send {
                        msg: Msg::Promise { .. },
                        ..
                    }
                )
            };
            (out.iter().any(kept), out.iter().any(sent))
        };
        let below = ask(old, ring);
        assert_eq!(
            promises(&below),
            (false, false),
            "{old} below {base}: {below:?}"
        );
        let says = |o: &Output| match o {
            Output::Send {
                to,
                msg: Msg::Compacted { base: at },
                ..
            } => (*to, *at) == (from, base),
            _ => false,
        };
        assert!(below.iter().any(says), "{old} below {base}: {below:?}");
        let other = ask(open, ring + 1);
        assert_eq!(promises(&other), (false, false), "{open}: {other:?}");
        let right = ask(open, ring);
        assert_eq!(promises(&right), (true, true), "{open}: {right:?}");
    }
}

/// in a ring where each node knows many slots, a node hears another value for one of them
#[test]
fn a_contradiction_stops_the_node_whichever_message_brings_it() {
    for (arbiter, to) in (0..3).flat_map(|a| (0..3).map(move |to| (a, to))) {
        let (mut walk, master) = after_writes(arbiter, to);
        // a new write: an arbiter soon drops what both masters have on their disks
        walk.sim.propose(master).expect("up");
        walk.run(50);
        let (slot, _) = walk.sim.ledger.entries().next().expect("entries");
        assert!((walk.sim.core(to).base()..walk.cursor(to)).contains(&slot));
        let ballot = Ballot { round: 9, node: to };
        for msg in [
            Msg::Decide {
                owner: master,
                from: slot,
                to: slot + 1,
                values: Vec::new(),
            },
            Msg::Entries {
                entries: vec![(slot, Value::Noop)],
                noops: Vec::new(),
            },
            Msg::Promise {
                ballot,
                owner: master,
                from: slot,
                to: slot + 1,
                accepted: Vec::new(),
                decided: vec![(slot, Value::Noop)],
                noops: Vec::new(),
            },
        ] {
            // the node starts again with its log, for each message
            let node = &walk.sim.nodes[usize::from(to)];
            let log = node.wal.iter().chain(&node.tail).cloned();
            let mut core = Core::recover(walk.sim.cfgs[usize::from(to)].clone(), None, log);
            let (now, from) = (walk.sim.now, (to + 1) % 3);
            core.tick(now);
            assert!(core.cursor() > slot);
            let heard = catch_unwind(AssertUnwindSafe(|| core.on_message(now, from, msg.clone())));
            let panic = heard.expect_err("it goes on with two values for one slot");
            let text = panic.downcast_ref::<String>().expect("a text");
            let wanted = format!("i1 violated on node {to}: slot {slot} ");
            assert!(text.starts_with(&wanted), "{msg:?}: {text}");
        }
        walk.judge();
    }
}

// changes on the way

const NEW_UID: u64 = 100;

/// a change ends in this time without faults. the worst of the 2,400 changes in the stage seeds took 1,027 ms, and a
/// quarter of room
const CHANGE_MS: u64 = 1290;

/// a cluster that changes, and what goes on in it meanwhile
struct Way {
    sim: Sim,
    rng: Rng,
    /// when the cut links come back
    until: u64,
    quiet: bool,
    writes: Vec<EntryId>,
    /// how often the link of the masters was the one cut link of a dual ring
    apart: u64,
}

impl Way {
    fn new(seed: u64, size: u8, lead: Slot) -> Way {
        println!("== way {seed}, size {size}");
        Way {
            sim: Sim::changing(seed, size, lead),
            rng: Rng::new(!seed),
            until: 0,
            quiet: true,
            writes: Vec::new(),
            apart: 0,
        }
    }

    fn voters(&self) -> Vec<(NodeId, Kind)> {
        let last = &self.sim.history().last().members;
        let voters = last.iter().filter(|m| m.voting);
        voters.map(|m| (m.id, m.kind)).collect()
    }

    /// the clients write, and unless it is quiet the links of the voters end, one way or both, and each node can stop
    fn run(&mut self, ms: u64) {
        let voters: Vec<NodeId> = self.voters().into_iter().map(|(id, _)| id).collect();
        let Way {
            sim,
            rng,
            until,
            quiet,
            writes,
            apart,
        } = self;
        let quiet = *quiet;
        sim.run_until(sim.now + ms, |s| {
            if !quiet && s.now >= *until {
                s.clear_cut();
                if rng.ppm(30_000) {
                    *until = s.now + 50 + rng.below(1500);
                    let a = voters[rng.below(voters.len() as u64) as usize];
                    let others: Vec<NodeId> = voters.iter().copied().filter(|b| *b != a).collect();
                    let b = others[rng.below(others.len() as u64) as usize];
                    let dual = voters.len() == 3 && voters.iter().any(|i| s.arbiter(*i));
                    match rng.below(4) {
                        0 => s.partition(&[a]),
                        1 => drop(s.cut.insert((a, b))),
                        _ => {
                            s.cut_pair(a, b);
                            *apart += u64::from(dual && !s.arbiter(a) && !s.arbiter(b));
                        }
                    }
                }
            }
            for i in 0..s.n() as NodeId {
                if !s.is_up(i) {
                    continue;
                }
                let down = 50 + rng.below(600);
                match rng.below(1_000_000) {
                    0..1_000 if !quiet => s.crash(i, down),
                    1_000..1_500 if !quiet => s.power_loss(i, down),
                    1_500..2_000 if !quiet => s.stop(i, down),
                    2_000..12_000 => s.take_base(i),
                    // a member without a vote and an arbiter refuse it
                    100_000..150_000 if voters.contains(&i) && !s.arbiter(i) => {
                        writes.extend(s.propose(i))
                    }
                    _ => {}
                }
            }
            s.check_leases();
        });
    }

    /// some voter is asked for the change until the cluster has decided it, for a while in the middle of the
    /// faults, and then without them
    fn change(&mut self, op: Op, done: impl Fn(&Way) -> bool) {
        let faults = if self.quiet {
            0
        } else {
            500 + self.rng.below(2500)
        };
        let calm = self.sim.now + faults;
        while !done(self) {
            if !self.quiet && self.sim.now >= calm {
                self.sim.heal();
                self.quiet = true;
            }
            assert!(self.sim.now <= calm + CHANGE_MS, "{op:?} comes to no end");
            let voters = self.voters();
            let (at, _) = voters[self.rng.below(voters.len() as u64) as usize];
            if self.sim.is_up(at) {
                self.sim.try_change(at, op.clone());
            }
            let ms = 50 + self.rng.below(200);
            // the faults end at the calm and no step later
            let left = calm.saturating_sub(self.sim.now);
            self.run(if left > 0 { ms.min(left) } else { ms });
        }
        let took = self.sim.now.saturating_sub(calm);
        println!("  {op:?} is done, {took} ms after the calm");
        assert!(took <= CHANGE_MS, "{op:?} took {took} ms");
    }

    fn is_member(&self, id: NodeId) -> bool {
        self.sim.history().last().members.iter().any(|m| m.id == id)
    }

    /// a new node comes and gets a vote
    fn joins(&mut self, kind: Kind) -> NodeId {
        let id = self.comes(kind);
        let uid = self.sim.cfgs[usize::from(id)].uid;
        self.change(Op::Promote { id, uid }, |w| w.votes(id));
        id
    }

    fn votes(&self, id: NodeId) -> bool {
        self.voters().iter().any(|(voter, _)| *voter == id)
    }

    fn comes(&mut self, kind: Kind) -> NodeId {
        let id = self.sim.start_candidate(NEW_UID + self.sim.n() as u64);
        let addr = format!("new-{id}:7000");
        self.change(Op::Add { id, addr, kind }, |w| w.is_member(id));
        id
    }

    fn leaves(&mut self, id: NodeId) {
        self.change(Op::Remove { id }, |w| !w.is_member(id));
    }

    /// the first slot that is not on the disk of this node
    fn on_disk(&self, i: NodeId) -> Slot {
        let node = &self.sim.nodes[usize::from(i)];
        let mut slots = node.base..;
        slots
            .find(|slot| !node.durable.contains(slot))
            .expect("a log has an end")
    }

    fn lowest_base(&self, nodes: &[NodeId]) -> Slot {
        let bases = nodes.iter().map(|i| self.sim.nodes[usize::from(*i)].base);
        bases.min().expect("a node")
    }

    /// the end of the last ring of a removed voter, by the history as it is now. a change in a lower slot can be decided
    /// later and end that ring earlier, until all slots below the end are decided
    fn last_end(&self, id: NodeId) -> Slot {
        let votes = |s: &&ConfigState| s.members.iter().any(|m| m.voting && m.id == id);
        let mut states = self.sim.history().states.iter().skip_while(|s| !votes(s));
        let after = states.find(|s| !votes(s));
        after.expect("a voter that was removed").start
    }

    /// a removed node stops for good, when each voter has reached the end of its last ring and waits for it no more. by
    /// then the disk of each voter has all below that end, which the history gives and no core
    fn retires(&mut self, id: NodeId) {
        let limit = self.sim.now + 20_000;
        let waits = |way: &Way, i: NodeId| {
            let core = way.sim.core(i);
            core.cursor() < way.last_end(id) || core.retiring().contains(&(id, false))
        };
        while self.voters().iter().any(|(i, _)| waits(self, *i)) {
            assert!(self.sim.now < limit, "node {id} has to run for ever");
            self.run(100);
        }
        // no change below it can come any more
        let end = self.last_end(id);
        for (i, _) in self.voters() {
            let disk = self.on_disk(i);
            assert!(
                disk >= end,
                "node {id} goes, and {i} has only the slots below {disk} of {end}"
            );
        }
        self.sim.lose(id);
    }

    /// the links and the nodes come back, and the removed nodes stop for good when the old ring lets them go
    fn end(mut self) -> BTreeMap<&'static str, u64> {
        self.sim.heal();
        self.quiet = true;
        for id in 0..self.sim.n() as NodeId {
            if !self.sim.gone.contains(&id) && !self.is_member(id) {
                self.retires(id);
            }
        }
        if let Err(error) = self.sim.quiesce(60_000) {
            panic!("{error}");
        }
        self.sim.propose_everywhere().expect("each master writes");
        self.sim.check_changes();
        let sent = |kind| self.sim.kinds.get(kind).copied().unwrap_or(0);
        BTreeMap::from([
            ("crashes", self.sim.crashes),
            ("prepares", sent("prepare")),
            ("fetches", sent("fetch")),
            ("masters apart", self.apart),
        ])
    }

    /// the faults begin again
    fn upset(&mut self) {
        self.quiet = false;
        let fifo = self.rng.below(4) > 0;
        let lost = if fifo { 0 } else { 30_000 };
        self.sim.faults = Faults {
            min_delay: 1,
            max_delay: 2 + self.rng.below(30),
            drop_ppm: self.rng.below(lost + 1),
            dup_ppm: self.rng.below(lost + 1),
            fifo,
        };
    }

    /// the writes that got no answer yet, and no refusal. a node that takes a base file never learns what became of its
    /// own writes below it (c9)
    fn open(&self) -> usize {
        let s = &self.sim;
        let answered =
            |id: &EntryId| s.delivered_at.contains_key(&(id.origin, *id)) || s.unknown.contains(id);
        let open = self
            .writes
            .iter()
            .filter(|id| !answered(id) && !s.rejected.contains(id));
        open.count()
    }
}

/// three masters, then two of them and an arbiter, and three masters again. links and nodes fail all the time, and
/// every node keeps its log
fn there_and_back(seed: u64) -> BTreeMap<&'static str, u64> {
    let mut way = Way::new(seed, 3, [8, 64, 512, LEAD][seed as usize % 4]);
    way.sim.run_for(400);
    let first = way.rng.below(3) as NodeId;
    way.upset();
    way.leaves(first);
    way.upset();
    let arbiter = way.joins(Kind::Arbiter);
    // the two masters and the arbiter
    for _ in 0..3 {
        way.upset();
        let ms = 500 + way.rng.below(1500);
        way.run(ms);
    }
    way.joins(Kind::Data);
    way.upset();
    way.leaves(arbiter);
    let voters = way.voters();
    assert!(voters.len() == 3 && voters.iter().all(|(_, kind)| *kind == Kind::Data));
    way.end()
}

/// of a message in the walks from a state
const WAY: u64 = 5;

/// where the ring stands when links end
#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Normal,
    /// a first start: a node has joined and is not born
    Unborn,
    /// the third voter has its vote, and it did not deliver that change
    Promoted(Kind),
    /// the bases of both masters are above the cursor of the arbiter
    Behind,
}

/// a ring of a majority of two in this state, with the arbiter at this place
fn ring_in(state: State, place: u64) -> Way {
    let mut way = Way::new(
        place,
        if state == State::Promoted(Kind::Arbiter) {
            2
        } else {
            DUAL
        },
        LEAD,
    );
    way.sim.faults = Faults {
        min_delay: WAY,
        max_delay: WAY,
        fifo: true,
        ..Faults::default()
    };
    let arbiter = place as NodeId;
    let masters: Vec<NodeId> = (0..3).filter(|i| *i != arbiter).collect();
    match state {
        State::Normal => way.run(1000),
        State::Unborn => {
            let half = |way: &Way| {
                let lives = (0..3).map(|i| way.sim.core(i).life());
                lives.into_iter().any(|life| life.joined && !life.born)
            };
            while !half(&way) {
                assert!(way.sim.now < 1000, "no node is joined and not born");
                way.run(1);
            }
        }
        State::Promoted(kind) => {
            way.run(500);
            if kind == Kind::Data {
                way.leaves(masters[1]);
                way.retires(masters[1]);
            }
            let id = way.comes(kind);
            way.run(1000);
            // the ring orders the change before it misses the node
            way.sim.partition(&[id]);
            let uid = way.sim.cfgs[usize::from(id)].uid;
            way.change(Op::Promote { id, uid }, |w| w.votes(id));
            way.run(100);
            let (at, _) = way.sim.history().promotion(id, uid).expect("it votes");
            let cursor = way.sim.core(id).cursor();
            assert!(
                cursor <= at,
                "node {id} is at {cursor} and knows of its vote at {at}"
            );
        }
        State::Behind => {
            way.run(500);
            way.sim.partition(&[arbiter]);
            way.run(1000);
            for &i in &masters {
                way.sim.cut_log(i, way.sim.applied(i));
            }
            // it is still alone, and by the logs on the disks no master can give it the next slot
            let (disk, base) = (way.on_disk(arbiter), way.lowest_base(&masters));
            assert!(
                disk < base,
                "arbiter {arbiter} has all below {disk}, and the masters begin at {base}"
            );
        }
    }
    way
}

/// bit 0 and bit 1 of the links are those of the arbiter with each master, and bit 2 is that of the masters
const MASTERS_APART: u32 = 0b011;

/// links end in this state for 3 s, and then they come back. nobody waits for the silence of a node then, so each master
/// serves again in the time of `Graph::patience` without it, and no older write is left without an answer
fn comes_back(state: State, place: u64, links: u32) {
    let mut way = ring_in(state, place);
    // the ids are those of the ring that came out: a new node has the highest one
    let voters = way.voters();
    let of = |kind: Kind| voters.iter().filter(move |v| v.1 == kind).map(|v| v.0);
    let masters: Vec<NodeId> = of(Kind::Data).collect();
    let arbiter = of(Kind::Arbiter).next().expect("a dual ring");
    let ring = [arbiter, masters[0], masters[1]];
    let gap = way.lowest_base(&masters);
    println!("  {state:?}, arbiter {arbiter} and masters {masters:?}, links {links:03b}");
    way.sim.clear_cut();
    for (_, (a, b)) in pairs(3)
        .enumerate()
        .filter(|(bit, _)| links >> bit & 1 == 0)
    {
        way.sim.cut_pair(ring[usize::from(a)], ring[usize::from(b)]);
    }
    way.run(3000);
    way.sim.clear_cut();
    let (back, open) = (way.sim.now, way.open());
    let mut asked = Vec::new();
    let serves = |way: &Way, asked: &[EntryId], i: NodeId| {
        let mut of_node = asked.iter().filter(|id| id.origin == i);
        of_node.any(|id| way.sim.delivered_at.contains_key(&(i, *id)))
    };
    while way.open() > 0 || !masters.iter().all(|i| serves(&way, &asked, *i)) {
        asked.extend(masters.iter().filter_map(|i| way.sim.propose(*i)));
        way.run(5);
        let late = way.sim.now > back + 3 * 50 + 6 * WAY;
        assert!(!late, "{} open, {} asked again", way.open(), asked.len());
    }
    let took = way.sim.now - back;
    let unknown = way.sim.unknown.len();
    println!("  {open} open, all serve after {took} ms, {unknown} below a base file");
    if state == State::Behind {
        jumps(&mut way, arbiter, &masters, (gap, back));
    }
    way.end();
}

/// no log has the slots below the gap for this arbiter, so it goes on above them with a jump. an answer is no use to it
/// until it knows of the disks of both masters, and it asks again with a pause that grows up to the lease (section 12).
/// so after the links it is one pause at most, and two heartbeats and round trips. then each master goes on with its
/// vote alone
fn jumps(way: &mut Way, arbiter: NodeId, masters: &[NodeId], (gap, back): (Slot, u64)) {
    let cfg = &way.sim.cfgs[0];
    let end = back + cfg.lease_ms + 2 * cfg.heartbeat_ms + 4 * WAY;
    while way.on_disk(arbiter) < gap {
        assert!(way.sim.now < end, "arbiter {arbiter} stays below {gap}");
        way.run(5);
    }
    println!(
        "  the arbiter is above the gap {} ms after the links",
        way.sim.now - back
    );
    assert!(way.sim.seen.contains_key("jumps of an arbiter"));
    for (&alone, &other) in masters.iter().zip(masters.iter().rev()) {
        way.sim.partition(&[other]);
        way.run(2000);
        let id = way.sim.propose(alone).expect("up");
        way.run(1000);
        let answered = way.sim.delivered_at.contains_key(&(alone, id));
        assert!(answered, "{alone} goes on without the vote of the arbiter");
        way.sim.clear_cut();
        way.run(1500);
    }
}

/// VR_SIM_SEED, or the seeds of this part of four: more of them in the stage seeds
fn seeds(part: u64, few: u64, many: u64) -> Vec<u64> {
    match std::env::var("VR_SIM_SEED") {
        Ok(seed) if part == 0 => vec![seed.parse().expect("VR_SIM_SEED")],
        Ok(_) => Vec::new(),
        Err(_) => {
            let count = if long() { many } else { few };
            (0..count).map(|k| 4 * k + part).collect()
        }
    }
}

/// the name brings them into the stage seeds
mod simulation_seeds_dual {
    use super::*;

    /// every graph of links from every state, in the stage seeds for both places. the short part has half of them, and for
    /// each place the one where only the masters are apart
    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn every_state_comes_back_with_the_links() {
        for state in [
            State::Normal,
            State::Unborn,
            State::Promoted(Kind::Arbiter),
            State::Promoted(Kind::Data),
            State::Behind,
        ] {
            for (place, links) in [2, 0].iter().flat_map(|p| (0..8).map(|links| (*p, links))) {
                let other = (links % 2 == 0) == (place == 2);
                if long() || other || links == MASTERS_APART {
                    comes_back(state, place, links);
                }
            }
        }
    }

    /// each link has its own way of 1 to 40 ms
    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn random_graphs() {
        for seed in seeds(0, 32, 1000) {
            let mut rng = Rng::new(!seed);
            let (arbiter, open) = (rng.below(3) as NodeId, rng.below(64) as u32);
            Links { arbiter, open }.check(Some(seed));
        }
    }

    #[test]
    fn one_cut_link_at_high_rates() {
        if !long() {
            return println!("runs in the stage seeds only");
        }
        for (arbiter, row) in [
            (
                LAST,
                ([10, 40, 40], AB, [4000, 4000, 0], [0, 0, 400, 100, 0]),
            ),
            (
                FIRST,
                ([40, 40, 10], BC, [0, 4000, 4000], [0, 0, 400, 100, 0]),
            ),
            // the slow writer waits for the claims of the fast one, two ways to it and two back
            (LAST, ([10, 40, 40], AB, [50, 5000, 0], [0, 0, 500, 200, 0])),
            (
                FIRST,
                ([40, 40, 10], BC, [0, 50, 5000], [0, 0, 500, 200, 0]),
            ),
            (
                LAST,
                ([10, 40, 40], AC, [4000, 4000, 0], [0, 0, 400, 25, 0]),
            ),
            (
                FIRST,
                ([40, 40, 10], AB, [0, 4000, 4000], [0, 0, 400, 25, 0]),
            ),
        ] {
            cut_in(arbiter, DUAL, &row);
        }
    }

    fn there_and_back_in(part: u64) {
        let mut all: BTreeMap<&str, u64> = BTreeMap::new();
        for (k, seed) in seeds(part, 100, 100).into_iter().enumerate() {
            // two of them are enough outside of the stage seeds when they have reached each case
            if k >= 2 && !long() && all.values().all(|times| *times > 0) {
                break;
            }
            for (what, times) in there_and_back(seed) {
                *all.entry(what).or_default() += times;
            }
        }
        println!("{all:?}");
        // one seed does not have to reach each of them
        if std::env::var_os("VR_SIM_SEED").is_none() {
            assert!(all.values().all(|times| *times > 0), "{all:?}");
        }
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn there_and_back_0() {
        there_and_back_in(0);
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn there_and_back_1() {
        there_and_back_in(1);
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn there_and_back_2() {
        there_and_back_in(2);
    }

    #[test]
    #[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
    fn there_and_back_3() {
        there_and_back_in(3);
    }
}
