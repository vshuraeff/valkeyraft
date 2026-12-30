//! the ring grows and shrinks under load, with every fault of the simulator and one wal for each id. the
//! operator asks any voter for the next change, whatever became of the one before. all that is judged comes from
//! the votes on the disks (common/changes.rs)
use super::common::changes::{
    BESIDE_A_LOST, ConfigState, History, NO_LOG, shut, table_at, unrepaired, verdict, voters,
};
use super::common::targets::{INSTALLS, LIGHT, OPENED, PASSED, STARTS};
use super::common::{Faults, Rng, SETTLED, Sim};
use std::collections::BTreeMap;
use valkeyraft_core::{ConfigRefusal, WalRecord};
use valkeyraft_proto::{ChangeId, ConfigChange, EntryId, Kind, NodeId, Op, Slot, Value};

/// an arbiter missed the change to the ring at the head, and a master of that ring is lost for ever
pub const SHUT: &str = "closed, an arbiter missed the ring";
/// the origin counted the arbiter by a log that went on from its cursor, and that log was cut before the arbiter had it
pub const RACED: &str = "closed, a cut was faster than the arbiter";
/// the first one, in a walk that begins with an arbiter behind. it comes there more often, and has a bound of its own
const SHUT_BEHIND: &str = "closed, an arbiter was behind from the beginning";
/// an arbiter waits beside two masters or more that are lost for ever: writes go on, and no removal passes
const UNREPAIRED: &str = "no removal passes, an arbiter waits beside two lost masters";

pub type Seen = BTreeMap<&'static str, u64>;

struct Operator {
    rng: Rng,
    next: u64,
    orders: Orders,
    /// how many nodes it may add
    adds: u64,
    /// added or to be added, and its process runs not yet
    absent: Option<(NodeId, u64)>,
    /// the new voter hears nobody until then, and the others cut their logs
    alone: Option<(NodeId, u64)>,
    /// the epoch and the count of the answers that it knows. one of them is a permission to lose a voter. none: it never takes one so
    trusts: Option<(u32, usize)>,
}

/// a majority of its voters has its logs
pub fn intact(state: &ConfigState, gone: impl Fn(NodeId) -> bool) -> bool {
    let kept = voters(state).filter(|m| !gone(m.id)).count();
    2 * kept > voters(state).count()
}

/// what was asked for and can still be decided
#[derive(Default)]
pub struct Orders {
    open: Vec<(ChangeId, Op, u32)>,
    /// all slots below are decided
    known: Slot,
}

impl Orders {
    pub fn push(&mut self, id: ChangeId, op: Op, h: &History) {
        self.open.push((id, op, h.last().epoch));
    }

    pub fn update(&mut self, h: &History, decided: impl Fn(Slot) -> bool) {
        while decided(self.known) {
            self.known += 1;
        }
        let known = self.known;
        let epoch = table_at(&h.states, known).newest().epoch;
        self.open.retain(|(id, _, expects)| {
            h.slot_of(*id).is_none_or(|slot| slot >= known) && *expects >= epoch
        });
    }

    /// what this change can give: after the newest state that no lower slot can change any more, or after the
    /// one of all votes until now
    pub fn after(&self, h: &History, op: &Op) -> Vec<ConfigState> {
        let last = table_at(&h.states, self.known).newest().clone();
        let id = ChangeId {
            origin: 0,
            incarnation: 0,
            seq: 0,
        };
        let next = |last: &ConfigState| {
            let (expects, op) = (last.epoch, op.clone());
            verdict(last, last.start, &ConfigChange { id, expects, op }).ok()
        };
        [&last, h.last()].into_iter().filter_map(next).collect()
    }

    /// the losses count by each ring that a living voter can still need, and by those that an open order gives.
    /// `from` is the oldest epoch whose ring one of them can need
    pub fn rings(&self, h: &History, from: Option<u32>) -> Vec<ConfigState> {
        let from = from.map_or(0, |epoch| epoch - h.states[0].epoch);
        let mut rings = h.states[from as usize..].to_vec();
        rings.extend(self.open.iter().flat_map(|(_, op, _)| self.after(h, op)));
        rings
    }

    /// an order can still be decided
    pub fn waits(&self) -> bool {
        !self.open.is_empty()
    }

    pub fn promotes(&self, id: NodeId) -> bool {
        let of = |op: &Op| matches!(op, Op::Promote { id: new, .. } if *new == id);
        self.open.iter().any(|(_, op, _)| of(op))
    }
}

fn uid(id: NodeId) -> u64 {
    500 + u64::from(id)
}

fn count(s: &mut Sim, what: &'static str) {
    *s.seen.entry(what).or_default() += 1;
}

impl Operator {
    fn open(&mut self, s: &Sim) {
        let decided = |slot| s.ledger.decided.contains_key(&slot);
        self.orders.update(s.history(), decided);
    }

    fn can_lose(&mut self, s: &Sim, i: NodeId) -> bool {
        self.open(s);
        let first = voters(s.history().last()).filter(|m| !s.gone.contains(&m.id));
        let first = first.map(|m| s.oldest_needed(m.id)).min();
        let rings = self.orders.rings(s.history(), first);
        let gone = |id| id == i || s.gone.contains(&id);
        rings.iter().all(|state| intact(state, gone))
    }

    fn some_voter(&mut self, s: &Sim) -> Option<NodeId> {
        let up = voters(s.history().last()).map(|m| m.id);
        let up: Vec<_> = up.filter(|i| s.is_up(*i) && !s.stands(*i)).collect();
        (!up.is_empty()).then(|| up[self.rng.below(up.len() as u64) as usize])
    }

    fn order(&mut self, s: &mut Sim, op: Op) {
        // the operator does not take a majority away that has its logs
        self.open(s);
        let rings = self.orders.after(s.history(), &op);
        if !rings
            .iter()
            .all(|ring| intact(ring, |id| s.gone.contains(&id)))
        {
            return;
        }
        let Some(at) = self.some_voter(s) else { return };
        let result = s.change(at, op.clone());
        if s.trace {
            eprintln!("t={} node {at} is asked for {op:?}: {result:?}", s.now);
        }
        if let Ok(id) = result {
            if let Op::Promote { id, .. } = op
                && self.rng.below(3) == 0
            {
                self.alone = Some((id, s.now + 200 + self.rng.below(1_200)));
            }
            self.orders.push(id, op, s.history());
        }
    }

    fn add(&mut self, s: &mut Sim) {
        let id = self.absent.map_or(s.n() as NodeId, |(id, _)| id);
        if self.absent.is_none() {
            self.absent = Some((id, s.now + self.rng.below(400)));
            self.adds = self.adds.saturating_sub(1);
        }
        // now and then a second arbiter, which nobody may order
        let kind = if self.rng.below(3) == 0 {
            Kind::Arbiter
        } else {
            Kind::Data
        };
        let addr = format!("new-{id}:7000");
        self.order(s, Op::Add { id, addr, kind });
    }

    /// the process of a new node starts before its addition or after it
    fn start(&mut self, s: &mut Sim) {
        if let Some((id, at)) = self.absent
            && s.now >= at
            && s.n() == usize::from(id)
        {
            assert_eq!(s.start_candidate(uid(id)), id);
        }
        if self
            .absent
            .is_some_and(|(id, _)| s.history().last().next_id > id && s.n() > id.into())
        {
            self.absent = None;
        }
    }

    fn act(&mut self, s: &mut Sim) {
        self.start(s);
        if s.now < self.next || self.waits(s) {
            return;
        }
        self.next = s.now + 10 + self.rng.below(150);
        let last = s.history().last().clone();
        let learners = last.members.iter().filter(|m| !m.voting);
        let learner = learners.map(|m| m.id).find(|id| usize::from(*id) < s.n());
        let all: Vec<NodeId> = voters(&last).map(|m| m.id).collect();
        let voter = all[self.rng.below(all.len() as u64) as usize];
        let dead = all.iter().copied().find(|id| s.gone.contains(id));
        let dice = self.rng.below(100);
        let addr = format!("moved-{}:7000", s.now);
        match learner {
            Some(id) if dice < 60 => {
                let uid = s.cfgs[id as usize].uid + u64::from(self.rng.below(20) == 0);
                self.order(s, Op::Promote { id, uid });
            }
            Some(id) if dice < 66 => self.order(s, Op::Remove { id }),
            None if (self.adds > 0 || self.absent.is_some()) && dice < 60 => self.add(s),
            _ if dice < 70 => self.order(s, Op::SetAddr { id: voter, addr }),
            _ if dice < 73 => self.order(s, Op::Promote { id: voter, uid: 1 }),
            _ if all.len() > 2 && (dice < 90 || dead.is_some() && self.trusts.is_some()) => {
                let id = dead.unwrap_or(voter);
                self.order(s, Op::Remove { id });
            }
            _ => {}
        }
    }

    /// one that trusts the answers waits for that of its last change
    fn waits(&self, s: &Sim) -> bool {
        let last = s.history().last();
        let answered = s.covered.as_ref().is_some_and(|c| c.epoch == last.epoch);
        let arbiter = voters(last).any(|m| m.kind == Kind::Arbiter);
        self.trusts.is_some() && arbiter && !answered && s.now < self.next + 1_500
    }

    /// an answer said that the ring bears the loss of any one voter: one goes at that moment. nobody looks at the logs first
    fn lose_covered(&mut self, s: &mut Sim) {
        let answer = s.covered.as_ref().map(|c| (c.epoch, c.by.len()));
        let answer = answer.filter(|new| self.trusts.is_some_and(|known| known < *new));
        let (Some((epoch, _)), Some(covered)) = (answer, &s.covered) else {
            return;
        };
        let by = covered.by[covered.by.len() - 1];
        self.trusts = answer;
        // often a later answer, of another origin
        if self.rng.below(2) == 0 {
            return;
        }
        self.open(s);
        let last = s.history().last().clone();
        let voters: Vec<NodeId> = voters(&last).map(|m| m.id).collect();
        // one of an order that is on its way would be a second one
        let quiet = last.epoch == epoch && !self.orders.waits();
        let voter = voters[self.rng.below(voters.len() as u64) as usize];
        let up = s.is_up(voter) && !s.stands(voter);
        if !quiet || !up || voters.len() < 3 || voters.iter().any(|id| s.gone.contains(id)) {
            return;
        }
        s.lose_whole(voter);
        count(s, "voters lost by an answer");
        if voter == by {
            count(s, "origins lost by their answer");
        }
    }

    /// a voter whose log goes for ever, a removed one that may stop, and an empty log in the place of a learner
    fn lose(&mut self, s: &mut Sim) {
        let i = self.rng.below(s.n() as u64) as NodeId;
        let last = s.history().last().clone();
        if s.gone.contains(&i) || !s.is_up(i) || s.stands(i) {
            return;
        }
        let member = last.members.iter().find(|m| m.id == i);
        match member.map(|m| m.voting) {
            Some(true) if self.can_lose(s, i) => {
                if last.ring == last.epoch && all_behind(s, &last) {
                    count(s, "voters lost with an open ring");
                }
                s.lose(i);
                count(s, "voters lost");
            }
            Some(false) => {
                self.open(s);
                if !self.orders.promotes(i) {
                    let uid = s.cfgs[i as usize].uid + 1_000;
                    s.empty_learner(i, uid);
                    s.nodes[i as usize].down_until = s.now + self.rng.below(300);
                    count(s, "learners with a second disk");
                }
            }
            None if s.core(i).retiring().contains(&(i, true)) => {
                s.lose(i);
                count(s, "retired voters stopped");
            }
            _ => {}
        }
    }
}

/// a living voter has not reached the start of this ring
fn all_behind(s: &Sim, last: &ConfigState) -> bool {
    voters(last).any(|m| !s.is_up(m.id) || s.core(m.id).cursor() < last.start)
}

fn chaos(s: &mut Sim, op: &mut Operator, r: &mut Rng, until: &mut u64) {
    op.lose_covered(s);
    s.bursts();
    op.act(s);
    if r.ppm(3_000) {
        op.lose(s);
    }
    let n = s.n() as u64;
    if let Some((id, end)) = op.alone.take() {
        s.partition(&[id]);
        *until = end;
        count(s, "promoted ones alone");
    }
    if s.now >= *until {
        s.clear_cut();
        if r.ppm(15_000) {
            *until = s.now + 50 + r.below(900);
            let mask = 1 + r.below((1 << n) - 2);
            let group: Vec<_> = (0..n as NodeId).filter(|i| mask & (1 << i) != 0).collect();
            match r.below(3) {
                0 => s.partition(&group),
                1 => s.cut_pair(r.below(n) as NodeId, r.below(n) as NodeId),
                _ => drop(s.cut.insert((r.below(n) as NodeId, r.below(n) as NodeId))),
            }
        }
    }
    if r.ppm(8_000) {
        let a = r.below(n) as NodeId;
        s.reset_link(a, (a + 1) % n as NodeId);
    }
    for i in 0..n as NodeId {
        let new = s.cfgs[i as usize].base.current.members.is_empty();
        if r.ppm(1_500) {
            s.stand(i, 1 + r.below(600));
        }
        if !s.is_up(i) || s.stands(i) {
            continue;
        }
        if r.ppm(1_000) {
            s.stop(i, 50 + r.below(400));
        } else if r.ppm(if new { 6_000 } else { 1_500 }) {
            s.arm_crash(i);
        } else if r.ppm(1_000) {
            s.nodes[i as usize].power_armed = true;
        } else if r.ppm(500) {
            s.power_loss(i, 50 + r.below(400));
        }
        if s.is_up(i) && r.ppm(4_000) {
            s.rotate(i);
        }
        if s.is_up(i) && r.ppm(25_000) {
            s.take_base(i);
        }
        if s.is_up(i) && r.ppm(30_000) {
            s.propose(i);
        }
    }
    s.check_leases();
    // count the steps without a lease and with open slots for each running node
    let lead = s.history().last().lead;
    for core in s.nodes.iter().filter_map(|n| n.core.as_ref()) {
        let open = (core.max_seen()).map_or(0, |top| (top + 1).saturating_sub(core.cursor()));
        let closed = core.fence().is_some() && !core.has_quorum(s.now);
        *s.seen.entry("steps without a lease").or_default() += u64::from(closed);
        *s.seen.entry("steps with open slots").or_default() += u64::from(open > 1);
        *s.seen.entry("steps with a full window").or_default() += u64::from(open >= lead);
    }
}

/// the masters write for this time
fn load(s: &mut Sim, rng: &mut Rng, ms: u64) {
    s.run_until(s.now + ms, |s| {
        let i = rng.below(s.n() as u64) as NodeId;
        if s.is_up(i) && rng.ppm(200_000) {
            s.propose(i);
        }
        s.check_leases();
    });
}

/// a new node, and its promotion when a vote is asked for. false: it took too long
fn joins(s: &mut Sim, op: &mut Operator, kind: Kind, votes: bool) -> bool {
    let id = s.start_candidate(uid(s.n() as NodeId));
    let addr = format!("new-{id}:7000");
    for _ in 0..60 {
        let last = s.history().last();
        match last.members.iter().find(|m| m.id == id).map(|m| m.voting) {
            None => {
                let addr = addr.clone();
                op.order(s, Op::Add { id, addr, kind });
            }
            Some(false) if votes => op.order(s, Op::Promote { id, uid: uid(id) }),
            _ => return true,
        }
        op.alone = None;
        load(s, &mut op.rng, 50);
    }
    false
}

/// an arbiter, a learner and a master, one after the other, lose what is on its way to them, and get no entries for a while. they
/// still vote in the window. the learner becomes a voter while the arbiter hears nobody. the others cut their logs, so the
/// arbiter asks the master behind too, whose state is older than the one it had before, and the new voter has not all below
fn behind(s: &mut Sim, op: &mut Operator) {
    let of = |s: &Sim, kind| -> Vec<NodeId> {
        let of = voters(s.history().last()).filter(|m| m.kind == kind);
        of.map(|m| m.id).collect()
    };
    if of(s, Kind::Arbiter).is_empty() && !joins(s, op, Kind::Arbiter, true) {
        return;
    }
    let (arbiter, masters) = (of(s, Kind::Arbiter)[0], of(s, Kind::Data));
    let new = s.n() as NodeId;
    if !joins(s, op, Kind::Data, false) {
        return;
    }
    let ms = 100 + op.rng.below(300);
    load(s, &mut op.rng, ms);
    let master = masters[op.rng.below(masters.len() as u64) as usize];
    for i in [arbiter, new, master] {
        s.hold_entries.insert(i);
        if i == new {
            s.held_installs.insert(i);
        }
        s.partition(&[i]);
        let ms = 40 + op.rng.below(60);
        load(s, &mut op.rng, ms);
        s.clear_cut();
        load(s, &mut op.rng, 60);
        // the logs still reach the learner, and the one that is behind next has the higher base
        if i != master {
            for i in masters.iter().filter(|i| **i != master) {
                s.cut_log(*i, s.applied(*i));
            }
            load(s, &mut op.rng, 30);
            s.cut_log(master, s.applied(master));
        }
    }
    s.partition(&[arbiter]);
    // till one of the others has delivered the change
    for _ in 0..40 {
        let votes = |state: &ConfigState| voters(state).any(|m| m.id == new);
        let mut others = masters.iter().filter(|i| **i != master && s.is_up(**i));
        if others.any(|i| votes(s.core(*i).table().0)) {
            break;
        }
        op.order(
            s,
            Op::Promote {
                id: new,
                uid: uid(new),
            },
        );
        op.alone = None;
        load(s, &mut op.rng, 20);
    }
    s.clear_cut();
    // its log begins low, and the arbiter would ask nobody for a base above
    s.cut_pair(arbiter, new);
    for _ in 0..5 + op.rng.below(10) {
        load(s, &mut op.rng, 100);
        for i in masters.iter().filter(|i| **i != master) {
            s.cut_log(*i, s.applied(*i));
        }
    }
    s.hold_entries.clear();
    s.held_installs.clear();
}

/// an arbiter comes, and then a new master. `lone`: all the others but one go first, so its promotion follows a ring that bears no loss
fn grows_beside_an_arbiter(s: &mut Sim, op: &mut Operator, lone: bool) {
    if voters(s.history().last()).all(|m| m.kind != Kind::Arbiter)
        && !joins(s, op, Kind::Arbiter, true)
    {
        return;
    }
    for _ in 0..if lone { 60 } else { 0 } {
        let masters: Vec<NodeId> = s.history().last().owners().map(|m| m.id).collect();
        let [.., _, id] = masters[..] else {
            break;
        };
        op.order(s, Op::Remove { id });
        op.alone = None;
        load(s, &mut op.rng, 50);
    }
    joins(s, op, Kind::Data, true);
}

/// how often the ring grew and shrank, and whether a third voter came to two masters, and to one with an arbiter
pub fn steps(states: &[ConfigState]) -> (usize, usize, [bool; 2]) {
    let sizes: Vec<usize> = states.iter().map(|state| voters(state).count()).collect();
    let steps = || sizes.windows(2);
    let grew = steps().filter(|w| w[1] > w[0]).count();
    let shrank = steps().filter(|w| w[1] < w[0]).count();
    let grown = |masters| {
        let mut before = states.iter().zip(steps()).filter(|(_, w)| *w == [2, 3]);
        before.any(|(state, _)| state.owners().count() == masters)
    };
    (grew, shrank, [grown(2), grown(1)])
}

/// every member rests: one table, nothing pending, a lease, one cursor above all decided values, and no removed
/// voter that still has to run
fn unrest(s: &Sim) -> Option<String> {
    let last = s.history().last();
    let first = last.members[0].id;
    let cursor = if s.is_up(first) {
        s.core(first).cursor()
    } else {
        0
    };
    for i in last.members.iter().map(|m| m.id) {
        if !s.is_up(i) {
            return Some(format!("{i} is down"));
        }
        let core = s.core(i);
        let at = (core.cursor(), s.applied(i));
        let open = core.retiring().iter().any(|(_, closed)| !closed);
        if core.table() != (last, None) || at != (cursor, cursor) || open {
            let (table, retiring) = (core.table(), core.retiring());
            return Some(format!(
                "{i} at {at:?} of {cursor}, {table:?}, retiring {retiring:?}"
            ));
        }
        if !core.has_quorum(s.now) {
            return Some(format!("{i} has no lease"));
        }
        if s.starts_still(i) {
            return Some(format!("{i} has not reached a target of its start"));
        }
        // probe rollout would say no for ever
        let voter = voters(last).any(|m| m.id == i);
        if voter && voters(last).count() > 1 && core.only_log() {
            return Some(format!("{i} takes its log for the only one"));
        }
    }
    // a majority can have accepted a noop, and the revoker stopped before it said so. with no proposal above, nobody
    // asks for that slot, and the probes behind this rest do
    let mut above = s.ledger.decided.range(cursor..);
    let open = above.find(|(_, v)| **v != Value::Noop);
    open.map(|(slot, v)| format!("{v:?} is decided at {slot}, and the cursors are at {cursor}"))
}

/// how many arbiters got a vote
pub fn arbiters(states: &[ConfigState]) -> usize {
    let first = voters(&states[0]).map(|m| m.id).collect::<Vec<_>>();
    let all = states.iter().flat_map(voters);
    let new = all.filter(|m| m.kind == Kind::Arbiter && !first.contains(&m.id));
    new.map(|m| m.id)
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

/// the ring at the head has no majority that knows it. each living master takes a write, nobody gets an answer, and the
/// oracles of values and leases go on
fn stays_shut(s: &mut Sim) {
    let masters = s.history().last().owners().map(|m| m.id);
    let masters: Vec<NodeId> = masters.filter(|id| !s.gone.contains(id)).collect();
    let probes = masters.iter().map(|i| s.propose(*i).expect("up"));
    let probes: Vec<_> = probes.collect();
    for _ in 0..40 {
        s.run_for(50);
        s.check_leases();
    }
    let answered = probes.iter().any(|id| s.chosen.contains_key(id));
    assert!(shut(s.history(), &s.logs()) && !answered, "{probes:?}");
    assert!(!s.was_covered(), "8.3: closed, after {:?}", s.covered);
    let raced = s.history().raced(&s.logs());
    count(s, if raced { RACED } else { SHUT });
}

/// each living master gets its writes decided, and none of them can remove a lost one
fn stays_unrepaired(s: &mut Sim) {
    let masters = s.history().last().owners().map(|m| m.id);
    let (lost, live): (Vec<_>, Vec<_>) = masters.partition(|id| s.gone.contains(id));
    let probes = live.iter().map(|i| s.propose(*i).expect("up"));
    let probes: Vec<_> = probes.collect();
    for _ in 0..40 {
        s.run_for(50);
        s.check_leases();
    }
    let answered = probes.iter().all(|id| s.chosen.contains_key(id));
    assert!(!s.was_covered(), "8.3: no repair, after {:?}", s.covered);
    assert!(
        unrepaired(s.history().last(), &s.logs()) && answered,
        "{probes:?}"
    );
    for (at, id) in live
        .iter()
        .flat_map(|at| lost.iter().map(move |id| (*at, *id)))
    {
        let result = s.change(at, Op::Remove { id });
        let refused = matches!(result, Err(ConfigRefusal::NoMajority(_)));
        assert!(refused, "{at} removes {id}: {result:?}");
    }
    count(s, UNREPAIRED);
}

fn finish(s: &mut Sim, op: &mut Operator) {
    s.heal();
    s.lazy_sync_ms = Some(50);
    let end = s.now + 60_000;
    let gone = s.gone.clone();
    loop {
        s.run_for(50);
        s.check_leases();
        if s.now >= end {
            if shut(s.history(), &s.logs()) {
                return stays_shut(s);
            }
            if unrepaired(s.history().last(), &s.logs()) {
                return stays_unrepaired(s);
            }
            let (rest, last) = (unrest(s), s.history().last());
            panic!("O8: without {gone:?} no end of the changes: {rest:?}, {last:?}");
        }
        op.start(s);
        let last = s.history().last().clone();
        // the removal of one can wait for that of another, so each of them has its turn
        let dead = last.members.iter().filter(|m| s.gone.contains(&m.id));
        let dead: Vec<NodeId> = dead.map(|m| m.id).collect();
        let turn = (s.now / 400) as usize % dead.len().max(1);
        let dead = dead.get(turn).copied();
        let learner = last.members.iter().find(|m| !m.voting).map(|m| m.id);
        let promoted = last.members.iter().any(|m| m.uid.is_some());
        let next = if let Some(id) = dead {
            Op::Remove { id }
        } else if let Some(id) = learner.filter(|id| usize::from(*id) < s.n()) {
            let uid = s.cfgs[id as usize].uid;
            Op::Promote { id, uid }
        } else if !promoted || learner.is_some() || op.absent.is_some() {
            if s.now >= op.next && learner.is_none() {
                op.next = s.now + 400;
                op.add(s);
            }
            continue;
        } else if unrest(s).is_none() {
            break;
        } else {
            continue;
        };
        if s.now >= op.next {
            op.next = s.now + 400;
            op.order(s, next);
            op.alone = None;
        }
    }
    let live: Vec<NodeId> = voters(s.history().last()).map(|m| m.id).collect();
    let masters = live.iter().filter(|i| !s.arbiter(**i)).collect::<Vec<_>>();
    let mut probes: Vec<_> = masters
        .iter()
        .map(|i| s.propose(**i).expect("up"))
        .collect();
    while !(probes.iter().all(|id| s.chosen.contains_key(id)) && unrest(s).is_none()) {
        s.run_for(50);
        assert!(
            s.now < end,
            "O8: {probes:?} have no answer: {:?}",
            unrest(s)
        );
        // a removal that was ordered before can come yet
        let member = |id| voters(s.history().last()).any(|m| m.id == id);
        probes.retain(|id: &EntryId| member(id.origin));
        for id in &mut probes {
            if s.rejected.contains(id) || s.unknown.contains(id) {
                *id = s.propose(id.origin).expect("up");
            }
        }
    }
    let live: Vec<NodeId> = voters(s.history().last()).map(|m| m.id).collect();
    for &i in &live {
        s.check_links(i, true);
    }
    s.check_changes_through(s.core(live[0]).cursor());
}

/// the arbiter is away while a third master gets its vote, the masters cut their logs, one of them is lost, and the
/// others start again and forget its reports. without one of the last three the arbiter comes back
#[test]
fn an_arbiter_that_missed_a_ring_shuts_it() {
    for missing in ["cut", "loss", "start", "nothing"] {
        let mut s = Sim::changing(2, super::DUAL, 8);
        s.run_for(400);
        assert!(s.arbiter(2));
        let (addr, kind) = (String::new(), Kind::Data);
        s.change(0, Op::Add { id: 3, addr, kind }).expect("added");
        s.start_candidate(uid(3));
        s.run_for(1_000);
        s.partition(&[2]);
        let promotion = Op::Promote { id: 3, uid: uid(3) };
        s.change(0, promotion).expect("promoted");
        s.run_for(2_000);
        s.propose(0);
        s.run_for(1_000);
        for i in [0, 1, 3].into_iter().filter(|_| missing != "cut") {
            s.cut_log(i, s.applied(i));
        }
        if missing != "loss" {
            s.lose(1);
        }
        for i in [0, 3].into_iter().filter(|_| missing != "start") {
            s.crash(i, 0);
        }
        s.heal();
        s.run_for(5_000);
        let (waits, logs) = (s.waits(), s.logs());
        let is_shut = missing == "nothing";
        assert_eq!(shut(s.history(), &logs), is_shut, "without {missing}");
        assert_eq!(waits == [2], is_shut, "without {missing}");
        assert_eq!(s.core(2).behind_bases().is_some(), is_shut);
    }
}

pub fn walk(seed: u64, size: u8) -> Seen {
    let lead = match seed % 512 {
        511 => 16_384,
        n if n % 16 == 7 => 512,
        n if n % 4 == 3 => 64,
        _ => 8,
    };
    let lead = crate::common::ahead::lead(lead);
    let mut r = Rng::new(seed ^ 0x9e0);
    let mut s = Sim::changing(seed, size, lead);
    s.run_for(400);
    let fifo = r.below(2) == 0;
    s.faults = Faults {
        min_delay: 1,
        max_delay: 2 + r.below(30),
        drop_ppm: if fifo { 0 } else { r.below(50_000) },
        dup_ppm: if fifo { 0 } else { r.below(40_000) },
        fifo,
    };
    s.lazy_sync_ms = [None, Some(20 + r.below(200)), Some(r.below(2_000))][r.below(3) as usize];
    s.merge_drains = r.below(2) == 0;
    s.rotate_logs = r.below(2) == 0;
    s.hold_ms = r.below(600);
    let mut op = Operator {
        next: s.now + r.below(200),
        rng: Rng::new(!seed),
        orders: Orders::default(),
        adds: 1 + r.below(3),
        absent: None,
        alone: None,
        trusts: (seed % 8 == 5).then_some((0, 0)),
    };
    if op.trusts.is_some() {
        // links of different length: what one of them skips or decides is late at the others
        let mut ways = Rng::new(seed);
        let way: Vec<u64> = (0..16)
            .map(|_| [0, 10, 60][ways.below(3) as usize])
            .collect();
        let ids = || 0..way.len();
        let links = ids().flat_map(|a| ids().map(move |b| (a, b)));
        s.slow = links
            .map(|(a, b)| ((a as NodeId, b as NodeId), way[a] + way[b]))
            .collect();
    }
    let mut until = 0;
    // the window of these walks lets a voter vote while it is behind
    let begins_behind = seed % 8 == 3;
    if begins_behind {
        behind(&mut s, &mut op);
    }
    if op.trusts.is_some() {
        grows_beside_an_arbiter(&mut s, &mut op, [3, super::DUAL].contains(&size));
    }
    s.run_until(s.now + 3_000, |s| chaos(s, &mut op, &mut r, &mut until));
    finish(&mut s, &mut op);
    let states = &s.history().states;
    let (grew, shrank, [pair, lone]) = steps(states);
    let light = (states.len() - 1 - grew - shrank) as u64;
    let new_arbiters = arbiters(states) as u64;
    let voter = |r: &&WalRecord| matches!(r, WalRecord::Joined { fence: 1.., .. });
    let joins = s.nodes.iter().flat_map(|n| &n.wal).filter(voter).count();
    let mut seen = std::mem::take(&mut s.seen);
    if begins_behind && let Some(shut) = seen.remove(SHUT) {
        seen.insert(SHUT_BEHIND, shut);
    }
    seen.extend([
        ("walks", 1),
        ("promotions", grew as u64),
        ("removals of a voter", shrank as u64),
        ("light changes", light),
        ("void changes", s.history().voids()),
        ("a pair between two changes", u64::from(pair)),
        ("one master and an arbiter", u64::from(lone)),
        ("promotions of an arbiter", new_arbiters),
        ("records of Joined after a promotion", joins as u64),
        ("crashes", s.crashes),
        ("stops", s.stops),
        ("stalls", s.stalls),
        ("entries", s.chosen.len() as u64),
        ("cuts", s.cuts),
    ]);
    seen
}

/// how often 10,000 walks have to meet what they are for: at least a tenth of what they met. 0: too rare for a floor
const FLOORS: [(&str, [u64; 4]); 37] = [
    ("promotions", [1_423, 1_731, 1_595, 1_519]),
    ("removals of a voter", [1_149, 1_325, 1_692, 1_731]),
    ("voters lost", [409, 379, 779, 964]),
    ("voters lost with an open ring", [70, 76, 232, 311]),
    ("answers without a warning", [5_409, 3_300, 4_900, 6_775]),
    ("voters lost by an answer", [74, 70, 60, 55]),
    ("origins lost by their answer", [29, 28, 9, 9]),
    ("second logs told", [10_175, 12_226, 19_643, 27_130]),
    ("a pair between two changes", [294, 693, 116, 6]),
    ("one master and an arbiter", [508, 133, 1, 0]),
    ("cuts of an arbiter", [7_775, 5_169, 5_884, 6_397]),
    ("jumps of an arbiter", [219, 308, 308, 288]),
    ("refused: a full arbiter", [128, 234, 1_483, 2_772]),
    (
        "refused: an arbiter begins too high",
        [1_940, 2_547, 2_241, 1_992],
    ),
    ("refused: another voter hears it", [129, 346, 1_025, 1_478]),
    ("promotions of an arbiter", [88, 568, 539, 529]),
    ("installs", [1_591, 2_015, 2_195, 2_079]),
    ("installs above the own promotion", [85, 153, 112, 75]),
    ("installs with a pending ring", [48, 103, 147, 134]),
    ("installs during a leave", [5, 23, 37, 25]),
    ("learners with a second disk", [112, 104, 67, 50]),
    ("crashes", [8_167, 8_970, 12_116, 15_253]),
    ("unsynced records lost", [1_341, 1_392, 2_295, 3_214]),
    ("stops", [1_620, 1_702, 2_442, 3_260]),
    ("cuts", [8_854, 13_382, 23_664, 33_474]),
    ("refused: no majority", [752, 1_445, 1_388, 1_372]),
    ("refused: behind", [970, 3_287, 6_817, 7_992]),
    // nearly all of them in the walks that begin with an arbiter behind
    (NO_LOG, [149, 330, 120, 46]),
    (BESIDE_A_LOST, [2_888, 1_696, 1_635, 1_360]),
    (
        "steps without a lease",
        [319_643, 398_335, 366_804, 337_983],
    ),
    (
        "steps with a full window",
        [296_483, 544_014, 1_522_810, 2_501_073],
    ),
    (
        "steps with open slots",
        [792_035, 1_123_997, 2_178_646, 3_160_865],
    ),
    (STARTS, [3_573, 4_247, 6_331, 8_708]),
    (OPENED, [757, 976, 1_533, 1_716]),
    (LIGHT, [2_074, 2_646, 3_361, 3_760]),
    (INSTALLS, [382, 557, 665, 579]),
    (PASSED, [69, 50, 49, 37]),
];

/// how often this may come in 9,900 walks of a size: n + 4 * sqrt(2n), four deviations of the difference of two such counts, and at
/// least 8. they gave 24, 50, 25 and 7, then 40, 34, 19 and 5, then 0, 5, 0 and 1, and at last 0, 0, 1 and 0. no ring that began
/// with two masters may lose its repair
pub const MOST: [(&str, [u64; 4]); 5] = [
    (RACED, [8; 4]),
    (SHUT, [52, 90, 54, 22]),
    (SHUT_BEHIND, [76, 67, 44, 18]),
    (UNREPAIRED, [0, 18, 8, 8]),
    (SETTLED, [8; 4]),
];

fn walks(size: u8, index: u64) {
    super::walk_seeds("growth", size, index, walk, &FLOORS, &MOST);
}

mod simulation_seeds_growth {
    super::super::grown_sizes!();
}
