//! the rules of a cluster of two masters and an arbiter, as pure functions of the
//! table of configurations and of what the heartbeats said, without a clock and a state of the core. at the end stand
//! the calls that the core makes of them.

use std::collections::{BTreeMap, BTreeSet};

use valkeyraft_proto::{ChangeId, ConfigChange, Kind, NodeId, Op, Slot, Value};

use crate::config::{ConfigBase, ConfigState, Role, named_uid};
use crate::peers::says_served;
use crate::{Core, Hold, Peer, SlotState, VALUE_BYTES, value_bytes};

/// what a node knows of one participant of its cluster. the node itself is one of them, and always in its view
#[derive(Clone, Copy, Debug, Default)]
pub struct Report<'a> {
    pub id: NodeId,
    pub in_view: bool,
    /// the highest `durable` of its wal that the participant or a voter of the view gave. none: nobody gave
    /// one, which is not slot 0
    pub durable: Option<Slot>,
    /// its last heartbeat, which counts only while it is in the view. none before the first one, and a
    /// participant can be in the view by then
    pub said: Option<Said<'a>>,
}

/// what the rules read from one heartbeat
#[derive(Clone, Copy, Debug, Default)]
pub struct Said<'a> {
    pub base: Slot,
    pub joined: bool,
    /// as in `Heartbeat::hears`
    pub hears: &'a [(NodeId, u8)],
}

/// the slot below which an arbiter can drop its log. `rings` are those that are open by its table, a
/// pending one included. `learner`: the arbiter is no voter yet
pub fn arbiter_base(
    rings: &[&ConfigState],
    learner: bool,
    own_durable: Slot,
    own_cursor: Slot,
    reports: &[Report],
) -> Slot {
    let mut base = own_durable;
    for ring in rings {
        for member in ring.members.iter().filter(|m| m.kind == Kind::Data) {
            let in_view = heard(reports, member.id).is_some();
            // a member without a report counts as slot 0
            let durable = durable(reports, member.id).unwrap_or(0);
            let counts = if member.voting {
                !learner || in_view
            } else {
                in_view && own_cursor.saturating_sub(durable) < ring.lead
            };
            if counts {
                base = base.min(durable);
            }
        }
    }
    base
}

/// the next step of an arbiter that can be behind every base
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Jump {
    /// it is not behind every base
    Stay,
    /// it asks this voter, whose base is the lowest one, for `Base`
    Ask(NodeId),
    /// a data voter is not known to hold what the jump would drop
    Wait,
    /// it installs the base of the answer
    Install,
}

/// without an answer, whether to ask and whom; with one, whether to install its base. `newest` is the newest state that
/// the arbiter has in hand, whatever the answer says of its own
pub fn jump_base(
    newest: &ConfigState,
    answer: Option<Slot>,
    cursor: Slot,
    reports: &[Report],
) -> Jump {
    let Some(at) = answer else {
        let voters = newest.owners().filter_map(|m| heard(reports, m.id));
        // an unknown base sorts first: nothing is proved about the cursor then
        return match voters.map(|r| (r.said.map(|s| s.base), r.id)).min() {
            Some((Some(base), lowest)) if cursor < base => Jump::Ask(lowest),
            _ => Jump::Stay,
        };
    };
    if cursor >= at {
        return Jump::Stay;
    }
    if newest.owners().all(|m| durable(reports, m.id) >= Some(at)) {
        Jump::Install
    } else {
        Jump::Wait
    }
}

/// why a promotion is refused
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromoteRefusal {
    /// this arbiter is not in the view
    NotHeard(NodeId),
    /// this arbiter is in the view and has sent no heartbeat yet, so its base is not known
    NoBase(NodeId),
    /// this arbiter starts above the durable cursor of this data member
    StartsAbove {
        arbiter: NodeId,
        base: Slot,
        member: NodeId,
        durable: Option<Slot>,
    },
}

/// whether the disk of a data member is known to hold all that the log of an arbiter begins above
fn meets(arbiter: NodeId, member: NodeId, reports: &[Report]) -> Result<(), PromoteRefusal> {
    let report = heard(reports, arbiter).ok_or(PromoteRefusal::NotHeard(arbiter))?;
    let base = report.said.ok_or(PromoteRefusal::NoBase(arbiter))?.base;
    let durable = durable(reports, member);
    if durable < Some(base) {
        return Err(PromoteRefusal::StartsAbove {
            arbiter,
            base,
            member,
            durable,
        });
    }
    Ok(())
}

/// what a promotion asks beside what each learner is asked. `id` is the learner and `kind` its kind
pub fn promote_allowed(
    rings: &[&ConfigState],
    id: NodeId,
    kind: Kind,
    reports: &[Report],
) -> Result<(), PromoteRefusal> {
    match kind {
        Kind::Arbiter => data_voters(rings).try_for_each(|member| meets(id, member, reports)),
        Kind::Data => arbiters(rings).try_for_each(|arbiter| meets(arbiter, id, reports)),
    }
}

/// what a promotion that is decided still lacks: until then the loss of one log can lose a write
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Uncovered {
    /// it begins above the cursor of the origin
    NotStarted,
    /// the newest ring has no such voter: another change takes it away
    Leaves,
    /// the new voter is not in the view, or has sent no heartbeat yet
    NotHeard,
    NotJoined,
    /// how far the disk of the new arbiter is known to hold the log, which is below the start
    Below(Option<Slot>),
    /// a log of an arbiter and one of a master
    Logs(PromoteRefusal),
    /// this node, the origin, is the only one that is known to hold all below the start of the ring
    OnlyLog(NodeId),
}

/// whether another voter of the ring than `me` is known to hold all below its start on its disk. the last slots of the
/// ring before it can be known to their owner alone, and with its disk they are lost for the others, which then need a
/// majority of that ring to go on. a word counts from the first heartbeat of the present link on. a voter that is
/// alone has nobody to ask
pub fn second_log(ring: &ConfigState, me: NodeId, reports: &[Report]) -> bool {
    let holds = |id| said(reports, id).is_some() && durable(reports, id) >= Some(ring.ring_start);
    let others = || ring.voters().map(|m| m.id).filter(|id| *id != me);
    others().next().is_none() || others().any(holds)
}

/// whether the promotion of `id`, which holds from slot `start` on, can be answered with +OK, and else what comes
/// first of all that it lacks. `cursor` is that of the origin `me`, and `rings` name `id` as a voter: the first one is
/// that at the cursor
pub fn promote_covered(
    rings: &[&ConfigState],
    me: NodeId,
    id: NodeId,
    kind: Kind,
    start: Slot,
    cursor: Slot,
    reports: &[Report],
) -> Result<(), Uncovered> {
    if cursor < start {
        return Err(Uncovered::NotStarted);
    }
    if !said(reports, id).ok_or(Uncovered::NotHeard)?.joined {
        return Err(Uncovered::NotJoined);
    }
    let own = durable(reports, id);
    if kind == Kind::Arbiter && own < Some(start) {
        return Err(Uncovered::Below(own));
    }
    arbiters(rings)
        .try_for_each(|arbiter| {
            data_voters(rings).try_for_each(|member| meets(arbiter, member, reports))
        })
        .map_err(Uncovered::Logs)?;
    // without an arbiter +OK says only what is in effect at the origin
    if arbiters(rings).next().is_some() && !second_log(rings[0], me, reports) {
        return Err(Uncovered::OnlyLog(me));
    }
    Ok(())
}

/// the voters of the view that say that they hear `id`
pub fn heard_by(
    state: &ConfigState,
    id: NodeId,
    reports: &[Report],
) -> impl Iterator<Item = NodeId> {
    let voters = state.voters().filter(move |m| m.id != id);
    voters
        .filter(move |m| {
            said(reports, m.id).is_some_and(|s| s.hears.iter().any(|(heard, _)| *heard == id))
        })
        .map(|m| m.id)
}

/// the voter that hears the data voter `target`, which this node does not hear. RING REMOVE of `target`
/// is refused here then
pub fn remove_refused(state: &ConfigState, target: NodeId, reports: &[Report]) -> Option<NodeId> {
    let data_voter = state.owners().any(|m| m.id == target);
    if !data_voter || heard(reports, target).is_some() {
        return None;
    }
    heard_by(state, target, reports).next()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Single,
    Pair,
    Dual,
    Ring,
}

/// by the voters of a state
pub fn shape(state: &ConfigState) -> Shape {
    let arbiter = state.voters().any(|m| m.kind == Kind::Arbiter);
    match (state.owners().count(), arbiter) {
        (3.., _) => Shape::Ring,
        (2, true) => Shape::Dual,
        (2, false) => Shape::Pair,
        _ => Shape::Single,
    }
}

/// the data voters that this node does not hear and another voter does
pub fn apart(state: &ConfigState, reports: &[Report]) -> Vec<NodeId> {
    let members = state.members.iter().map(|m| m.id);
    members
        .filter(|id| remove_refused(state, *id, reports).is_some())
        .collect()
}

/// the one exception of the check of a majority after a change, for the removal of a
/// lost voter: an arbiter counts although its cursor is below the `base` of the origin, when each data voter of
/// `next` holds what it will jump over. `cursor` is the word of `id`, as `alive_after` takes it
pub fn alive_behind_base(
    op: &Op,
    next: &ConfigState,
    id: NodeId,
    cursor: Option<Slot>,
    base: Slot,
    reports: &[Report],
) -> bool {
    matches!(op, Op::Remove { .. })
        && next.role(id) == Role::Arbiter
        && cursor.is_some_and(|at| at < base)
        && next.owners().all(|m| durable(reports, m.id) >= Some(base))
}

fn durable(reports: &[Report], id: NodeId) -> Option<Slot> {
    reports.iter().find(|r| r.id == id)?.durable
}

/// the report of a participant that is in the view
fn heard<'a, 'b>(reports: &'a [Report<'b>], id: NodeId) -> Option<&'a Report<'b>> {
    reports.iter().find(|r| r.id == id && r.in_view)
}

/// the last heartbeat of a participant that is in the view
fn said<'a>(reports: &[Report<'a>], id: NodeId) -> Option<Said<'a>> {
    heard(reports, id)?.said
}

fn data_voters(rings: &[&ConfigState]) -> impl Iterator<Item = NodeId> {
    rings.iter().flat_map(|r| r.owners()).map(|m| m.id)
}

fn arbiters(rings: &[&ConfigState]) -> impl Iterator<Item = NodeId> {
    let voters = rings.iter().flat_map(|r| r.voters());
    voters.filter(|m| m.kind == Kind::Arbiter).map(|m| m.id)
}

/// what a value takes on the heap. `value_bytes` counts the arguments, and the rest is measured: the lists of an
/// entry, and those of each command
fn heap_bytes(value: &Value) -> usize {
    let lists = match value {
        Value::Entry(entry) => 300 + 90 * entry.cmds.len(),
        _ => 0,
    };
    value_bytes(value) + lists
}

pub(crate) fn bytes_of(decided: &BTreeMap<Slot, Value>, open: &BTreeMap<Slot, SlotState>) -> u64 {
    let decided = decided.values().map(heap_bytes).sum::<usize>() as u64;
    decided + open.values().map(SlotState::bytes).sum::<u64>()
}

impl SlotState {
    /// an accept of round 0 and the proposal are one value
    fn bytes(&self) -> u64 {
        let accepted = self.accepted.as_ref();
        let other = accepted.is_none_or(|(ballot, _)| ballot.round != 0);
        let proposal = self.proposal.as_ref().filter(|_| other);
        let values = accepted.map(|(_, v)| v).into_iter().chain(proposal);
        // the state of the slot itself, also without a value
        (170 + values.map(heap_bytes).sum::<usize>().max(VALUE_BYTES)) as u64
    }
}

impl Peer {
    /// `durable` is 0 on a new link until it says one, and that is no report
    fn told_durable(&self) -> Option<Slot> {
        (self.heartbeat_seen || self.durable > 0).then_some(self.durable)
    }
}

impl Core {
    /// what this node knows of each participant. a report of another wal than the one that the table names
    /// counts for nothing. it is right for a ring of the own table alone: the cut and the orders judge only those
    pub(crate) fn reports(&self) -> Vec<Report<'_>> {
        self.reports_by(|id| self.named_uid(id), |id| self.is_asked(id))
    }

    /// the same for the voters of another table, which can be ahead of the own one. a promotion fixes the wal of a
    /// learner, and until then another process can take its place. so the link and the lists that are right by the own
    /// table can speak of a wal that is no voter there. and a voter there can be one that the own table does not know:
    /// its list can be the only word of a lost master. one that leaves counts too, as in the own table (`is_asked`)
    pub(crate) fn reports_for(&self, there: &ConfigBase) -> Vec<Report<'_>> {
        let named = |id| named_uid([&there.current, there.newest()], self.birth(), id);
        let gives = |id| {
            let voter = there.states().any(|s| s.voters().any(|m| m.id == id));
            voter && named(id).is_none_or(|uid| self.peers[&id].wal == Some(uid))
        };
        self.reports_by(named, gives)
    }

    /// named: the wal of an id. gives: whether the list of a peer in the view counts
    fn reports_by(
        &self,
        named: impl Fn(NodeId) -> Option<u64>,
        gives: impl Fn(NodeId) -> bool,
    ) -> Vec<Report<'_>> {
        let voters = self.view.iter().filter(|p| gives(**p));
        let lists: Vec<_> = voters.flat_map(|p| &self.peers[p].durables).collect();
        let report = |(id, peer): (&NodeId, _)| self.report(*id, peer, named(*id), &lists);
        self.peers.iter().map(report).collect()
    }

    /// without a name the wal of the link counts
    fn report<'a>(
        &self,
        id: NodeId,
        peer: &'a Peer,
        named: Option<u64>,
        lists: &[&(NodeId, u64, Slot)],
    ) -> Report<'a> {
        if id == self.cfg.me {
            let said = Said {
                base: self.base,
                joined: self.fence.is_some(),
                // what this node hears is in its view
                hears: &[],
            };
            return Report {
                id,
                in_view: true,
                // a base file on this disk has what lies below the base, also before the next idle sync. the record of
                // the base stands before the accept of any order that is judged by it, so one sync takes both
                durable: Some(self.durable.max(self.base)),
                said: Some(said),
            };
        }
        let named = named.or(peer.wal);
        let other = peer.wal.is_some() && peer.wal != named;
        let own = (peer.told_durable()).filter(|_| peer.wal.is_some_and(|wal| Some(wal) == named));
        let told = lists
            .iter()
            .filter(|(of, uid, _)| *of == id && Some(*uid) == named);
        let word = peer.word.filter(|_| peer.heartbeat_seen && !other);
        Report {
            id,
            in_view: self.view.contains(&id) && !other,
            durable: told.map(|(_, _, durable)| *durable).max().max(own),
            said: word.map(|(_, word)| Said {
                base: word.base,
                joined: word.joined,
                hears: peer.hears.as_deref().unwrap_or_default(),
            }),
        }
    }

    pub(crate) fn rings_at_cursor(&self) -> [&ConfigState; 2] {
        [self.table.at(self.cursor), self.table.newest()].map(|state| &state.config)
    }

    /// those at the cursor, and the last one of each removed voter that has not retired
    fn open_rings(&self) -> Vec<&ConfigState> {
        let open = self.retiring.values().filter(|r| !r.closed);
        let open = open.map(|r| &self.table.at(r.end - 1).config);
        self.rings_at_cursor().into_iter().chain(open).collect()
    }

    /// moves the base of an arbiter up as far as each master of an open ring holds the slots below on its disk, so that
    /// no answered write rests on a vote that is forgotten. nothing happens on another node. returns the values, as
    /// `trim` does, or those that a jump has passed: then the cut comes with the next call
    pub fn trim_arbiter(&mut self) -> BTreeMap<Slot, Value> {
        if !self.arbiter() || !self.has_table() {
            return BTreeMap::new();
        }
        if !self.jumped.is_empty() {
            return std::mem::take(&mut self.jumped);
        }
        let learner = self.role() == Role::ArbiterLearner;
        // by the own table, as the rings
        let (rings, reports) = (self.open_rings(), self.reports());
        let base = arbiter_base(&rings, learner, self.durable, self.cursor, &reports);
        self.trim_to(base, None)
    }

    /// for the heartbeats beside an arbiter: what each master and each new one said of its disk to this node itself
    pub(crate) fn durables(&self) -> Vec<(NodeId, u64, Slot)> {
        let rings = self.rings_at_cursor();
        let members = || rings.iter().flat_map(|ring| &ring.members);
        if !members().any(|m| m.kind == Kind::Arbiter) {
            return Vec::new();
        }
        let data = members().filter(|m| m.kind == Kind::Data).map(|m| m.id);
        let data: BTreeSet<NodeId> = data.collect();
        let told = |id: NodeId| {
            let peer = self.peers.get(&id)?;
            Some((id, peer.wal?, peer.told_durable()?))
        };
        data.into_iter().filter_map(told).collect()
    }

    /// the one that votes in the newest ring
    fn voting_arbiter(&self) -> Option<NodeId> {
        arbiters(&[&self.table.newest().config]).next()
    }

    /// what this node says itself in its heartbeats. `Seen` rests on the word of the arbiter itself, or two masters would
    /// keep each other on hold for ever
    pub fn hold(&self) -> Hold {
        match self.voting_arbiter() {
            Some(id) if id == self.cfg.me && self.full => Hold::Arbiter,
            Some(id) if self.view.contains(&id) && self.peers[&id].hold == Hold::Arbiter => {
                Hold::Seen
            }
            _ => Hold::None,
        }
    }

    /// the arbiter whose log is at its limit, by its own word or by that of a voter that heard it: a master takes no
    /// new entry then. a change of the configuration passes, because the removal of a lost master is the way out
    pub fn log_full(&self) -> Option<NodeId> {
        let arbiter = self.voting_arbiter()?;
        let says = |id: &NodeId| match self.peers[id].hold {
            Hold::Arbiter => *id == arbiter,
            Hold::Seen => self.is_asked(*id),
            Hold::None => false,
        };
        self.view.iter().any(says).then_some(arbiter)
    }

    /// the data voters that this node does not hear and another voter does
    pub fn apart(&self) -> Vec<NodeId> {
        let state = &self.table.newest().config;
        if state.owners().all(|m| self.view.contains(&m.id)) {
            return Vec::new();
        }
        apart(state, &self.reports())
    }

    /// the voters of the view that say that they hear `id`
    pub fn heard_by(&self, id: NodeId) -> Vec<NodeId> {
        heard_by(&self.table.newest().config, id, &self.reports()).collect()
    }

    /// the limit counts from `arbiter_log_bytes` on, and ends below nine tenths of it. the masters hear of both at once
    pub(crate) fn judge_limit(&mut self) {
        if !self.arbiter() {
            return;
        }
        let bytes = self.retained.unwrap_or_else(|| self.count_retained());
        self.retained = Some(bytes);
        let limit = self.cfg.arbiter_log_bytes;
        let end = if self.full { limit - limit / 10 } else { limit };
        self.say |= self.full != (bytes >= end);
        self.full = bytes >= end;
    }

    /// what the values in the log of an arbiter take: decided, accepted and proposed ones. none on another node, and
    /// after a start until the first call that brings a time. that comes before the first heartbeat, so a log that is
    /// full at the start is said at once
    pub fn retained_bytes(&self) -> Option<u64> {
        self.retained
    }

    /// the same, counted from all slots
    pub fn count_retained(&self) -> u64 {
        bytes_of(&self.decided, &self.slots)
    }

    /// the part of one slot, before a change of it. `recharge` follows the change
    pub(crate) fn charge(&self, s: Slot) -> u64 {
        if self.retained.is_none() {
            return 0;
        }
        let open = || self.slots.get(&s).map_or(0, SlotState::bytes);
        let decided = self.decided.get(&s);
        decided.map_or_else(open, |v| heap_bytes(v) as u64)
    }

    pub(crate) fn recharge(&mut self, s: Slot, before: u64) {
        let after = self.charge(s);
        if let Some(retained) = &mut self.retained {
            *retained = *retained + after - before;
        }
    }

    /// a voter out of the view counts when another one hears it and says that it has votes: up to where its disk
    /// holds the log
    pub(crate) fn reach_of_unheard(&self, id: NodeId, reports: &[Report]) -> Option<Slot> {
        self.is_served(id).then(|| durable(reports, id))?
    }

    /// whether a voter of the view says that it hears this one, and that it has votes and a majority
    fn is_served(&self, id: NodeId) -> bool {
        // the same voters whose lists `remove_refused` reads: a removed one that still runs is none of them
        let mut voters = self.table.newest().config.voters().map(|m| m.id);
        let served = |p: NodeId| {
            let list = self.peers.get(&p).filter(|_| self.view.contains(&p));
            let list = list.and_then(|peer| peer.hears.as_deref());
            list.is_some_and(|list| says_served(list, id))
        };
        voters.any(served)
    }

    /// a master of the newest ring that gives no votes as far as this node knows, for a promotion after which an
    /// arbiter votes. the arbiter can miss the change, and with the logs cut it needs the word of each master to jump
    /// into the new ring. what is known of a lost disk can cover the base of now, and not that of the next cut
    pub(crate) fn dead_master(&self, promoted: Kind) -> Option<NodeId> {
        if promoted == Kind::Data && self.voting_arbiter().is_none() {
            return None;
        }
        let mut masters = self.table.newest().config.owners().map(|m| m.id);
        masters.find(|id| self.is_dead(*id))
    }

    /// it gives no votes as far as this node knows
    fn is_dead(&self, id: NodeId) -> bool {
        let alive = match self.view.contains(&id) {
            true => self.present_word(id).is_some_and(|word| word.votes()),
            false => self.is_served(id),
        };
        id != self.cfg.me && !alive
    }

    /// after a removal that is refused for want of a majority: a dead voter whose removal this node would order now.
    /// of two lost masters one can be the only one of whose disk nobody knows, and an arbiter that waits counts
    /// again once no ring names that one
    pub fn removal_that_passes(&self) -> Option<NodeId> {
        let newest = &self.table.newest().config;
        let passes = |id: &NodeId| {
            let change = ConfigChange {
                id: ChangeId {
                    origin: self.cfg.me,
                    incarnation: 0,
                    seq: 0,
                },
                expects: newest.epoch,
                op: Op::Remove { id: *id },
            };
            self.judge_order(&change).is_ok()
        };
        let mut dead = newest.voters().map(|m| m.id).filter(|id| self.is_dead(*id));
        dead.find(passes)
    }

    /// for the reply to a promotion that is in effect: whether the new voter has joined, and no arbiter begins above
    /// what the disk of a master holds
    pub fn promote_covered(&self, id: NodeId) -> Result<(), Uncovered> {
        let kind = match self.table.newest().config.role(id) {
            Role::Member => Kind::Data,
            Role::Arbiter => Kind::Arbiter,
            _ => return Err(Uncovered::Leaves),
        };
        let start = self.votes_from(id).expect("the newest one names it");
        // by the own table, which names the new voter
        let (rings, reports) = (self.rings_at_cursor(), self.reports());
        let me = self.cfg.me;
        promote_covered(&rings, me, id, kind, start, self.cursor, &reports)
    }

    /// no other voter is known to hold all below the start of the ring at the cursor, so the loss of this node can end the
    /// cluster although the others are a majority of that ring
    pub fn only_log(&self) -> bool {
        let ring = &self.table.at(self.cursor).config;
        // most rings begin at slot 0, and this is asked in each turn
        ring.ring_start != 0 && !second_log(ring, self.cfg.me, &self.reports())
    }

    /// for the reply to each change that is in effect: the same for every voter of the ring at the cursor. one that is not
    /// heard comes first, because nothing more is known of it
    pub fn uncovered(&self) -> Option<(NodeId, Uncovered)> {
        let now = [&self.table.at(self.cursor).config];
        let voters = data_voters(&now).chain(arbiters(&now));
        let lacks = voters.filter_map(|id| Some((id, self.promote_covered(id).err()?)));
        let lacks = lacks.filter(|(_, why)| *why != Uncovered::Leaves);
        lacks.min_by_key(|(_, why)| *why != Uncovered::NotHeard)
    }

    /// beside an arbiter: whether this voter is not proved to hold what the ring counts on. a master needs all that the
    /// log of the arbiter begins above, and the arbiter all below the start of its vote. one that is not heard proves
    /// nothing, and without its word no master is proved
    pub fn unproved(&self, id: NodeId) -> bool {
        let rings = self.rings_at_cursor();
        // most rings have none, and this is asked in each turn
        let Some(arbiter) = arbiters(&rings).next() else {
            return false;
        };
        let reports = self.reports();
        if id == arbiter {
            return said(&reports, id).is_none() || durable(&reports, id) < self.votes_from(id);
        }
        data_voters(&rings).any(|voter| voter == id) && meets(arbiter, id, &reports).is_err()
    }

    /// the start of the first state here in which it is a voter
    fn votes_from(&self, id: NodeId) -> Option<Slot> {
        let states = self.table.states[..self.table.judged].iter();
        let mut states = states.map(|state| &state.config);
        Some(
            states
                .find(|state| state.voters().any(|m| m.id == id))?
                .start,
        )
    }
}

#[cfg(test)]
mod tests;
