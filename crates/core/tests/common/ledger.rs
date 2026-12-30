//! the ledger of i1: one value for each slot. it rests on facts of the cluster, which are what a
//! majority has written, what has left a node and what a node has acted on, and never on what a node
//! says that it has decided. a fact counts for ever: no cut, crash or lost log takes one back

use std::collections::{BTreeMap, BTreeSet};

use valkeyraft_core::{Ballot, Heartbeat, Msg};
use valkeyraft_proto::{Entry, NodeId, Slot, Value};

/// what an `Entries` says, slot by slot
pub fn listed(entries: &[(Slot, Value)], noops: &[(Slot, Slot)]) -> Vec<(Slot, Value)> {
    let runs = noops.iter().flat_map(|(from, to)| *from..*to);
    let runs = runs.map(|slot| (slot, Value::Noop));
    let mut all: Vec<_> = entries.iter().cloned().chain(runs).collect();
    all.sort_by_key(|(slot, _)| *slot);
    all
}

/// the reasons a slot has its value
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fact {
    /// a majority of the voters has written an Accept with the value at this ballot
    Votes(Ballot),
    /// the owner skipped the slot, and its claim has left it or its own store has the slot
    Claim,
    /// a test injected a message of this node that says so
    Injected(NodeId),
    /// a Decide, an Entries or a Promise of this node said so
    Stated(NodeId),
    Delivered(NodeId),
    /// this node told the client of its entry
    Chosen(NodeId),
    /// a written Decided or Noops record of this node
    Recorded(NodeId),
}

impl Fact {
    /// whether it can come first. each other fact only follows from a decision
    fn decides(self) -> bool {
        matches!(self, Fact::Votes(_) | Fact::Claim | Fact::Injected(_))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Evidence {
    pub fact: Fact,
    pub at: u64,
}

pub struct Ledger {
    pub history: Option<super::changes::History>,
    nodes: u64,
    member_ids: Vec<NodeId>,
    /// of a ring without a history: an arbiter is none
    pub(super) owners: Vec<NodeId>,
    pub decided: BTreeMap<Slot, Value>,
    /// why, for each decided slot: each fact once, in the order of their first times
    pub facts: BTreeMap<Slot, Vec<Evidence>>,
    /// the one value of a ballot, and every node that has written it, for ever. an owner whose log is lost
    /// proposes nothing any more, so ballot 0 is no exception (a12)
    votes: BTreeMap<(Slot, Ballot), (Value, BTreeSet<NodeId>)>,
    /// by node: its own slots that its log claims as noop. no fact yet
    written: Vec<BTreeSet<Slot>>,
    /// by node: what its running core has decided beyond its log at the start. each fact is compared with
    /// it, and it is none
    known: Vec<BTreeMap<Slot, Value>>,
    /// by node: a range whose claim is in the ledger already, because each heartbeat repeats it
    claimed: Vec<(Slot, Slot)>,
}

impl Ledger {
    pub fn new(member_ids: Vec<NodeId>) -> Ledger {
        let nodes = member_ids.len();
        Ledger {
            history: None,
            nodes: nodes as u64,
            owners: member_ids.clone(),
            member_ids,
            decided: BTreeMap::new(),
            facts: BTreeMap::new(),
            votes: BTreeMap::new(),
            written: vec![BTreeSet::new(); nodes],
            known: vec![BTreeMap::new(); nodes],
            claimed: vec![(0, 0); nodes],
        }
    }

    pub fn owner(&self, slot: Slot) -> NodeId {
        match &self.history {
            Some(h) => h.owner(slot),
            None => self.owners[(slot % self.owners.len() as u64) as usize],
        }
    }

    pub fn owner_slots(
        &self,
        owner: NodeId,
        from: Slot,
        to: Slot,
    ) -> impl Iterator<Item = Slot> + use<> {
        let period = self.owners.len() as u64;
        let (slots, changed) = if let Some(history) = &self.history {
            // a skip can cover more than one ring.
            let changed: Vec<_> = (from..to).filter(|s| history.owner(*s) == owner).collect();
            (0..0, changed)
        } else {
            let rank = if self.owners.get(owner as usize) == Some(&owner) {
                Some(owner as usize)
            } else {
                self.owners.iter().position(|p| *p == owner)
            };
            let first = |rank: usize| from + (rank as u64 + period - from % period) % period;
            (rank.map_or(to, first)..to, Vec::new())
        };
        slots.step_by(period as usize).chain(changed)
    }

    /// each ballot at which a majority has written the value of this slot, and since when
    pub fn majorities(&self, slot: Slot) -> impl Iterator<Item = (Ballot, Evidence)> {
        let facts = self.facts.get(&slot).into_iter().flatten();
        facts.filter_map(|e| match e.fact {
            Fact::Votes(ballot) => Some((ballot, *e)),
            _ => None,
        })
    }

    /// the entries with their slots, from the highest slot down
    pub fn entries(&self) -> impl Iterator<Item = (Slot, &Entry)> {
        self.decided.iter().rev().filter_map(|(slot, v)| match v {
            Value::Entry(e) => Some((*slot, &**e)),
            _ => None,
        })
    }

    pub fn enter(&mut self, now: u64, slot: Slot, value: &Value, fact: Fact) {
        // an owner can lose its claim in a crash before the claim leaves. its log still has it, and
        // then the first that anybody learns of it is a statement or the own delivery
        if let Fact::Stated(i) | Fact::Delivered(i) = fact
            && *value == Value::Noop
            && self.written[i as usize].contains(&slot)
        {
            self.enter(now, slot, value, Fact::Claim);
        }
        if let Some(old) = self.decided.get(&slot) {
            assert!(
                old == value,
                "I1: slot {slot} is {value:?} by {fact:?} at t={now}, and {old:?} by {:?}",
                self.facts[&slot]
            );
        } else {
            assert!(
                fact.decides(),
                "I1: slot {slot} is {value:?} by {fact:?} at t={now}, a decision that nobody chose; votes: {:?}",
                self.ballots(slot)
            );
            self.compare_nodes(now, slot, value, fact);
            if let Value::Config(change) = value {
                self.history
                    .as_mut()
                    .expect("a changing ring")
                    .decided(slot, change);
            }
            self.decided.insert(slot, value.clone());
        }
        let facts = self.facts.entry(slot).or_default();
        if facts.iter().all(|e| e.fact != fact) {
            facts.push(Evidence { fact, at: now });
        }
    }

    fn ballots(&self, slot: Slot) -> Vec<(Ballot, &BTreeSet<NodeId>)> {
        let lowest = Ballot { round: 0, node: 0 };
        let votes = self.votes.range((slot, lowest)..(slot + 1, lowest));
        votes.map(|((_, b), (_, voters))| (*b, voters)).collect()
    }

    /// node i knows this decision and has not acted on it: it has to agree, and it enters nothing
    pub fn compare(&self, i: NodeId, slot: Slot, value: &Value) {
        if *value != Value::Noop {
            assert!(
                !self.written_claim(i, slot),
                "I1: node {i} knows slot {slot} as {value:?} after writing its own skip"
            );
        }
        if let Some(old) = self.decided.get(&slot) {
            assert!(
                old == value,
                "I1: node {i} knows slot {slot} as {value:?}, and it is {old:?} by {:?}",
                self.facts[&slot]
            );
        }
    }

    /// a new fact has to agree with what each node has decided already, in memory or by its own claim
    fn compare_nodes(&self, now: u64, slot: Slot, value: &Value, fact: Fact) {
        for (i, known) in self.known.iter().enumerate() {
            let skipped = self.written[i].contains(&slot).then_some(&Value::Noop);
            for old in known.get(&slot).into_iter().chain(skipped) {
                assert!(
                    old == value,
                    "I1: slot {slot} is {value:?} by {fact:?} at t={now}, and node {i} knows it as {old:?}"
                );
            }
        }
    }

    /// node i has decided this slot in its memory
    pub fn know(&mut self, i: NodeId, slot: Slot, value: &Value) {
        self.compare(i, slot, value);
        if let Some(old) = self.known[i as usize].insert(slot, value.clone()) {
            assert!(
                old == *value,
                "I1: node {i} decides slot {slot} as {value:?}, and it has decided it as {old:?}"
            );
        }
    }

    pub fn known(&self, i: NodeId, slot: Slot) -> Option<&Value> {
        self.known[i as usize].get(&slot)
    }

    /// the core of node i is gone
    pub fn forget(&mut self, i: NodeId) {
        self.known[i as usize].clear();
    }

    /// the owner's slots of a range with their values: unlisted ones are noop
    fn ranged(
        &self,
        owner: NodeId,
        (from, to): (Slot, Slot),
        values: &[(Slot, Value)],
    ) -> Vec<(Slot, Value)> {
        let value = |slot| {
            let listed = values.iter().find(|(s, _)| *s == slot);
            listed.map_or(Value::Noop, |(_, v)| v.clone())
        };
        let slots = self.owner_slots(owner, from, to);
        slots.map(|slot| (slot, value(slot))).collect()
    }

    /// node i has written an Accept
    pub fn vote(
        &mut self,
        now: u64,
        i: NodeId,
        ballot: Ballot,
        owner: NodeId,
        range: (Slot, Slot),
        values: &[(Slot, Value)],
    ) {
        for (slot, value) in self.ranged(owner, range, values) {
            let vote = self.votes.entry((slot, ballot));
            let (old, voters) = vote.or_insert_with(|| (value.clone(), BTreeSet::new()));
            assert!(
                *old == value,
                "I1: node {i} votes for {value:?} in slot {slot} at {ballot:?} and t={now}, and {voters:?} for {old:?}"
            );
            let voter = self.member_ids[i as usize];
            voters.insert(voter);
            let votes = voters.len();
            let count = match &self.history {
                Some(h) => {
                    let members = &h.at(slot).members;
                    assert!(
                        members.iter().any(|m| m.id == voter && m.voting),
                        "O5: vote of {i} at {slot}"
                    );
                    members.iter().filter(|m| m.voting).count()
                }
                None => self.nodes as usize,
            };
            if votes > count / 2 {
                self.enter(now, slot, &value, Fact::Votes(ballot));
            }
        }
    }

    pub(super) fn add_endpoint(&mut self, id: NodeId) {
        self.member_ids.push(id);
        self.written.push(BTreeSet::new());
        self.known.push(BTreeMap::new());
        self.claimed.push((0, 0));
    }

    /// node i has written that it skips its own slot
    pub fn write_claim(&mut self, i: NodeId, slot: Slot) {
        self.compare(i, slot, &Value::Noop);
        self.written[i as usize].insert(slot);
    }

    pub fn written_claim(&self, i: NodeId, slot: Slot) -> bool {
        self.written[i as usize].contains(&slot)
    }

    /// what a message of node `from` claims for its owner or states as decided. no core has to have
    /// sent an injected one
    pub fn message(&mut self, now: u64, from: NodeId, msg: &Msg, injected: bool) {
        let fact = if injected {
            Fact::Injected(from)
        } else {
            Fact::Stated(from)
        };
        let decided = match msg {
            Msg::Heartbeat(Heartbeat { skip, .. }) | Msg::Accepted { skip, .. } => {
                return self.claim(now, from, (skip.from, skip.to), injected);
            }
            Msg::Propose {
                slot, skip_from, ..
            } => return self.claim(now, from, (*skip_from, *slot), injected),
            Msg::Promise {
                owner,
                decided,
                noops,
                ..
            } => {
                let runs = noops.iter().filter(|(.., ballot)| ballot.is_none());
                let runs = runs.flat_map(|(from, to, _)| self.ranged(*owner, (*from, *to), &[]));
                decided.iter().cloned().chain(runs).collect()
            }
            Msg::Decide {
                owner,
                from,
                to,
                values,
            } => self.ranged(*owner, (*from, *to), values),
            Msg::Entries { entries, noops } => listed(entries, noops),
            // they name no decided value
            Msg::Nack { .. }
            | Msg::Prepare { .. }
            | Msg::Accept { .. }
            | Msg::AcceptedRange { .. }
            | Msg::Fetch { .. }
            | Msg::BaseReq
            | Msg::Base(_)
            | Msg::Leave { .. }
            | Msg::LeaveRefused { .. }
            | Msg::Compacted { .. }
            | Msg::Join { .. }
            | Msg::JoinAck { .. }
            | Msg::Leaving => return,
        };
        for (slot, value) in decided {
            self.enter(now, slot, &value, fact);
        }
    }

    /// a15: a claim is durable before it leaves
    fn claim(&mut self, now: u64, owner: NodeId, (from, to): (Slot, Slot), injected: bool) {
        let (first, end) = self.claimed[owner as usize];
        let known = first <= from && from <= end;
        let start = if known { end } else { from };
        for slot in self.owner_slots(self.member_ids[owner as usize], start, to) {
            let durable = self.written[owner as usize].contains(&slot);
            assert!(
                injected || durable || self.decided.contains_key(&slot),
                "I1: node {owner} claims slot {slot} at t={now} and has not written it"
            );
            self.enter(now, slot, &Value::Noop, Fact::Claim);
        }
        self.claimed[owner as usize] = if known {
            (first, end.max(to))
        } else {
            (from, to.max(from))
        };
    }
}
