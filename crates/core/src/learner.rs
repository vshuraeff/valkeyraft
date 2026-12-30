//! a node that gets the configuration from others: a new one has no
//! table and takes its first one from a member, and one that is far behind learns whom to link to now.
//!
//! what is learned here gives links and addresses, and the first table and the kind of a new node. every vote,
//! owner and majority comes from the own table, which only the delivered log changes.

use std::collections::BTreeSet;
use std::fmt;

use valkeyraft_proto::{Kind, Lineage, NO_NODE, NodeId, Slot};

use crate::arbiter::{Jump, Report, jump_base};
use crate::config::{Base, Birth, ConfigBase, ConfigState, First, Role};
use crate::peers::PeerRecord;
use crate::{Core, Msg, Output, Peer, Table, WalRecord, check_first};

/// why a node has no table yet
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoTable {
    /// no member has a link to this node and knows of its addition
    NotAdded,
    /// asked, and no answer yet
    Asked(NodeId),
    /// the newest configuration of this peer does not name this node
    NotLearner { peer: NodeId, role: Role },
    /// the peer named no history, or another one than the wal of this node has
    Lineage(NodeId),
    /// the log of the peer or its history begins above slot 0. the table comes with a base file (`Core::install`)
    Cut { peer: NodeId, base: Slot },
    /// no log can begin like that
    Fault { peer: NodeId, fault: String },
}

impl fmt::Display for NoTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NoTable::NotAdded => write!(f, "no member knows of an addition of this node"),
            NoTable::Asked(peer) => write!(f, "no answer from node {peer}"),
            NoTable::NotLearner { peer, role } => {
                write!(
                    f,
                    "node {peer} knows this node as {role:?} and not as a learner"
                )
            }
            NoTable::Lineage(peer) => write!(f, "node {peer} has another history or names none"),
            NoTable::Cut { peer, base } => write!(
                f,
                "node {peer} lets nobody begin below slot {base}, so this node needs a base file"
            ),
            NoTable::Fault { peer, fault } => write!(f, "node {peer} sent no first table: {fault}"),
        }
    }
}

/// what a peer said about itself in its last heartbeat on the present link. nothing here is a vote
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// of its wal. a promotion names it
    pub uid: u64,
    pub cursor: Slot,
    pub applied: Option<Slot>,
    /// of its log
    pub base: Slot,
    /// of the newest state that it has delivered
    pub epoch: u32,
}

/// the open `BaseReq`. it belongs to the link over which it went
#[derive(Clone, Copy, PartialEq, Eq)]
struct Question {
    peer: NodeId,
    at: u64,
    times: u32,
    /// a second answer changes nothing
    answered: bool,
}

#[derive(Default, PartialEq, Eq)]
pub(crate) struct Reports {
    question: Option<Question>,
    /// the newest configuration that a peer has told of, while the own table does not hold it
    report: Option<ConfigBase>,
    /// since when a peer names a newer configuration than this node knows
    behind: Option<u64>,
    /// nodes that no configuration here names, until their link ends or the own table passes their id
    guests: BTreeSet<NodeId>,
    /// what the last answer lacked
    refused: Option<NoTable>,
    /// what an answer said that this node is. it stays: a later answer is of a table past its removal, and the others
    /// can still need its votes below that
    kind: Option<Kind>,
}

fn kind_in<'a>(states: impl Iterator<Item = &'a ConfigState>, id: NodeId) -> Option<Kind> {
    let mut members = states.flat_map(|state| &state.members);
    members.find(|m| m.id == id).map(|m| m.kind)
}

impl Reports {
    /// the peers to link to beside those of the own table, without the guests
    fn members(&self) -> impl Iterator<Item = (NodeId, &str)> {
        self.report.iter().flat_map(|now| {
            let newest = now.newest().members.iter();
            // the ring that is still open there can have voters that the newest one has not
            let voters = newest.chain(now.current.voters());
            voters.map(|m| (m.id, m.addr.as_str()))
        })
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = NodeId> {
        self.members()
            .map(|(id, _)| id)
            .chain(self.guests.iter().copied())
    }

    /// whether the link of this node is all that brings it here
    pub(crate) fn is_guest(&self, id: NodeId) -> bool {
        self.guests.contains(&id) && self.members().all(|(member, _)| member != id)
    }

    pub(crate) fn addr(&self, id: NodeId) -> Option<&str> {
        let mut members = self.members();
        members
            .find(|(member, _)| *member == id)
            .map(|(_, addr)| addr)
    }

    /// each answer has another slot, and a peer that is behind can answer last
    fn is_news(&self, now: &ConfigBase) -> bool {
        let age = |base: &ConfigBase| (base.newest().epoch, base.at);
        self.report.as_ref().is_none_or(|known| {
            age(known) < age(now)
                && (&known.current, &known.pending) != (&now.current, &now.pending)
        })
    }

    /// what an answer tells, and whether it is news. an older one takes nothing back: the report says who votes and whom
    /// to link to, and what kind a new node is
    fn tell(&mut self, now: &ConfigBase) -> bool {
        let news = self.is_news(now);
        if news {
            self.report = Some(now.clone());
        }
        news
    }

    /// what the own table answers for itself: a report of an epoch that it holds, and a guest whose id it has
    /// passed, by its addition or by a later one. such a node is a member or it is none, whatever its link does
    pub(crate) fn settle(&mut self, newest: &ConfigState) {
        let old = |now: &mut ConfigBase| now.newest().epoch <= newest.epoch;
        if self.report.take_if(old).is_some() {
            self.question = None;
        }
        self.guests.retain(|id| *id >= newest.next_id);
    }

    /// nobody answers a question to a node that is no participant any more, also while its link is up
    pub(crate) fn ask_only(&mut self, participants: &BTreeSet<NodeId>) {
        self.question
            .take_if(|open| !participants.contains(&open.peer));
    }

    /// the answers come from one peer over one link: when that ends, the question starts again
    pub(crate) fn link_ended(&mut self, peer: NodeId) {
        self.question.take_if(|open| open.peer == peer);
    }
}

impl Core {
    /// the peer whose answer counts now
    #[cfg(test)]
    pub(crate) fn asks(&self) -> Option<NodeId> {
        let open = self.reports.question.filter(|open| !open.answered);
        open.map(|open| open.peer)
    }

    /// whether this node knows a configuration. without one it reads `Msg::Base` alone, and it says nothing
    /// but `Msg::BaseReq`
    pub(crate) fn has_table(&self) -> bool {
        !self.table.newest().members.is_empty()
    }

    /// what a node without a table waits for. none on every other node
    pub fn table_wait(&self) -> Option<NoTable> {
        if self.has_table() {
            return None;
        }
        let open = self.reports.question.filter(|open| !open.answered);
        let waits = open.map(|open| NoTable::Asked(open.peer));
        let waits = self.reports.refused.clone().or(waits);
        Some(waits.unwrap_or(NoTable::NotAdded))
    }

    /// an id has one kind for ever. a new node reads its own from the answers to its questions, until its log has
    /// the addition. none: no state that it has seen names it
    pub fn kind(&self) -> Option<Kind> {
        self.known_kind(self.cfg.me).or(self.reports.kind)
    }

    /// the kind of a node by the own table, or by what a peer has told of a newer one
    pub fn known_kind(&self, id: NodeId) -> Option<Kind> {
        let told = self.reports.report.iter().flat_map(ConfigBase::states);
        self.kind_of(id).or_else(|| kind_in(told, id))
    }

    /// the kind of a node that some state of the own table names. what a peer has told of the table is no part of it
    pub fn kind_of(&self, id: NodeId) -> Option<Kind> {
        kind_in(self.table.states.iter().map(|state| &state.config), id)
    }

    /// it votes, and it owns no slot, has no store and gives no client an answer
    pub(crate) fn arbiter(&self) -> bool {
        self.kind() == Some(Kind::Arbiter)
    }

    /// how far a peer is, a learner too
    pub fn progress(&self, peer: NodeId) -> Option<Progress> {
        let peer = self.peers.get(&peer).filter(|p| p.heartbeat_seen)?;
        Some(Progress {
            uid: peer.wal.unwrap_or_default(),
            cursor: peer.cursor,
            applied: peer.applied,
            base: peer.base,
            epoch: peer.epoch,
        })
    }

    /// for whom a `full` write waits, who counts for WAIT, and among whom the background reap goes to the
    /// lowest id. the view holds others too: learners, arbiters, nodes that retire and nodes that no table
    /// here names yet. nobody waits for one of them, nor for a voter that says that it is not born
    pub fn data_view(&self) -> impl Iterator<Item = NodeId> {
        let newest = self.table.newest();
        let owners = self.table.at(self.cursor).owners.iter().copied();
        let born = |id: NodeId| {
            if id == self.cfg.me {
                return self.born;
            }
            self.peers[&id].says.is_none_or(|(_, born)| born)
        };
        owners.filter(move |id| newest.has(*id) && self.view.contains(id) && born(*id))
    }

    /// the configuration at a slot from the base up to the cursor
    pub fn config_at(&self, slot: Slot) -> ConfigBase {
        assert!(
            self.base <= slot && slot <= self.cursor,
            "slot {slot} is not in [{}, {}]",
            self.base,
            self.cursor
        );
        self.table.base_at(slot)
    }

    /// the highest slot at which this node holds a change of the configuration. the void ones below the
    /// cursor count while the log has them
    pub(crate) fn config_seen(&self) -> Option<Slot> {
        let delivered = self.table.newest().config.decided_at();
        self.configs.last().copied().max(delivered)
    }

    pub(crate) fn on_base_req(&mut self, from: NodeId) {
        // after an offline recovery the log begins with slots of the old history
        let first = self.birth().map_or(0, |birth| birth.first.start);
        let base = Base {
            log: self.config_at(self.base.max(first)),
            now: self.config_at(self.cursor),
            birth: self.birth().cloned(),
            lineage: self.cfg.lineage,
        };
        self.send(from, Msg::Base(Box::new(base)));
    }

    /// a node that no table here names may keep its link while this node is lost: it has no table, or it
    /// hears nobody whose votes could give it a lease. then its peers can all have been replaced, and one of
    /// those that came after them dials it
    fn admits(&self, peer: NodeId, now: u64) -> bool {
        if peer == NO_NODE || self.removed() {
            return false;
        }
        let lost = self.joining() || !self.has_quorum(now);
        lost && self.table.newest().config.role(peer) == Role::Candidate
    }

    /// whether this node has a place for a peer, and makes one for a guest
    pub(crate) fn admit(&mut self, peer: NodeId, now: u64) -> bool {
        if !self.peers.contains_key(&peer) {
            if !self.admits(peer, now) {
                return false;
            }
            self.reports.guests.insert(peer);
            self.set_peers();
        }
        true
    }

    pub(crate) fn guest_left(&mut self, peer: NodeId) {
        if self.reports.guests.remove(&peer) {
            self.set_peers();
            self.update_view();
        }
    }

    /// asks for the table that this node lacks, or for the newest configuration when it is behind it. one
    /// question is open at a time, and it goes round among those that can answer
    pub(crate) fn ask_base(&mut self) {
        // r16: a removed node links to nobody new
        if self.removed() {
            return;
        }
        let lost = !self.has_table();
        let own = self.table.newest().config.epoch;
        let report = self.reports.report.as_ref();
        let known = report.map_or(own, |now| now.newest().epoch.max(own));
        // the first answer can be of a table past the removal of this node, and only one that is behind names it
        let asks_all = lost || self.kind().is_none();
        // a member tells its participants alone how it is, so a heartbeat says that the addition got there
        let able = |p: &Peer| p.heartbeat_seen && (asks_all || p.epoch > known);
        let others = self.peers.iter().filter(|(id, _)| **id != self.cfg.me);
        let able = others.filter(|(_, p)| able(p));
        // the answer gives an arbiter the place where it can go on
        let able: Vec<NodeId> = match self.jump_target() {
            Some(lowest) => vec![lowest],
            None => able.map(|(id, _)| *id).collect(),
        };
        let Some(&first) = able.first() else {
            self.reports.behind = None;
            return;
        };
        let since = *self.reports.behind.get_or_insert(self.now);
        // most changes get here by themselves within a round trip
        if !lost && self.now.saturating_sub(since) < self.cfg.wait(0) {
            return;
        }
        let open = self.reports.question;
        if open.is_some_and(|q| self.now.saturating_sub(q.at) < self.cfg.wait(q.times)) {
            return;
        }
        let next = able.iter().find(|id| open.is_some_and(|q| **id > q.peer));
        let peer = *next.unwrap_or(&first);
        self.reports.question = Some(Question {
            peer,
            at: self.now,
            times: open.map_or(0, |q| q.times + 1),
            answered: false,
        });
        self.send(peer, Msg::BaseReq);
    }

    /// the answer to the open question, and to no other one
    pub(crate) fn on_base(&mut self, from: NodeId, base: Base) {
        let open = self.reports.question;
        let Some(open) = open.filter(|open| open.peer == from && !open.answered) else {
            return;
        };
        if !self.has_table()
            && let Err(why) = self.take_table(from, &base)
        {
            if let Some(link) = self.links.get_mut(&from) {
                link.stranger = matches!(why, NoTable::NotLearner { .. });
            }
            // one of these members gives the file with the table
            if matches!(why, NoTable::Cut { .. }) && self.reports.tell(&base.now) {
                self.config_changed();
            }
            self.reports.refused = Some(why);
            // the next one is asked after the pause
            self.reports.question = Some(Question {
                answered: true,
                ..open
            });
            return;
        }
        // the newest state in hand decides below, and each voter of it is a peer. a report that is no news here goes
        self.reports.tell(&base.now);
        let mine = kind_in(base.now.states(), self.cfg.me);
        self.reports.kind = self.reports.kind.or(mine);
        self.config_changed();
        if self.kind().is_none() || self.jump_target().is_some() && !self.jump(base.log) {
            // a later answer can be the one, and the pause before it grows
            self.reports.question = Some(Question {
                answered: true,
                ..open
            });
            return;
        }
        self.reports.question = None;
        self.reports.behind = None;
    }

    /// the newest state by its epoch, and what is known of its voters: the one that an answer told of, and else that of
    /// the own table, which drops each report that is no newer (`settle`). an answer alone can be of a node that is
    /// behind, and the own table can miss a voter or name one that is removed
    fn in_hand(&self) -> (&ConfigState, Vec<Report<'_>>) {
        match &self.reports.report {
            Some(there) => (there.newest(), self.reports_for(there)),
            None => (&self.table.newest().config, self.reports()),
        }
    }

    /// for an arbiter whose cursor is below the base of each master that it hears: the one with the lowest base
    fn jump_target(&self) -> Option<NodeId> {
        if !self.arbiter() || self.removed() {
            return None;
        }
        let (newest, reports) = self.in_hand();
        match jump_base(newest, None, self.cursor, &reports) {
            Jump::Ask(lowest) => Some(lowest),
            _ => None,
        }
    }

    /// the arbiter goes on at the base of an answer, without the slots between: each master has them on its disk. to
    /// drop a full log takes most of a second, so `trim_arbiter` returns the old values. false: one of them is not
    /// known to, or the table is not of this log
    fn jump(&mut self, base: ConfigBase) -> bool {
        let (newest, reports) = self.in_hand();
        let next = jump_base(newest, Some(base.at), self.cursor, &reports);
        if next != Jump::Install || self.takes_base(&base).is_err() {
            return false;
        }
        let mut below = self.install(self.now, base, None);
        self.jumped.append(&mut below);
        true
    }

    /// a new node takes the history and the birth list, and with them the first table of the log and
    /// slot 0 as its base. the two stand in the wal before the table, and before any report of this node. all that
    /// follows comes with the log. a log that was cut gives the two and the members to link to, and a base file of
    /// this history the table and the data. an arbiter begins where that log begins, with the table alone
    fn take_table(&mut self, peer: NodeId, base: &Base) -> Result<(), NoTable> {
        let me = self.cfg.me;
        let newest = base.now.newest();
        let role = newest.role(me);
        if !matches!(role, Role::Learner | Role::ArbiterLearner) {
            return Err(NoTable::NotLearner { peer, role });
        }
        let known = self.cfg.lineage.or(base.lineage);
        let named = base.lineage.filter(|named| known == Some(*named));
        let (Some(lineage), Some(birth)) = (named, &base.birth) else {
            return Err(NoTable::Lineage(peer));
        };
        if birth.lineage(&self.cfg.cluster) != lineage {
            return Err(NoTable::Lineage(peer));
        }
        let lowest = base.log.at.max(birth.first.start);
        if lowest > 0 && role == Role::ArbiterLearner {
            // it needs no data, so the table is enough. the slots below are decided, and it never voted there
            let fault = match self.takes_base(&base.log) {
                Ok(()) if base.log.at < lowest => Err("the log begins in an older history".into()),
                taken => taken,
            };
            fault.map_err(|fault| NoTable::Fault { peer, fault })?;
            self.take_history(lineage, birth);
            // the links go by it at once
            self.reports.tell(&base.now);
            self.install(self.now, base.log.clone(), None);
            self.reports.refused = None;
            return Ok(());
        }
        if lowest > 0 {
            self.take_history(lineage, birth);
            // the list names the wals of the first voters, so no other process of these ids keeps its link
            self.judge_links();
            self.ask_file(lowest);
            return Err(NoTable::Cut { peer, base: lowest });
        }
        let first = &base.log.current;
        let checked = match check_first(
            &base.log,
            self.cfg.pair_first || birth.first.origin.is_some(),
        ) {
            Ok(()) if first.lead != base.now.newest().lead => {
                Err("the two states have different windows".into())
            }
            Ok(()) if first.role(me) != Role::Candidate => Err(format!(
                "node {me} is new, and the first state has used its id"
            )),
            Ok(()) if First::of(first, birth.first.origin) != birth.first => {
                Err("the birth list is of another first state".into())
            }
            checked => checked,
        };
        checked.map_err(|fault| NoTable::Fault { peer, fault })?;
        self.take_history(lineage, birth);
        self.persist(WalRecord::Base {
            base: 0,
            t_eff: Some(0),
            config: Some(base.log.clone()),
        });
        self.table = Table::new(vec![first.clone()]);
        self.reports.refused = None;
        // a Deliver from here on rests on the Base record, so it waits for its sync
        self.held_fresh = true;
        self.judge_links();
        Ok(())
    }

    fn take_history(&mut self, lineage: Lineage, birth: &Birth) {
        if self.cfg.lineage != Some(lineage) {
            self.cfg.lineage = Some(lineage);
            self.out.push(Output::Lineage(lineage));
        }
        if self.birth() != Some(birth) {
            self.remember(PeerRecord::Birth(birth.clone()));
        }
    }

    /// a peer whose state of an epoch differs from the one here has a wrong genesis, or one of the two has
    /// a defect. nothing that it said counts any more, and nothing that it says until the own table changes.
    /// a digest of 0 says nothing: a build before this one sent it
    pub(crate) fn has_other_table(&mut self, from: NodeId, epoch: u32, digest: u64) -> bool {
        let mut known = self.table.states[..self.table.judged].iter();
        let same = known.find(|state| state.config.epoch == epoch);
        if digest == 0 || same.is_none_or(|state| state.digest == digest) {
            return false;
        }
        self.on_link_down(from);
        if let Some(peer) = self.peers.get_mut(&from) {
            *peer = Peer {
                other_table: true,
                ..Peer::default()
            };
        }
        self.out.push(Output::OtherTable { peer: from, epoch });
        self.update_view();
        true
    }
}
