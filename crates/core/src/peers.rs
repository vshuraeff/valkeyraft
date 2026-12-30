//! how two nodes know each other, and how the log of a voter begins (decisions.md a3 and a12). one rule stands
//! above all: a voter id belongs to one wal for ever. so each vote, claim and proposal of an id is that of one
//! log, and a node that lost its log is replaced through the log and never returns.
//!
//! nothing here reads a clock, a socket or a file. the caller gives facts, and gets a verdict and
//! the records to write. the server and the simulator both use it:
//! - `Links`: the connections of a peer and the votes that were heard of it. it lives as long as the
//!   process (rules `have_link`, `duplicate_id` and `rolled_back`)
//! - `Core::on_hello`: whether a wal is the one that this node knows for its id
//! - the birth: the voters of the first state agree on one list of their wals before any of them votes

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use valkeyraft_proto::{Lineage, NodeId};

use crate::config::{self, Birth, First};
use crate::{Core, Msg, Output, Peer, Standing, State, WalRecord};

/// the flags of an item of `Heartbeat::hears`, for the participant that it names. a receiver keeps
/// a bit that it does not know and does nothing about it
pub mod hears {
    /// the participant says that it has joined
    pub const JOINED: u8 = 1;
    /// it gives votes: it is born too
    pub const VOTES: u8 = 2;
    /// for a participant that said nothing yet: this starts no revocation and no removal
    pub const NEUTRAL: u8 = JOINED | VOTES;
    /// its own list shows no majority of voters: nobody chooses what it proposes
    pub const ALONE: u8 = 4;
}

/// r15: whether `id` and the voters that its list names are a majority of the ring
pub(crate) fn reaches_majority(id: NodeId, list: &[(NodeId, u8)], ring: &State) -> bool {
    let heard = |p| list.iter().any(|(q, _)| *q == p);
    let voters = ring.voters.iter().filter(|&&p| p == id || heard(p));
    voters.count() >= ring.majority
}

/// r15: whether the sender of a list says that a majority can choose what `owner` proposes
pub(crate) fn says_served(list: &[(NodeId, u8)], owner: NodeId) -> bool {
    let item = list.iter().find(|(p, _)| *p == owner);
    item.is_some_and(|(_, flags)| flags & (hears::VOTES | hears::ALONE) == hears::VOTES)
}

/// one wal of a node id, as its hello describes it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Life {
    /// random, made with the wal
    pub uid: u64,
    pub joined: bool,
    pub born: bool,
    /// the first state of its cluster. none on a new node that has no table yet
    pub first: Option<First>,
    /// none before its join, and on a new node before its table
    pub lineage: Option<Lineage>,
}

/// what a hello of the channel `link` says of the connection that it opens
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dial {
    /// random, made at each start of a process
    pub run: u64,
    /// counts the connections between this run and the receiver, whichever side dialed
    pub dial: u64,
    /// vote records that the wal has held since its uid was made
    pub votes: u64,
}

/// what a node writes about its peers and its own birth. each record is synced before anything that
/// follows it, whatever fsync is, and none is a vote
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerRecord {
    /// the one birth list of this wal
    Birth(Birth),
    /// the named wal of a voter has said that it has joined, and `born` when it said that too
    Said { peer: NodeId, uid: u64, born: bool },
    /// the table of this peer, or the own one, names another wal for the id of this node. nothing starts here
    /// any more
    Lost { peer: NodeId, named: u64 },
    /// a peer knows more of this wal than the wal does. nothing starts here any more
    RolledBack { peer: NodeId, why: Why },
}

/// how an older copy of a wal shows
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Why {
    /// it holds fewer votes than were heard of
    Votes { had: u64, seen: u64 },
    /// it has said more than it says now
    SaidLess,
    /// its cluster is born, so it had joined
    NoJoined,
}

impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Why::Votes { had, seen } => {
                write!(f, "the wal holds {had} votes, and {seen} were heard of")
            }
            Why::SaidLess => write!(f, "the wal has said more of its join than it says now"),
            Why::NoJoined => write!(f, "the wal has not joined, and its cluster is born"),
        }
    }
}

/// why a node takes no link from a hello. the order is the one of the checks
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// the two nodes begin with other first states
    FirstState,
    /// the two nodes have other histories
    Lineage,
    /// the id belongs to another wal
    LostLog {
        named: u64,
        /// the history of the refusing node, when that one is born. only then the refused wal is lost
        born: Option<Lineage>,
    },
    /// the open link leads to another process with this id
    DuplicateId { run: u64 },
    /// a late hello of a connection that has gone, or one that crossed the dial of this node
    HaveLink,
    /// no table here names the node, and this one needs no guest. no fault: the peer dials again, and is let in
    /// once it was added
    UnknownId,
    /// the wal of the peer is an older copy
    RolledBack(Why),
    /// the peer has said that its state of an epoch is another one than here, and the
    /// newest epoch here is still this one
    OtherTable { epoch: u32 },
}

impl Refusal {
    /// the reason word on the wire, in the log and in /status
    pub fn word(&self) -> &'static str {
        match self {
            Refusal::FirstState => "first_state",
            Refusal::Lineage => "lineage",
            Refusal::LostLog { .. } => "lost_log",
            Refusal::DuplicateId { .. } => "duplicate_id",
            Refusal::HaveLink => "have_link",
            Refusal::UnknownId => "unknown_id",
            Refusal::RolledBack(_) => "rolled_back",
            Refusal::OtherTable { .. } => "members",
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refusal::FirstState => write!(f, "the cluster of the peer begins with another state"),
            Refusal::Lineage => write!(f, "the peer has another history"),
            Refusal::LostLog { named, .. } => write!(f, "the id belongs to uid {named}"),
            Refusal::DuplicateId { run } => write!(f, "run {run} with this id has the link"),
            Refusal::HaveLink => write!(f, "another connection has the place of this one"),
            Refusal::UnknownId => write!(f, "no table here names the node"),
            Refusal::RolledBack(why) => write!(f, "{why}"),
            Refusal::OtherTable { epoch } => {
                write!(f, "another table of members, seen at epoch {epoch}")
            }
        }
    }
}

/// which side of a connection judges the hello of the other one
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// it reads the `Welcome` to its own dial
    Dialed,
    Accepted,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Link {
    /// run and dial of the last link, also after its end
    last: Option<(u64, u64)>,
    open: Option<Life>,
    /// a dial of this node is in flight
    dialing: bool,
    /// the highest votes that were heard of a joined life
    votes: VoteHistory,
}

/// r6: what the core knows of the last link of a node, whether it has a place in `Core::peers` or not. a link, its
/// end and what comes on it write this, and never a list of nodes: that can leave a node out and name it again
/// while its link stays. a node that nothing is known of has the default
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LinkState {
    /// it was refused, or a goodbye was its last word: what still comes of it counts for nothing. its end alone
    /// does not do this, because what came before the end can wait until after it
    pub deaf: bool,
    /// the node said `Leaving`, and nothing is heard of it since on a new link: it is out of the view
    pub left: bool,
    /// at the other end of the open link, from its hello
    pub life: Option<Life>,
    /// when it came up
    pub since: u64,
    /// the node has answered on it that its table does not name this node
    pub stranger: bool,
}

/// the highest vote count heard for the present joined WAL of a peer
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VoteHistory(Option<(u64, u64)>);

impl VoteHistory {
    pub fn retain_uid(&mut self, uid: u64) {
        self.0 = self.0.filter(|(known, _)| *known == uid);
    }

    pub fn hear(&mut self, uid: u64, joined: bool, votes: u64) {
        if joined {
            let seen = self.0.filter(|(known, _)| *known == uid);
            self.0 = Some((uid, seen.map_or(votes, |(_, seen)| seen.max(votes))));
        }
    }

    /// call only after the link rules prove that this stamp is newer
    pub fn check(self, uid: u64, had: u64) -> Result<(), Refusal> {
        if let Some((_, seen)) = self.0.filter(|(known, _)| *known == uid)
            && had < seen
        {
            return Err(Refusal::RolledBack(Why::Votes { had, seen }));
        }
        Ok(())
    }
}

/// the connections of the channel `link`, one for each peer, as this process remembers them
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Links {
    me: NodeId,
    peers: BTreeMap<NodeId, Link>,
}

impl Links {
    pub fn new(me: NodeId) -> Links {
        Links {
            me,
            peers: BTreeMap::new(),
        }
    }

    /// the verdict on a hello of the channel `link`: check the votes last, so
    /// nobody is condemned by the votes of another process. true: the open link of this peer has to end before
    /// the new one is up.
    ///
    /// | the open link belongs to | the hello | |
    /// |---|---|---|
    /// | the same run | a higher dial | replaces it |
    /// | the same run, also after the end of the link | a dial that is not higher | `HaveLink` |
    /// | another process | anything | `DuplicateId`, but for the next row |
    /// | another process that `gives_way` (`Core::gives_way`) | one that has joined | replaces it |
    /// | nobody | crosses a dial of this node, which has the lower id | `HaveLink` |
    pub fn judge(
        &self,
        peer: NodeId,
        side: Side,
        life: Life,
        dial: Dial,
        gives_way: bool,
    ) -> Result<bool, Refusal> {
        let link = self.peers.get(&peer).copied().unwrap_or_default();
        let same_run = link.last.filter(|(run, _)| *run == dial.run);
        if same_run.is_some_and(|(_, last)| dial.dial <= last) {
            return Err(Refusal::HaveLink);
        }
        if let (Some(_), Some((run, _)), None) = (link.open, link.last, same_run)
            && !(gives_way && life.joined)
        {
            return Err(Refusal::DuplicateId { run });
        }
        let crosses = link.dialing && side == Side::Accepted && self.me < peer;
        if link.open.is_none() && crosses {
            return Err(Refusal::HaveLink);
        }
        link.votes.check(life.uid, dial.votes)?;
        Ok(link.open.is_some())
    }

    /// this node dials the peer
    pub fn dialing(&mut self, peer: NodeId) {
        self.peers.entry(peer).or_default().dialing = true;
    }

    /// the dial came to nothing
    pub fn gave_up(&mut self, peer: NodeId) {
        self.peers.entry(peer).or_default().dialing = false;
    }

    /// a link that `judge` accepted is open. it is the only one of the peer
    pub fn opened(&mut self, peer: NodeId, life: Life, dial: Dial) {
        let link = self.peers.entry(peer).or_default();
        link.last = Some((dial.run, dial.dial));
        link.open = Some(life);
        link.dialing = false;
        link.votes.hear(life.uid, life.joined, dial.votes);
    }

    /// a heartbeat on the open link
    pub fn heard(&mut self, peer: NodeId, joined: bool, votes: u64) {
        let link = self.peers.entry(peer).or_default();
        if let Some(mut life) = link.open {
            life.joined |= joined;
            link.open = Some(life);
            link.votes.hear(life.uid, life.joined, votes);
        }
    }

    pub fn ended(&mut self, peer: NodeId) {
        self.peers.entry(peer).or_default().open = None;
    }
}

/// why a voter of the first state is not born yet
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wait {
    /// the first state has one voter. an empty log beside a backend with data would begin a cluster alone, so
    /// only an offline command makes such a one
    OnlyVoter,
    /// no open link shows a wal of these with the same first state
    NotHeard(Vec<NodeId>),
    /// it has asked, and these have not answered
    Answers(Vec<NodeId>),
    /// it has joined, and these have not said that they have
    NotJoined(Vec<NodeId>),
}

impl fmt::Display for Wait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Wait::OnlyVoter => write!(f, "a first start needs two voters or more"),
            Wait::NotHeard(peers) => write!(f, "no open link of nodes {peers:?}"),
            Wait::Answers(peers) => write!(f, "no answer to the join from nodes {peers:?}"),
            Wait::NotJoined(peers) => write!(f, "nodes {peers:?} have not said that they joined"),
        }
    }
}

/// what the core knows of the birth and of the logs of its peers
#[derive(Default, PartialEq, Eq)]
pub(crate) struct Joins {
    birth: Option<Birth>,
    /// the voters whose named wal has said that it joined, and whether it is born too
    said: BTreeMap<NodeId, bool>,
    /// `Lost` or `RolledBack`
    stopped: Option<PeerRecord>,
    /// a record of the birth or of a peer is not durable yet. true: `drain` has handed out the last one
    unsynced: Option<bool>,
    /// when the question went out last
    asked_at: Option<u64>,
    /// refusals of nodes that no table here names as voters, with the address of the node in the newest table. one
    /// counts when its node is a voter here
    pub(crate) early: BTreeMap<NodeId, (Refusal, Option<String>)>,
    /// an answer names the list, and nobody takes it back. so it counts whatever its link does
    answered: BTreeSet<NodeId>,
    wait: Option<Wait>,
}

/// the birth, and which wal counts for an id, as the core runs them
impl Core {
    /// what the wal holds of the birth and of the peers, after `recover`
    pub fn restore_birth(&mut self, records: impl IntoIterator<Item = PeerRecord>) {
        for record in records {
            self.note(record);
        }
    }

    fn note(&mut self, record: PeerRecord) {
        match record {
            PeerRecord::Birth(birth) => self.joins.birth = Some(birth),
            PeerRecord::Said { peer, born, .. } => {
                *self.joins.said.entry(peer).or_default() |= born;
            }
            PeerRecord::Lost { .. } | PeerRecord::RolledBack { .. } => {
                self.joins.stopped = Some(record);
            }
        }
    }

    pub(crate) fn remember(&mut self, record: PeerRecord) {
        self.joins.unsynced = Some(false);
        self.note(record.clone());
        self.out.push(Output::Remember(record));
    }

    /// what the hello of this node says. each word of it is durable before the hello leaves
    pub fn life(&self) -> Life {
        Life {
            uid: self.cfg.uid,
            joined: !self.joining(),
            born: self.born,
            first: self.first(),
            lineage: self.cfg.lineage,
        }
    }

    pub fn birth(&self) -> Option<&Birth> {
        self.joins.birth.as_ref()
    }

    /// whether the named wal of this voter has said that it joined, and whether it is born
    pub fn said(&self, peer: NodeId) -> Option<bool> {
        self.joins.said.get(&peer).copied()
    }

    /// this wal has given itself up: nothing but a new id comes after it
    pub fn stopped(&self) -> Option<&PeerRecord> {
        self.joins.stopped.as_ref()
    }

    /// why this voter of the first state is not born, as of the last tick. none on every other node
    /// (`table_wait`)
    pub fn join_wait(&self) -> Option<&Wait> {
        self.joins.wait.as_ref()
    }

    /// `config::named_uid` by all that this node knows
    pub fn named_uid(&self, id: NodeId) -> Option<u64> {
        let states = self.table.states[..self.table.judged].iter();
        // a trim keeps the state that names a voter until that one has retired
        config::named_uid(states.map(|state| &state.config), self.birth(), id)
    }

    /// whether the process at the other end of the open link gives it up for another one of its id that has joined
    /// (`Links::judge`). the birth list and a promotion in the own table name the wal of a voter, and then the uid tells
    /// the two apart. a new node has no table, and one that was away can have an old one. there a second process
    /// of a voter would keep the right one out. that one has not joined. it can have a history all the same, and wait
    /// for a table itself. nor does the first state tell: an empty process has it from its file.
    ///
    /// a process of a second cluster has joined there, and gives way when it does not name a new node. two of these
    /// could take the link in turn, so each keeps it for suspect_ms. in the history of this node only the right wal of
    /// an id joins, so that one stays, also while it has not heard of this node
    pub fn gives_way(&self, peer: NodeId) -> bool {
        let link = self.link(peer);
        let Some(life) = link.life else {
            return false;
        };
        let ours = || life.lineage.is_some() && life.lineage == self.history();
        let wrong = !life.joined || link.stranger && !ours();
        let rested = self.now.saturating_sub(link.since) >= self.cfg.suspect_ms;
        // a first voter without a list has answered nobody. who has joined did it with another wal of this id
        let unlisted = self.has_table() && self.cfg.lineage.is_none() && self.birth().is_none();
        wrong && rested && !unlisted && self.named_uid(peer).is_none()
    }

    pub(crate) fn first_voter(&self) -> bool {
        self.cfg.base.current.voters().any(|m| m.id == self.cfg.me)
    }

    fn first(&self) -> Option<First> {
        let own = || First::of(&self.cfg.first_state(), self.cfg.origin);
        let list = self.birth().map(|birth| birth.first);
        list.or_else(|| self.first_voter().then(own))
    }

    /// the history of this wal, or the one to which its birth list binds it
    fn history(&self) -> Option<Lineage> {
        // a hash of the list, and each heartbeat asks
        let list = || Some(self.birth()?.lineage(&self.cfg.cluster));
        self.cfg.lineage.or_else(list)
    }

    /// a12: this node gives no vote, no promise, no claim and no proposal. only a log that holds `Joined` and
    /// `Born` does, and none that has given itself up
    pub(crate) fn silent(&self) -> bool {
        self.joining() || !self.born || self.joins.stopped.is_some()
    }

    /// a link was opened, and this is the life at its other end. on a refusal the caller closes the
    /// link and tells the peer why (`on_refused`), but for `UnknownId`, which it keeps to itself. the core
    /// takes no message of the peer until the next hello. else as `on_link_up`, which knows no life: over
    /// such a link nobody joins. the caller has ordered the hellos of a peer before (`Links::judge`): an
    /// older one can say less than a newer one
    pub fn on_hello(&mut self, now_ms: u64, peer: NodeId, life: Life) -> Result<(), Refusal> {
        if peer == self.cfg.me || self.stopped().is_some() {
            return Ok(());
        }
        // until `link_up`: a refusal of any kind leaves it so
        self.deafen(peer, false);
        if !self.admit(peer, now_ms) {
            return Err(Refusal::UnknownId);
        }
        if self.peers[&peer].other_table {
            let epoch = self.table.newest().config.epoch;
            return Err(Refusal::OtherTable { epoch });
        }
        if let Err(refusal) = self.hear_life(peer, life) {
            self.on_link_down(peer);
            return Err(refusal);
        }
        self.link_up(now_ms, peer, Some(life));
        Ok(())
    }

    /// whether the wal at the other end is the one of its id, and what its words mean here. a word counts once it
    /// is recorded, so the record goes before all that rests on it
    pub(crate) fn hear_life(&mut self, peer: NodeId, life: Life) -> Result<(), Refusal> {
        if let (Some(ours), Some(theirs)) = (self.first(), life.first)
            && ours != theirs
        {
            return Err(Refusal::FirstState);
        }
        if let (Some(ours), Some(theirs)) = (self.cfg.lineage, life.lineage)
            && ours != theirs
        {
            return Err(Refusal::Lineage);
        }
        let named = self.named_uid(peer);
        if let Some(named) = named.filter(|named| *named != life.uid) {
            return Err(self.lost_log(named));
        }
        let said = self.said(peer).filter(|_| named.is_some());
        if said.is_some_and(|born| !life.joined || born && !life.born) {
            return Err(Refusal::RolledBack(Why::SaidLess));
        }
        let listed = self.birth().is_some_and(|birth| birth.uid(peer).is_some());
        if self.born && listed && !life.joined {
            return Err(Refusal::RolledBack(Why::NoJoined));
        }
        if life.lineage != self.history() {
            return Ok(());
        }
        if named.is_some() && life.joined && said != Some(life.born) {
            self.remember(PeerRecord::Said {
                peer,
                uid: life.uid,
                born: life.born,
            });
        }
        if !life.born {
            self.born_by_all();
        } else if !self.joining() || !self.first_voter() {
            self.be_born();
        } else {
            let why = Why::NoJoined;
            self.stop(PeerRecord::RolledBack { peer, why });
        }
        Ok(())
    }

    fn lost_log(&self, named: u64) -> Refusal {
        let born = self.cfg.lineage.filter(|_| self.born);
        Refusal::LostLog { named, born }
    }

    /// a12: each wal of the list has joined
    fn born_by_all(&mut self) {
        let Some(birth) = &self.joins.birth else {
            return;
        };
        let mut others = birth.uids.iter().filter(|(id, _)| *id != self.cfg.me);
        if !self.joining() && others.all(|(id, _)| self.joins.said.contains_key(id)) {
            self.be_born();
        }
    }

    /// `born` is said from this record alone, by a node that never was in a birth list too
    pub(crate) fn be_born(&mut self) {
        if !self.born {
            self.born = true;
            self.persist(WalRecord::Born);
            self.say = true;
        }
    }

    fn stop(&mut self, record: PeerRecord) {
        if self.stopped().is_none() {
            self.remember(record);
        }
    }

    /// a peer took no link from this node. the caller gives only the answer to the newest hello that this process
    /// made for that peer, as a dial or as an answer: another one can be older than what the peer has heard since.
    /// what the log says now is no measure for that, because an older copy goes on while the refusal is on its way.
    /// a learner or a guest ends no log: RING ADD can bring in any host. its word waits until the table here gives
    /// it a vote, which is before this node can vote in a ring with it
    pub fn on_refused(&mut self, now_ms: u64, peer: NodeId, refusal: Refusal) {
        self.enter(now_ms);
        if self.may_judge(peer) {
            self.hear_refusal(peer, refusal);
        } else if self.joins.early.len() < config::MAX_MEMBERS {
            let there = self.address(peer);
            self.joins.early.insert(peer, (refusal, there));
        }
    }

    fn address(&self, id: NodeId) -> Option<String> {
        let mut members = self.table.newest().config.members.iter();
        let member = members.find(|member| member.id == id);
        member.map(|member| member.addr.clone())
    }

    /// whether a refusal of this peer can end the service here: it is a voter of an open ring, or no table here
    /// tells who is one
    pub fn may_judge(&self, peer: NodeId) -> bool {
        let rings = [self.table.at(self.cursor), self.table.newest()];
        let votes = |ring: &State| ring.config.voters().any(|voter| voter.id == peer);
        !self.has_table() || rings.into_iter().any(votes)
    }

    fn hear_refusal(&mut self, peer: NodeId, refusal: Refusal) {
        match refusal {
            // a peer of another history says nothing about this wal, nor does one that is not born
            Refusal::LostLog {
                named,
                born: Some(lineage),
            } if self.history().is_none_or(|own| own == lineage) => {
                self.stop(PeerRecord::Lost { peer, named });
            }
            // the hello can be older than the join of this node
            Refusal::RolledBack(Why::NoJoined) if !self.joining() => {}
            Refusal::RolledBack(why) => self.stop(PeerRecord::RolledBack { peer, why }),
            _ => {}
        }
    }

    /// the open link ends by what the peer says now, or by what the own table says of it
    pub(crate) fn refuse(&mut self, peer: NodeId, refusal: Refusal) {
        self.on_link_down(peer);
        self.deafen(peer, false);
        self.out.push(Output::Refused { peer, refusal });
    }

    /// b2: the table can name other wals than those that the peers here are of, and another one than this. the
    /// hello of each was judged by an older table
    pub(crate) fn judge_links(&mut self) {
        let (me, uid) = (self.cfg.me, self.cfg.uid);
        if let Some(named) = self.named_uid(me).filter(|named| *named != uid) {
            self.stop(PeerRecord::Lost { peer: me, named });
        }
        for (peer, (refusal, there)) in std::mem::take(&mut self.joins.early) {
            let now = self.address(peer);
            // behind another address there can be another host. so what the wrong one said goes with its address
            if there.is_some() && there != now {
                continue;
            }
            if self.may_judge(peer) {
                self.hear_refusal(peer, refusal);
            } else if now.is_some() || peer >= self.table.newest().config.next_id {
                // an id that is passed and names no member comes to no ring any more
                self.joins.early.insert(peer, (refusal, now));
            }
        }
        let peers = self.peers.iter().filter_map(|(id, p)| {
            // a node that has its place only now said nothing there yet
            let wal = self.link(*id).life.map(|life| life.uid).or(p.wal)?;
            Some((*id, wal, self.named_uid(*id)?))
        });
        let wrong: Vec<_> = peers.filter(|(_, wal, named)| wal != named).collect();
        for (id, _, named) in wrong {
            if self.link(id).life.is_some() {
                self.refuse(id, self.lost_log(named));
            }
            if let Some(peer) = self.peers.get_mut(&id) {
                peer.is_of(named);
            }
        }
    }

    /// a12: both ends have the same history. over any other link go the words of the birth and the first table
    pub(crate) fn linked(&self, peer: NodeId) -> bool {
        let life = self.link(peer).life;
        life.is_none_or(|life| life.lineage == self.cfg.lineage)
    }

    /// whether the hello of the open link named the history of this node, so that what the peer says of its slots is
    /// said of the slots here. not before the hello, and two nodes without a history have none in common
    pub fn same_history(&self, peer: NodeId) -> bool {
        let named = self.link(peer).life.and_then(|life| life.lineage);
        named.is_some() && named == self.cfg.lineage
    }

    /// the link to the peer has ended, and with it all that the peer reported on it: no report of an ended
    /// link counts as one of the present link, and an answer that waits is not sent.
    ///
    /// the core has no stamp for a link: the caller drops what still waits of the ended one before it gives
    /// the hello of the next.
    ///
    /// six things outlive the link. `last_heard`: the silence of the peer counts from there. `word`: the
    /// lease counts it for lease_ms, and the duty does not move for a short break. `says`: it is said
    /// of a wal that stays. `LinkState::deaf` and `left`: until the next link, see `on_leaving`. `durable`:
    /// what is on its disk stays there, and a ring can close while it is away; until the next hello. and none
    /// of the reports counts for another wal of the id (`Peer::is_of`)
    pub fn on_link_down(&mut self, peer: NodeId) {
        if let Some(link) = self.links.get_mut(&peer) {
            link.life = None;
        }
        self.end_link(peer);
        self.guest_left(peer);
    }

    pub(crate) fn link(&self, peer: NodeId) -> LinkState {
        self.links.get(&peer).copied().unwrap_or_default()
    }

    /// nothing of the peer counts from here on until the next link. left: its last word was a goodbye
    pub(crate) fn deafen(&mut self, peer: NodeId, left: bool) {
        let link = self.links.entry(peer).or_default();
        (link.deaf, link.life) = (true, None);
        link.left |= left;
    }

    pub(crate) fn end_link(&mut self, peer: NodeId) {
        let Some(other) = self.peers.get_mut(&peer) else {
            return;
        };
        let durable = other.durable;
        other.reset();
        other.durable = durable;
        other.question = false;
        // what waited there is lost
        other.queued = 0;
        // the question that went over it too
        self.joins.asked_at = None;
        self.reports.link_ended(peer);
        // nobody answers it
        self.fetch = self.fetch.filter(|f| f.peer != peer);
    }

    /// r6: the planned stop of the peer. its link ends for this node, and with it the two that an ended link
    /// keeps for a while: the time when it was heard, and its word for the lease. so it is silent at once, and
    /// the end of this call starts the revocation of its slots.
    ///
    /// only the next link brings it back, and there the hello or the first message, as on each new link. the
    /// time of arrival cannot tell: a heartbeat of before can come later. the uid cannot either: a node keeps
    /// it over a restart. so a repeated `Leaving` changes nothing, and one that is late costs one revocation at
    /// most: its link was the last one, and the next one ends what it said
    pub(crate) fn on_leaving(&mut self, peer: NodeId) {
        self.on_link_down(peer);
        if let Some(other) = self.peers.get_mut(&peer) {
            (other.last_heard, other.word) = (None, None);
        }
        // the lists of the others are older than this word
        for list in self.peers.values_mut().filter_map(|p| p.hears.as_mut()) {
            list.retain(|(id, _)| *id != peer);
        }
        self.update_view();
    }

    /// the participants of the view, each with what it said last about its join, its birth and its own list
    pub(crate) fn hears(&self) -> Vec<(NodeId, u8)> {
        let others = self.view.iter().filter(|p| **p != self.cfg.me);
        let flags = |peer: &Peer| {
            let alone = if peer.alone { hears::ALONE } else { 0 };
            match peer.says {
                Some((true, true)) | None => hears::NEUTRAL | alone,
                Some((joined, _)) => alone | if joined { hears::JOINED } else { 0 },
            }
        };
        others.map(|p| (*p, flags(&self.peers[p]))).collect()
    }

    /// a12: a voter of the first state that has no log yet writes its birth list and asks each wal of it.
    /// `may_join` false: it writes and asks nothing now
    pub(crate) fn first_start(&mut self, may_join: bool) {
        self.joins.wait = None;
        if self.born || self.stopped().is_some() || self.removed() || !self.first_voter() {
            return;
        }
        let voters = self.cfg.base.current.voters().map(|m| m.id);
        let mut others: Vec<NodeId> = voters.filter(|id| *id != self.cfg.me).collect();
        if others.is_empty() {
            self.joins.wait = Some(Wait::OnlyVoter);
            return;
        }
        if !self.joining() {
            others.retain(|id| self.said(*id).is_none());
            self.joins.wait = Some(Wait::NotJoined(others));
            return;
        }
        if self.birth().is_none() {
            match self.shown() {
                Err(silent) => {
                    self.joins.wait = Some(Wait::NotHeard(silent));
                    return;
                }
                Ok(birth) if may_join => self.remember(PeerRecord::Birth(birth)),
                Ok(_) => return,
            }
        }
        let birth = self.joins.birth.clone().expect("it is written");
        others.retain(|id| !self.joins.answered.contains(id));
        let asked = self.joins.asked_at;
        if may_join && asked.is_none_or(|at| self.now.saturating_sub(at) >= self.cfg.heartbeat_ms) {
            self.joins.asked_at = Some(self.now);
            for &peer in &others {
                let life = self.link(peer).life;
                if life.is_some_and(|life| birth.uid(peer) == Some(life.uid)) {
                    let birth = birth.clone();
                    self.send(peer, Msg::Join { birth });
                }
            }
        }
        self.joins.wait = Some(Wait::Answers(others));
    }

    /// a12: the list that the open links show now, or the voters that they do not show
    fn shown(&self) -> Result<Birth, Vec<NodeId>> {
        let first = First::of(&self.cfg.first_state(), self.cfg.origin);
        let (mut uids, mut silent) = (Vec::new(), Vec::new());
        for id in self.cfg.base.current.voters().map(|m| m.id) {
            let life = self.link(id).life;
            match life.filter(|life| life.first == Some(first)) {
                _ if id == self.cfg.me => uids.push((id, self.cfg.uid)),
                Some(life) => uids.push((id, life.uid)),
                None => silent.push(id),
            }
        }
        if silent.is_empty() {
            Ok(Birth { first, uids })
        } else {
            Err(silent)
        }
    }

    /// a12: the question of a wal that this node has in the same list. without a list it writes that one, when
    /// its own links show it. a wal that has said `joined` gets no second answer: it asks as an older copy
    pub(crate) fn on_join(&mut self, from: NodeId, birth: Birth) {
        let uid = self.link(from).life.map(|life| life.uid);
        let same = match self.birth() {
            Some(own) => *own == birth,
            None => self.first_voter() && self.shown().as_ref() == Ok(&birth),
        };
        if !same || uid.is_none() || birth.uid(from) != uid || self.said(from).is_some() {
            return;
        }
        if self.birth().is_none() {
            self.remember(PeerRecord::Birth(birth));
        }
        self.peers.get_mut(&from).expect("member").question = true;
        self.answer_joins();
    }

    /// b4: no early output rests on the word of a peer before its record is durable
    pub(crate) fn unsynced_word(&self) -> bool {
        self.joins.unsynced.is_some()
    }

    /// `drain` gave out the records
    pub(crate) fn records_drained(&mut self) {
        self.joins.unsynced = self.joins.unsynced.map(|_| true);
    }

    /// the records that were drained are durable. true: an answer waits in `drain`
    pub(crate) fn records_synced(&mut self) -> bool {
        self.joins.unsynced.take_if(|drained| *drained);
        self.answer_joins()
    }

    fn answer_joins(&mut self) -> bool {
        let Some(birth) = &self.joins.birth else {
            return false;
        };
        if self.joins.unsynced.is_some() {
            return false;
        }
        let birth = birth.lineage(&self.cfg.cluster);
        let peers = self.peers.iter_mut();
        let asked = peers.filter_map(|(id, p)| std::mem::take(&mut p.question).then_some(*id));
        let asked: Vec<NodeId> = asked.collect();
        for &peer in &asked {
            self.send(peer, Msg::JoinAck { birth });
        }
        !asked.is_empty()
    }

    /// a12: with the answer of each other wal of the list this one joins
    pub(crate) fn on_join_ack(&mut self, from: NodeId, named: Lineage) {
        let Some(birth) = &self.joins.birth else {
            return;
        };
        let listed = birth.uid(from).is_some() && birth.uid(self.cfg.me) == Some(self.cfg.uid);
        if !self.joining() || !listed || birth.lineage(&self.cfg.cluster) != named {
            return;
        }
        self.joins.answered.insert(from);
        let mut others = birth.uids.iter().filter(|(id, _)| *id != self.cfg.me);
        if !others.all(|(id, _)| self.joins.answered.contains(id)) {
            return;
        }
        let (fence, round) = (birth.first.start, self.max_round);
        if self.cfg.lineage != Some(named) {
            self.cfg.lineage = Some(named);
            self.out.push(Output::Lineage(named));
        }
        self.persist(WalRecord::Joined { fence, round });
        self.join(fence, round);
        self.born_by_all();
    }

    /// the node has delivered its own promotion, which names this wal. it was a learner from its
    /// first record on, so no vote and no proposal of it is lost: it asks nobody
    pub(crate) fn join_by_promotion(&mut self) {
        let (me, uid) = (self.cfg.me, self.cfg.uid);
        let mut states = self.table.states[..self.table.judged].iter();
        let named = |m: &config::Member| m.id == me && m.voting && m.uid == Some(uid);
        let first = states.find(|state| state.config.members.iter().any(named));
        let Some(first) = first.filter(|_| self.joining()) else {
            return;
        };
        let (fence, round) = (first.config.start, self.max_round);
        // the promotion was decided, so there was a birth. an install can pass all else that would tell of it, and
        // a ring that needs this vote decides nothing more
        self.be_born();
        self.persist(WalRecord::Joined { fence, round });
        self.join(fence, round);
        self.say = true;
    }
}

impl Peer {
    /// r7: the last heartbeat and the uid of its wal, as long as the lease counts it
    pub(crate) fn fresh_word(&self, now: u64, lease_ms: u64) -> Option<(Standing, Option<u64>)> {
        let (_, word) = self
            .word
            .filter(|(at, _)| now.saturating_sub(*at) <= lease_ms)?;
        Some((word, self.wal))
    }

    /// it has said that it gives no votes
    pub(crate) fn says_silent(&self) -> bool {
        self.says.is_some_and(|(joined, born)| !(joined && born))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ConfigState;
    use crate::{Ballot, CoreConfig, Heartbeat, RejectReason};
    use valkeyraft_proto::Value;

    const UIDS: [u64; 3] = [10, 20, 30];

    fn life(uid: u64, joined: bool) -> Life {
        Life {
            uid,
            joined,
            born: false,
            first: None,
            lineage: None,
        }
    }

    fn dial(run: u64, dial: u64, votes: u64) -> Dial {
        Dial { run, dial, votes }
    }

    /// node 1 judges, and each row begins with a link of run 10 with dial 5
    #[test]
    fn one_link_for_each_peer() {
        let duplicate = Err(Refusal::DuplicateId { run: 10 });
        let late = Err(Refusal::HaveLink);
        for (open, uid, came, verdict) in [
            // the same process, whichever side dials
            (true, 7, dial(10, 6, 0), Ok(true)),
            (false, 7, dial(10, 6, 0), Ok(false)),
            (true, 7, dial(10, 5, 0), late),
            // a late hello after the end of its link
            (false, 7, dial(10, 4, 0), late),
            // the next process
            (false, 7, dial(11, 1, 0), Ok(false)),
            (true, 7, dial(11, 1, 0), duplicate),
            (true, 8, dial(11, 1, 0), duplicate),
        ] {
            let mut links = Links::new(1);
            links.opened(2, life(7, true), dial(10, 5, 0));
            if !open {
                links.ended(2);
            }
            for side in [Side::Dialed, Side::Accepted] {
                let found = links.judge(2, side, life(uid, false), came, false);
                assert_eq!(found, verdict, "{open} {uid} {came:?}");
            }
        }
    }

    /// a node cannot tell the wals of a voter by their uids when its list and its table do not name one. a process that
    /// has not joined gives way to one that has, and so does one that does not name this node. but in the history of
    /// this node a joined wal is the right one. a node that names the wals goes by the uid alone
    #[test]
    fn a_process_gives_way_on_a_node_that_names_no_wal() {
        let of = |uid, joined, lineage| Life {
            // the empty one has the file of the first start
            first: Some(First::of(&table(), None)),
            lineage,
            ..life(uid, joined)
        };
        let ours = Some(lineage());
        let duplicate = Err(Refusal::DuplicateId { run: 10 });
        for (gives_way, joined, history, verdict) in [
            (true, true, ours, Ok(true)),
            (false, true, ours, duplicate),
            // else two that both wait for a table take the link in turn
            (true, false, ours, duplicate),
            (true, false, None, duplicate),
        ] {
            let mut links = Links::new(9);
            links.opened(2, of(7, false, ours), dial(10, 5, 0));
            let came = of(8, joined, history);
            let found = links.judge(2, Side::Accepted, came, dial(11, 1, 0), gives_way);
            assert_eq!(found, verdict, "{gives_way} {joined} {history:?}");
        }
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Knows {
            Nothing,
            /// of a log that was cut, and no table
            List,
            /// a voter that was away: its table is older than the promotion of 4
            Table,
        }
        use Knows::{List, Nothing, Table};
        // the peer that has the link: whether it has joined, its history, and whether it has answered that it does not
        // name this node
        for (knows, peer, joined, history, stranger, verdict) in [
            (Nothing, 2, false, None, false, true),
            (Nothing, 2, false, ours, false, true),
            (Nothing, 2, true, ours, false, false),
            (Nothing, 2, true, ours, true, true),
            (List, 4, false, None, false, true),
            (List, 4, false, ours, false, true),
            (List, 4, true, ours, false, false),
            (List, 4, true, ours, true, false),
            (List, 2, false, None, false, false),
            (List, 2, false, ours, false, false),
            (Table, 4, false, None, false, true),
            (Table, 4, false, ours, false, true),
            (Table, 4, true, ours, false, false),
            (Table, 2, false, None, false, false),
        ] {
            let row = format!("{knows:?} {peer} {joined} {history:?} {stranger}");
            let listed = knows != Nothing;
            let mut core = if knows == Table {
                with(1, &[JOINED])
            } else {
                let mut cfg = CoreConfig::candidate(9, 90);
                cfg.cluster = "c".into();
                cfg.lineage = ours.filter(|_| listed);
                Core::new(cfg)
            };
            if knows == List {
                core.restore_birth([PeerRecord::Birth(list(UIDS))]);
            }
            let uid = 10 * u64::from(peer);
            let rest = core.cfg.suspect_ms;
            assert!(!core.gives_way(peer), "nobody has the link: {row}");
            core.on_hello(1_000, peer, of(uid, joined, history))
                .unwrap();
            core.links.get_mut(&peer).unwrap().stranger = stranger;
            assert!(!core.gives_way(peer), "it has just come: {row}");
            core.tick(1_000 + rest);
            assert_eq!(core.table_wait().is_none(), knows == Table);
            assert_eq!(core.gives_way(peer), verdict, "{row}");
            // it joins while it has the link
            let joined = true;
            let beat = Heartbeat {
                uid,
                joined,
                ..Heartbeat::default()
            };
            core.on_message(1_000 + rest, peer, Msg::Heartbeat(beat));
            assert_eq!(core.gives_way(peer), stranger && !listed, "{row}");
            // the answer counts for its link alone
            core.on_hello(2_000, peer, of(uid, joined, ours)).unwrap();
            core.tick(2_000 + rest);
            assert!(!core.gives_way(peer), "{row}");
            let foreign = core.on_hello(3_000, peer, of(uid, joined, Some([9; 16])));
            assert_eq!(foreign.is_err(), listed, "{row}");
        }
        // before its list a first voter lets nobody go: who has joined did it with another wal of the id 1
        let mut voter = start(1, None, &[]);
        voter.on_hello(0, 2, life(8, false)).unwrap();
        voter.tick(10_000);
        assert!(voter.birth().is_none() && !voter.gives_way(2));
    }

    /// both dial at once and no link is open: the connection of the lower id stays
    #[test]
    fn of_two_dials_that_cross_the_one_of_the_lower_id_stays() {
        for (me, peer, crossed) in [(1, 2, Err(Refusal::HaveLink)), (2, 1, Ok(false))] {
            let mut links = Links::new(me);
            let judge =
                |links: &Links, side| links.judge(peer, side, life(7, true), dial(10, 2, 0), false);
            links.dialing(peer);
            assert_eq!(judge(&links, Side::Accepted), crossed);
            // the answer to the dial itself
            assert_eq!(judge(&links, Side::Dialed), Ok(false));
            links.gave_up(peer);
            assert_eq!(judge(&links, Side::Accepted), Ok(false));
            // a hello that finds an open link is judged by the table
            links.opened(peer, life(7, true), dial(10, 1, 0));
            links.dialing(peer);
            assert_eq!(judge(&links, Side::Accepted), Ok(true));
        }
    }

    #[test]
    fn an_older_copy_of_a_wal_is_found_by_its_votes() {
        let mut links = Links::new(1);
        // its votes count from its join on
        links.opened(2, life(7, false), dial(10, 1, 0));
        links.heard(2, true, 30);
        // a heartbeat lowers nothing
        links.heard(2, true, 25);
        links.ended(2);
        // an empty directory takes no memory away
        links.opened(2, life(9, false), dial(11, 1, 0));
        links.ended(2);
        let judge = |uid, votes| {
            let came = dial(12, 1, votes);
            links.judge(2, Side::Accepted, life(uid, true), came, false)
        };
        let back = Refusal::RolledBack(Why::Votes { had: 29, seen: 30 });
        assert_eq!(judge(7, 29), Err(back));
        assert_eq!(judge(7, 30), Ok(false));
        // the votes of another wal are no measure
        assert_eq!(judge(8, 0), Ok(false));
        // nobody is condemned by the votes of another process
        links.opened(2, life(7, true), dial(12, 5, 30));
        for (came, word) in [
            (dial(13, 1, 0), "duplicate_id"),
            (dial(12, 5, 0), "have_link"),
            (dial(12, 6, 0), "rolled_back"),
        ] {
            let refusal = links.judge(2, Side::Accepted, life(7, true), came, false);
            assert_eq!(refusal.map_err(|r| r.word()), Err(word));
        }
    }

    // ---- the birth as the core runs it: voters 1, 2 and 3 with these uids

    fn table() -> ConfigState {
        let mut state = ConfigState::genesis(3);
        for (member, id) in state.members.iter_mut().zip([1, 2, 3]) {
            member.id = id;
        }
        state.next_id = 4;
        state
    }

    fn list(uids: [u64; 3]) -> Birth {
        Birth {
            first: First::of(&table(), None),
            uids: [1, 2, 3].into_iter().zip(uids).collect(),
        }
    }

    fn lineage() -> Lineage {
        list(UIDS).lineage("c")
    }

    fn start(me: NodeId, lineage: Option<Lineage>, wal: &[WalRecord]) -> Core {
        let mut cfg = CoreConfig::new(me, 3);
        cfg.uid = UIDS[usize::from(me) - 1];
        cfg.cluster = "c".into();
        cfg.lineage = lineage;
        cfg.base.current = table();
        Core::recover(cfg, None, wal.iter().cloned())
    }

    /// the log of a voter up to these records, of which `Birth` is the first
    fn with(me: NodeId, wal: &[WalRecord]) -> Core {
        let mut core = start(me, (!wal.is_empty()).then(lineage), wal);
        core.restore_birth([PeerRecord::Birth(list(UIDS))]);
        core
    }

    const JOINED: WalRecord = WalRecord::Joined { fence: 0, round: 0 };

    /// what the hello of a voter shows
    fn shows(uid: u64) -> Life {
        Life {
            first: Some(First::of(&table(), None)),
            ..life(uid, false)
        }
    }

    fn has(uid: u64, joined: bool, born: bool) -> Life {
        Life {
            joined,
            born,
            lineage: Some(lineage()),
            ..shows(uid)
        }
    }

    fn ack(birth: &Birth) -> Msg {
        Msg::JoinAck {
            birth: birth.lineage("c"),
        }
    }

    fn sent(out: &[Output], one: fn(&Msg) -> bool) -> Vec<NodeId> {
        let to = out.iter().filter_map(|out| match out {
            Output::Send { to, msg, .. } if one(msg) => Some(*to),
            _ => None,
        });
        to.collect()
    }

    fn asked(out: &[Output]) -> Vec<NodeId> {
        sent(out, |msg| matches!(msg, Msg::Join { .. }))
    }

    fn answered(out: &[Output]) -> Vec<NodeId> {
        sent(out, |msg| matches!(msg, Msg::JoinAck { .. }))
    }

    fn records(out: &[Output]) -> Vec<Output> {
        let record = |out: &&Output| {
            matches!(
                out,
                Output::Persist(_) | Output::Remember(_) | Output::Lineage(_)
            )
        };
        out.iter().filter(record).cloned().collect()
    }

    /// voter 2 settles its own slot, above the one of voter 1
    fn skipped() -> Msg {
        Msg::Propose {
            slot: 1,
            value: Value::Noop,
            skip_from: 1,
            ring: 0,
        }
    }

    fn drained(core: &mut Core) -> Vec<Output> {
        let out = core.drain();
        core.synced();
        out
    }

    /// a12: the list is what the open links show at one time, and it is never made again
    #[test]
    fn a_wal_writes_one_list_and_asks_only_the_wals_in_it() {
        let mut core = start(1, None, &[]);
        core.tick(0);
        assert_eq!(core.join_wait(), Some(&Wait::NotHeard(vec![2, 3])));
        core.on_hello(0, 2, shows(20)).unwrap();
        // another first state, or none, is no word of a voter
        core.on_hello(0, 3, life(30, false)).unwrap();
        core.tick(10);
        assert_eq!(core.join_wait(), Some(&Wait::NotHeard(vec![3])));
        core.on_hello(10, 3, shows(30)).unwrap();
        core.on_link_down(2);
        core.tick(20);
        assert_eq!(core.join_wait(), Some(&Wait::NotHeard(vec![2])));
        assert_eq!(records(&drained(&mut core)), []);

        core.on_hello(20, 2, shows(20)).unwrap();
        core.tick(30);
        let out = drained(&mut core);
        let birth = PeerRecord::Birth(list(UIDS));
        assert_eq!(records(&out), [Output::Remember(birth.clone())]);
        assert_eq!(asked(&out), [2, 3]);
        assert_eq!(core.join_wait(), Some(&Wait::Answers(vec![2, 3])));

        // another process of node 3 comes, and this node starts again
        let mut again = start(1, None, &[]);
        again.restore_birth([birth]);
        for (at, core) in [core, again].iter_mut().enumerate() {
            core.on_link_down(3);
            core.on_hello(200, 2, shows(20)).unwrap();
            let named = Refusal::LostLog {
                named: 30,
                born: None,
            };
            assert_eq!(core.on_hello(200, 3, shows(31)), Err(named));
            core.tick(200);
            let out = drained(core);
            assert_eq!((records(&out), asked(&out)), (vec![], vec![2]), "{at}");
            core.on_hello(210, 3, shows(30)).unwrap();
            core.tick(300);
            assert_eq!(asked(&drained(core)), [2, 3]);
        }
    }

    /// a12: an answer names the list. with the last one the history and the join are written in this
    /// order, and no vote comes of it
    #[test]
    fn it_joins_with_the_answer_of_each_wal_of_its_list() {
        let mut core = with(1, &[]);
        for (id, uid) in [(2, 20), (3, 30)] {
            core.on_hello(0, id, shows(uid)).unwrap();
        }
        core.tick(0);
        assert_eq!(asked(&drained(&mut core)), [2, 3]);
        core.on_message(1, 3, ack(&list([10, 20, 31])));
        core.on_message(1, 2, ack(&list(UIDS)));
        // it counts whatever its link does
        core.on_link_down(2);
        core.tick(100);
        assert_eq!(core.join_wait(), Some(&Wait::Answers(vec![3])));
        assert_eq!((core.fence(), core.cfg.lineage), (None, None));
        core.on_message(101, 3, ack(&list(UIDS)));
        let expected = [Output::Lineage(lineage()), Output::Persist(JOINED)];
        let out = drained(&mut core);
        let at = |what: &Output| out.iter().position(|out| out == what);
        assert!(
            expected
                .iter()
                .map(at)
                .is_sorted_by(|a, b| a.is_some() && a < b)
        );
        assert_eq!(core.fence(), Some(0));
        assert!(core.silent() && core.life().joined && !core.life().born);
        core.tick(110);
        assert_eq!(core.join_wait(), Some(&Wait::NotJoined(vec![2, 3])));
    }

    /// an answer that leaves before its record is synced lets the asker join, and a loss of power here
    /// makes room for a second list
    #[test]
    fn an_answer_waits_for_the_sync_of_its_list_and_for_its_link() {
        let mut core = start(2, None, &[]);
        let ask = |uids| Msg::Join { birth: list(uids) };
        core.on_hello(0, 1, shows(10)).unwrap();
        // it cannot see node 3 yet, or sees another wal than the question names
        core.on_message(1, 1, ask(UIDS));
        core.on_hello(1, 3, shows(30)).unwrap();
        core.on_message(1, 1, ask([10, 20, 31]));
        core.on_message(1, 1, ask([11, 20, 30]));
        assert_eq!(records(&drained(&mut core)), []);

        core.on_message(2, 1, ask(UIDS));
        // a sync of what was drained before says nothing about the record
        assert!(!core.synced());
        let out = core.drain();
        let birth = Output::Remember(PeerRecord::Birth(list(UIDS)));
        assert_eq!((records(&out), answered(&out)), (vec![birth], vec![]));
        assert!(core.synced());
        let answer = Output::Send {
            to: 1,
            msg: ack(&list(UIDS)),
            early: false,
        };
        assert!(core.drain().contains(&answer));
        // the record is there now, so the next answer goes at once
        core.on_message(3, 1, ask(UIDS));
        let out = core.drain();
        assert_eq!((records(&out), answered(&out)), (vec![], vec![1]));

        // the question of an ended link gets none
        let mut core = start(2, None, &[]);
        core.on_hello(0, 1, shows(10)).unwrap();
        core.on_hello(0, 3, shows(30)).unwrap();
        core.on_message(1, 1, ask(UIDS));
        core.drain();
        core.on_hello(2, 1, shows(10)).unwrap();
        assert!(!core.synced());
        assert_eq!(answered(&core.drain()), []);
    }

    /// a12: the older copy of a wal asks again. those who have heard that it joined do not answer
    #[test]
    fn a_wal_that_has_said_joined_gets_no_second_answer() {
        let said = PeerRecord::Said {
            peer: 1,
            uid: 10,
            born: false,
        };
        for known in [false, true] {
            let mut core = with(2, &[]);
            core.restore_birth(known.then(|| said.clone()));
            let verdict = core.on_hello(0, 1, shows(10));
            let less = Err(Refusal::RolledBack(Why::SaidLess));
            assert_eq!(verdict, if known { less } else { Ok(()) });
            let birth = list(UIDS);
            core.on_message(1, 1, Msg::Join { birth });
            assert_eq!(answered(&drained(&mut core)), [1][usize::from(known)..]);
        }
        // the word came on the link of the question
        let mut core = with(2, &[]);
        core.on_hello(0, 1, has(10, true, false)).unwrap();
        let birth = list(UIDS);
        core.on_message(1, 1, Msg::Join { birth });
        assert_eq!(answered(&drained(&mut core)), []);
    }

    /// a12, r3: the words of the others are recorded before the birth that rests on them, and it before the first
    /// heartbeat that says it. no vote before it, also after a restart
    #[test]
    fn it_is_born_with_the_word_of_each_wal_and_votes_from_then_on() {
        let said = |peer: NodeId, born| {
            Output::Remember(PeerRecord::Said {
                peer,
                uid: UIDS[usize::from(peer) - 1],
                born,
            })
        };
        let born = Output::Persist(WalRecord::Born);
        let ballot = Ballot { round: 1, node: 2 };
        let asks: [fn(&mut Core, Ballot, u64); 4] = [
            |core, _, now| core.on_message(now, 2, skipped()),
            |core, ballot, now| {
                let prepare = Msg::Prepare {
                    ballot,
                    owner: 2,
                    from: 1,
                    to: 4,
                    ring: 0,
                };
                core.on_message(now, 2, prepare);
            },
            |core, ballot, now| {
                let accept = Msg::Accept {
                    ballot,
                    owner: 2,
                    from: 1,
                    to: 4,
                    values: Vec::new(),
                    ring: 0,
                };
                core.on_message(now, 2, accept);
            },
            // a heartbeat claims the own slots below the highest one that was seen
            |core, _, now| {
                core.on_message(now, 2, skipped());
                core.tick(now);
            },
        ];
        let votes = |core: &mut Core, ask: fn(&mut Core, Ballot, u64), now| {
            ask(core, ballot, now);
            let out = drained(core);
            let vote = |out: &Output| {
                matches!(
                    out,
                    Output::Persist(
                        WalRecord::Accept { .. }
                            | WalRecord::Promise { .. }
                            | WalRecord::NextOwnSlot(_)
                            | WalRecord::Reserved(_)
                    )
                )
            };
            out.iter().any(vote)
        };
        // by the joins of both others, or by the birth of one
        for (by_one, ask) in [false, true]
            .into_iter()
            .flat_map(|one| asks.map(|ask| (one, ask)))
        {
            let mut core = with(1, &[JOINED]);
            core.on_hello(0, 2, has(20, true, false)).unwrap();
            core.on_hello(0, 3, has(30, false, false)).unwrap();
            assert_eq!(records(&drained(&mut core)), [said(2, false)]);
            assert!(!votes(&mut core, ask, 5));
            assert_eq!(core.refusal(5), Some(RejectReason::Joining));
            let word = Heartbeat {
                uid: 30,
                joined: true,
                born: by_one,
                ..Heartbeat::default()
            };
            core.on_message(6, 3, Msg::Heartbeat(word));
            let out = drained(&mut core);
            assert_eq!(records(&out)[..2], [said(3, by_one), born.clone()]);
            assert!(core.life().born && !core.silent());
            let tells =
                |out: &Output| matches!(out, Output::Send { msg: Msg::Heartbeat(h), .. } if h.born);
            assert!(out.iter().position(tells) > out.iter().position(|out| *out == born));
            assert!(core.refusal(6) != Some(RejectReason::Joining));
        }
        for ask in asks {
            for (wal, votes_now) in [
                (&[JOINED][..], false),
                (&[WalRecord::Born], false),
                (&[JOINED, WalRecord::Born], true),
            ] {
                let mut core = with(1, wal);
                core.on_hello(0, 2, has(20, true, false)).unwrap();
                drained(&mut core);
                assert_eq!(votes(&mut core, ask, 5), votes_now, "{wal:?}");
            }
        }
    }

    /// b4: what rests on a word can be answered at once, so it waits for the record of the word
    #[test]
    fn a_word_holds_the_early_outputs_until_its_record_is_synced() {
        let mut core = with(1, &[JOINED, WalRecord::Born]);
        core.on_hello(0, 2, has(20, true, true)).unwrap();
        for (slot, now) in [(0, false), (1, true)] {
            let entries = vec![(slot, Value::Noop)];
            let noops = Vec::new();
            core.on_message(1, 2, Msg::Entries { entries, noops });
            let out = drained(&mut core);
            let mut early = out.iter().filter_map(|out| match out {
                Output::Deliver { early, .. } => Some(*early),
                _ => None,
            });
            assert_eq!(early.next(), Some(now), "{out:?}");
        }
    }

    /// b4: a proposal under a durable reservation goes out before its accept is durable. not while the majority rests
    /// on a word whose record waits for its sync, also over a second drain, and at once again after that
    #[test]
    fn a_proposal_waits_for_the_word_behind_its_majority() {
        let mut core = with(1, &[JOINED, WalRecord::Born]);
        let word = |uid| {
            let (joined, born, fence) = (true, true, Some(0));
            Msg::Heartbeat(Heartbeat {
                uid,
                joined,
                born,
                fence,
                ..Heartbeat::default()
            })
        };
        let mut seq = 0;
        let mut early = |core: &mut Core, now| {
            seq += 1;
            core.propose(now, crate::tests::numbered(1, seq));
            let out = core.drain();
            let sent = out.iter().find_map(|out| match out {
                Output::Send {
                    msg: Msg::Propose { .. },
                    early,
                    ..
                } => Some(*early),
                _ => None,
            });
            sent.expect("a lease and a free slot")
        };
        core.on_hello(0, 2, has(20, true, true)).unwrap();
        core.on_message(0, 2, word(20));
        drained(&mut core);
        assert!(!early(&mut core, 1));
        core.synced();
        assert!(early(&mut core, 2));
        core.synced();

        // node 2 is silent for longer than its lease, and the word of node 3 gives the majority
        assert!(!core.has_quorum(1_600));
        core.on_hello(1_600, 3, has(30, true, false)).unwrap();
        core.drain();
        core.on_message(1_600, 3, word(30));
        // it covers the word that was drained, and not the one after it
        core.synced();
        for _ in 0..2 {
            assert!(!early(&mut core, 1_600), "the record is not synced");
        }
        core.synced();
        assert!(early(&mut core, 1_600));
    }

    /// r1: the record is the measure, also after a restart
    #[test]
    fn a_wal_that_says_less_than_it_has_said_is_an_older_copy() {
        let mut core = with(1, &[JOINED, WalRecord::Born]);
        core.on_hello(0, 2, has(20, true, true)).unwrap();
        let out = drained(&mut core);
        let notes = records(&out).into_iter().filter_map(|out| match out {
            Output::Remember(record) => Some(record),
            _ => None,
        });
        let mut again = with(1, &[JOINED, WalRecord::Born]);
        again.restore_birth(notes);
        for core in [&mut core, &mut again] {
            for (joined, born) in [(false, false), (true, false)] {
                let refused = core.on_hello(1, 2, has(20, joined, born));
                assert_eq!(refused, Err(Refusal::RolledBack(Why::SaidLess)));
            }
            core.on_hello(1, 2, has(20, true, true)).unwrap();
        }
    }

    /// a birth needs the join of each wal of its list, so one of them without `Joined` has lost it. both sides
    /// see that, and the older copy never votes again
    #[test]
    fn a_wal_without_joined_beside_a_birth_gives_itself_up() {
        let mut core = with(1, &[JOINED, WalRecord::Born]);
        let why = Why::NoJoined;
        for hello in [has(20, false, false), shows(20)] {
            assert_eq!(core.on_hello(0, 2, hello), Err(Refusal::RolledBack(why)));
        }
        let mut old = with(2, &[]);
        old.on_hello(0, 1, has(10, true, true)).unwrap();
        let stop = PeerRecord::RolledBack { peer: 1, why };
        assert_eq!(old.stopped(), Some(&stop));
        let mut told = with(2, &[]);
        told.on_refused(0, 1, Refusal::RolledBack(why));
        let mut again = with(2, &[JOINED, WalRecord::Born]);
        again.restore_birth([stop]);
        for core in [&mut old, &mut told, &mut again] {
            assert!(core.silent());
            drained(core);
            core.on_hello(1, 3, has(30, true, false)).unwrap();
            core.on_message(1, 3, Msg::Join { birth: list(UIDS) });
            core.tick(1);
            let out = drained(core);
            assert_eq!((records(&out), asked(&out)), (vec![], vec![]));
            assert_eq!(answered(&out), []);
        }
    }

    /// a12, b8: the word of a born node of the own history alone
    #[test]
    fn a_wal_that_the_table_does_not_name_is_lost() {
        let mut core = with(1, &[JOINED, WalRecord::Born]);
        let other = Life {
            first: Some(First {
                digest: 1,
                ..First::of(&table(), None)
            }),
            lineage: Some([9; 16]),
            ..life(21, false)
        };
        let of_other_history = Life {
            first: shows(0).first,
            ..other
        };
        let lost = Refusal::LostLog {
            named: 20,
            born: Some(lineage()),
        };
        for (hello, refusal) in [
            (other, Refusal::FirstState),
            (of_other_history, Refusal::Lineage),
            (shows(21), lost),
            (has(21, true, true), lost),
        ] {
            assert_eq!(core.on_hello(0, 2, hello), Err(refusal));
        }
        // one that is not born says nothing about a loss
        let refusal = Refusal::LostLog {
            named: 20,
            born: None,
        };
        let unborn = with(1, &[JOINED]).on_hello(0, 2, shows(21));
        assert_eq!(unborn, Err(refusal));
        let from = |born| Refusal::LostLog { named: 20, born };
        for (listed, refusal, ends) in [
            (false, from(Some(lineage())), true),
            (false, from(None), false),
            (true, from(Some(lineage())), true),
            (true, from(Some([9; 16])), false),
            (true, Refusal::DuplicateId { run: 1 }, false),
        ] {
            let mut core = if listed {
                with(2, &[])
            } else {
                start(2, None, &[])
            };
            core.on_refused(0, 1, refusal);
            let record = PeerRecord::Lost { peer: 1, named: 20 };
            assert_eq!(
                core.stopped(),
                ends.then_some(&record),
                "{listed} {refusal}"
            );
        }
    }

    /// a12: over a link between two histories go the words of the birth and the first table
    #[test]
    fn a_link_without_the_same_history_carries_no_vote() {
        for (hello, linked) in [(has(20, true, false), true), (shows(20), false)] {
            let mut core = start(1, Some(lineage()), &[JOINED, WalRecord::Born]);
            core.on_hello(0, 2, hello).unwrap();
            drained(&mut core);
            core.on_message(1, 2, skipped());
            assert_eq!(records(&drained(&mut core)).is_empty(), !linked);
            let word = Heartbeat {
                uid: 20,
                joined: true,
                born: true,
                fence: Some(0),
                ..Heartbeat::default()
            };
            core.on_message(1, 2, Msg::Heartbeat(word));
            assert_eq!(core.quorum_votes(1), if linked { 2 } else { 1 });
            drained(&mut core);
            core.on_message(1, 2, Msg::BaseReq);
            let bases = sent(&core.drain(), |msg| matches!(msg, Msg::Base(_)));
            assert_eq!(bases, [2]);
        }
    }

    /// b6
    #[test]
    fn the_only_voter_begins_no_cluster() {
        let mut core = Core::recover(CoreConfig::new(0, 1), None, []);
        for now in (0..1_000).step_by(100) {
            core.tick(now);
        }
        assert_eq!(core.join_wait(), Some(&Wait::OnlyVoter));
        assert_eq!(records(&core.drain()), []);
        assert_eq!(core.fence(), None);
    }

    /// the receiver, the sender, the link, and none for its end
    type Frame = (usize, usize, u64, Option<Msg>);

    /// the messages, links and syncs of a first start, a millisecond at a time. a node with a new lineage closes
    /// its links, so that its next hello shows it
    struct FirstStart {
        cores: Vec<Core>,
        /// one way between two nodes
        way: fn(usize, usize) -> u64,
        sync: u64,
        now: u64,
        /// by its two sides: the number of the link that is open there, and when the next one opens
        open: BTreeMap<(usize, usize), u64>,
        opens: BTreeMap<(usize, usize), (u64, u64)>,
        links: u64,
        /// by time and order
        wire: BTreeMap<(u64, u64), Frame>,
        sent: u64,
        /// a node writes: until then it hears nothing, and these go out after it
        writes: Vec<Option<(u64, Vec<Output>)>>,
        inbox: Vec<Vec<(usize, u64, Option<Msg>)>>,
        born: Vec<Option<u64>>,
        /// the hello of each node: what its disk has
        shown: Vec<Life>,
    }

    impl FirstStart {
        fn new(starts: &[u64], way: fn(usize, usize) -> u64, sync: u64) -> Self {
            let n = starts.len();
            let core = |id: usize| {
                let mut cfg = CoreConfig::new(id as NodeId, n as u8);
                cfg.uid = 100 * (id as u64 + 1);
                Core::recover(cfg, None, [])
            };
            let mut run = FirstStart {
                cores: (0..n).map(core).collect(),
                way,
                sync,
                now: 0,
                open: BTreeMap::new(),
                opens: BTreeMap::new(),
                links: 0,
                wire: BTreeMap::new(),
                sent: 0,
                writes: vec![None; n],
                inbox: vec![Vec::new(); n],
                shown: Vec::new(),
                born: vec![None; n],
            };
            run.shown = run.cores.iter().map(Core::life).collect();
            for b in 0..n {
                for a in 0..b {
                    run.dial(a, b, starts[a].max(starts[b]));
                }
            }
            run
        }

        /// a connection takes a round trip, and then the two hellos take one way each
        fn dial(&mut self, a: usize, b: usize, at: u64) {
            self.links += 1;
            let way = (self.way)(a, b);
            self.opens.insert((b, a), (at + 3 * way, self.links));
            self.opens.insert((a, b), (at + 4 * way, self.links));
        }

        fn send(&mut self, from: usize, to: usize, link: u64, msg: Option<Msg>) {
            self.sent += 1;
            let at = self.now + (self.way)(from, to);
            self.wire.insert((at, self.sent), (to, from, link, msg));
        }

        fn close(&mut self, id: usize) {
            for peer in (0..self.cores.len()).filter(|p| *p != id) {
                if let Some(link) = self.open.remove(&(id, peer)) {
                    self.cores[id].on_link_down(peer as NodeId);
                    self.send(id, peer, link, None);
                }
                self.dial(id, peer, self.now);
            }
        }

        fn step(&mut self) {
            let now = self.now;
            while let Some(first) = self.wire.first_entry().filter(|e| e.key().0 <= now) {
                let (to, from, link, msg) = first.remove();
                self.inbox[to].push((from, link, msg));
            }
            for id in 0..self.cores.len() {
                if self.writes[id]
                    .as_ref()
                    .is_some_and(|(until, _)| *until > now)
                {
                    continue;
                }
                if let Some((_, out)) = self.writes[id].take() {
                    if out.contains(&Output::Persist(WalRecord::Born)) {
                        self.born[id] = Some(now);
                    }
                    if out.iter().any(|o| matches!(o, Output::Lineage(_))) {
                        self.close(id);
                    }
                    self.cores[id].synced();
                    self.shown[id] = self.cores[id].life();
                    self.put(id, out);
                }
                let due = self.opens.range((id, 0)..=(id, usize::MAX));
                let due: Vec<_> = due
                    .filter(|(_, (at, _))| *at <= now)
                    .map(|(k, v)| (*k, v.1))
                    .collect();
                for ((_, peer), link) in due {
                    self.opens.remove(&(id, peer));
                    self.open.insert((id, peer), link);
                    // what its next process would find
                    let hello = self.shown[peer];
                    self.cores[id].on_hello(now, peer as NodeId, hello).unwrap();
                }
                for (from, link, msg) in std::mem::take(&mut self.inbox[id]) {
                    if self.open.get(&(id, from)) != Some(&link) {
                        continue;
                    }
                    match msg {
                        Some(msg) => self.cores[id].on_message(now, from as NodeId, msg),
                        None => {
                            self.open.remove(&(id, from));
                            self.cores[id].on_link_down(from as NodeId);
                        }
                    }
                }
                if now.is_multiple_of(10) {
                    self.cores[id].tick(now);
                }
                let out = self.cores[id].drain();
                let record = |o: &Output| matches!(o, Output::Persist(_) | Output::Remember(_));
                if out.iter().any(record) {
                    self.writes[id] = Some((now + self.sync, out));
                } else {
                    self.put(id, out);
                }
            }
            self.now += 1;
        }

        fn put(&mut self, id: usize, out: Vec<Output>) {
            for out in out {
                if let Output::Send { to, msg, .. } = out
                    && let Some(link) = self.open.get(&(id, usize::from(to)))
                {
                    self.send(id, to.into(), *link, Some(msg));
                }
            }
        }
    }

    /// each node closes its links once, for the lineage, and that ends the question of every node that still asks.
    /// after it the links come back and a question is answered: at most four round trips until the next node joins,
    /// and then one word more. counted from the moment when the last link was open
    #[test]
    fn a_first_start_ends_although_each_node_closes_its_links_once() {
        let even = |_: usize, _: usize| 100;
        let uneven = |a: usize, b: usize| [100, 20, 60, 35, 80][(a + b) % 5];
        for (way, starts) in [
            (even as fn(usize, usize) -> u64, &[0, 0, 0][..]),
            (even, &[54, 275, 282]),
            (even, &[0, 120, 240]),
            (even, &[369, 537, 613, 630, 623]),
            (uneven, &[171, 306, 171]),
            (uneven, &[790, 214, 70, 631, 207]),
            (uneven, &[367, 75, 201, 61, 283]),
        ] {
            for sync in [1, 20] {
                let mut run = FirstStart::new(starts, way, sync);
                let up = run.opens.values().map(|(at, _)| *at).max().expect("links");
                let limit = up + (starts.len() as u64 + 1) * (4 * 200 + 3 * sync);
                while run.born.contains(&None) {
                    run.step();
                    assert!(run.now <= limit, "{starts:?} {sync}: {:?}", run.born);
                }
                let lineage = run.cores[0].cfg.lineage;
                assert!(run.cores.iter().all(|core| core.cfg.lineage == lineage));
            }
        }
    }

    /// what a node says of the others: their own last word, and nothing against one that it has not heard
    #[test]
    fn a_heartbeat_names_the_words_of_the_others() {
        let mut core = with(1, &[JOINED, WalRecord::Born]);
        core.tick(0);
        assert_eq!(core.hears(), [(2, hears::NEUTRAL), (3, hears::NEUTRAL)]);
        core.on_hello(1, 3, has(30, true, false)).unwrap();
        assert_eq!(core.hears(), [(2, hears::NEUTRAL), (3, hears::JOINED)]);
        let word = Heartbeat {
            uid: 30,
            joined: true,
            born: true,
            ..Heartbeat::default()
        };
        let mut heard = |now, hears| {
            let word = Heartbeat {
                hears,
                ..word.clone()
            };
            core.on_message(now, 3, Msg::Heartbeat(word));
            core.hears()[0].1
        };
        // only a run of lists without a majority says that it is alone
        let alone = hears::NEUTRAL | hears::ALONE;
        let rows = [
            (5_000, Vec::new(), hears::NEUTRAL),
            (5_499, Vec::new(), hears::NEUTRAL),
            (5_500, Vec::new(), alone),
            (5_501, vec![(1, 0)], hears::NEUTRAL),
            (6_000, Vec::new(), hears::NEUTRAL),
            (6_001, Vec::new(), alone),
        ];
        for (now, list, says) in rows {
            assert_eq!(heard(now, list), says, "at {now}");
        }
    }
}
