//! valkeyraft-core: sans-io slot-ring paxos (mencius-style), see docs/decisions.md section 6.
//!
//! the table of configurations names the voters and the owner of each slot; in the genesis slot s is
//! owned by node s % n. a decided change of the voters makes a new ring from a later slot on, which every
//! node knows before it acts there. the owner proposes at its implicit ballot
//! (0, owner) and skips phase 1; any node can take a slot over with classic paxos at a higher ballot
//! (revocation).
//! all state changes are expressed as outputs: Persist records must be durable before any later
//! output of the same drain is acted on, except learned records (WalRecord::learned) and outputs
//! marked early (Output::early; decisions.md a11 and a15). an early Deliver too comes behind the write of
//! the records of its drain, and only their sync can follow it. the server calls
//! Core::synced after writing each batch.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::ops::Range;

use serde::{Deserialize, Serialize};
use valkeyraft_proto::{
    ChangeId, ConfigChange, Entry, EntryId, Kind, Lineage, NO_NODE, NodeId, Op, Slot, Touch, Value,
};

mod ahead;
pub mod arbiter;
pub mod config;
mod learner;
pub mod peers;
mod relay;
pub mod startup;

use ahead::Giving;
pub use ahead::{Ahead, AheadInfo};
use arbiter::{PromoteRefusal, alive_behind_base, bytes_of, promote_allowed, remove_refused};
use config::{
    Base, Birth, ConfigBase, ConfigState, MAX_ADDR_LEN, MAX_VOTERS, NoMajority, Recovery, Role,
    Void, alive_after,
};
use learner::Reports;
pub use learner::{NoTable, Progress};
use peers::{Joins, Life, LinkState, PeerRecord, Refusal};

/// paxos ballot, ordered by round then node; (0, owner) is the owner's implicit ballot
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Ballot {
    pub round: u32,
    pub node: NodeId,
}

impl Ballot {
    pub fn implicit(owner: NodeId) -> Ballot {
        Ballot {
            round: 0,
            node: owner,
        }
    }
}

/// skip claim of the sender (r11): it did not propose and never will in [from, to), or the slot is chosen
/// as noop. a bound and no list of slots, so it is true under every map of owners; the receiver finds the
/// slots of the sender below its own window. empty when from >= to
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Skip {
    pub from: Slot,
    pub to: Slot,
}

impl Skip {
    pub fn new(from: Slot, to: Slot) -> Skip {
        Skip { from, to }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoreConfig {
    pub me: NodeId,
    /// identity of the wal; 0 until a wal has one
    pub uid: u64,
    /// which history the wal belongs to; none until it has a record of that. a voter of the first state gets it
    /// with its join, and a node without a table with its table (`Output::Lineage`)
    pub lineage: Option<Lineage>,
    /// last exclusive recovery boundary at the start of replay, if its segment was cut
    pub recovery_next: Option<Slot>,
    /// a part of the lineage
    pub cluster: String,
    /// `First::origin` of `base`
    pub origin: Option<Lineage>,
    /// where the history starts: slot 0, or the first slot after a restore, with a table of data voters, one or 3
    /// to 63, or of two data voters and an arbiter. after a restore two data voters alone too. or slot 0 without a
    /// table (`candidate`). `Core::recover` takes no other one
    pub base: ConfigBase,
    pub heartbeat_ms: u64,
    pub suspect_ms: u64,
    pub lease_ms: u64,
    /// for the simulator only: `lead` of every state, in place of the one in `base`. so the window and the
    /// first slot of a ring change follow one number (`first_state`)
    pub lead_override: Option<u64>,
    /// two data voters alone can be the first state. a cluster has that ring between two changes only. the server
    /// refuses the start of such a log itself, as long as no change follows, and the simulator allows it
    pub pair_first: bool,
    /// none: one period of the ring
    pub revoke_window: Option<u64>,
    /// bytes that the queue of the link to one peer holds. more closes the link (a3)
    pub link_bytes: usize,
    /// whether `Core::wal_durable` follows a sync, and not only a write; for the heartbeats
    pub fsync: bool,
    /// r17: this node gives way
    pub ahead: Option<Ahead>,
    /// an arbiter whose log holds this much stops the new entries of the masters (`Core::retained_bytes`)
    pub arbiter_log_bytes: u64,
}

impl CoreConfig {
    /// validate a first table read from disk before passing it to the core
    pub fn check(&self) -> Result<(), String> {
        check_table(self)
    }

    /// node ids are 0..nodes
    pub fn new(me: NodeId, nodes: u8) -> Self {
        CoreConfig {
            me,
            uid: 0,
            lineage: None,
            recovery_next: None,
            cluster: String::new(),
            origin: None,
            base: ConfigBase::genesis(nodes),
            heartbeat_ms: 50,
            suspect_ms: 500,
            lease_ms: 1500,
            lead_override: None,
            pair_first: false,
            revoke_window: Some(1024),
            link_bytes: 64 << 20,
            fsync: false,
            ahead: None,
            arbiter_log_bytes: 1 << 30,
        }
    }

    /// a node that is new to the cluster. it has no table, so it takes one from a member
    /// that knows of its addition, also when it starts again before its wal has one
    pub fn candidate(me: NodeId, uid: u64) -> Self {
        CoreConfig {
            uid,
            ..CoreConfig::new(me, 0)
        }
    }

    /// the state at the first slot, from which every node derives the same table
    pub fn first_state(&self) -> ConfigState {
        let mut state = self.base.current.clone();
        state.lead = self.lead_override.unwrap_or(state.lead);
        state
    }

    /// a peer that is slow and not deaf gets few copies: how long the next one waits after `times` of them
    fn wait(&self, times: u32) -> u64 {
        let first = self.heartbeat_ms.saturating_mul(2);
        first.saturating_mul(1 << times.min(16)).min(self.lease_ms)
    }
}

/// a3: a message with values goes into the queue of a link while no more than this part of `link_bytes`
/// waits there, so one message can stand on top. with the largest one, a quarter of 64 MiB, a quarter is left
/// for heartbeats, votes and all else without values, which nothing holds back.
///
/// what can go again stops early: more of it in a slow queue is copies of the same. a first copy stops late,
/// because in a ring without a break nothing else waits there
const AGAIN: usize = 8;
const FIRST: usize = 2;
/// a3: after this many lease_ms without an answer the lowest slot goes ahead of all others
const PATIENCE: u64 = 4;

/// whether the arbiter has reached its log limit, and who reports it
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Hold {
    #[default]
    None,
    /// the sender is an arbiter at its limit
    Arbiter,
    /// the sender heard an arbiter say so
    Seen,
}

/// r4: periodic liveness, skip claim, delivery cursor, applied index and highest proposal seen;
/// accepted is the highest slot at which the sender holds a durable accept of an entry, which a
/// restarted node's startup target covers (a8); witness says whether the sender counts as a startup witness under own_witness (a8).
///
/// joined, born and fence say whether and from which slot on the sender gives votes, claims and proposals
/// (r15). a majority counts nobody who is not born (a12).
///
/// the server fills in ready and hears_all, which say whether a member may be stopped.
///
/// epoch, digest and config_seen compare the tables of two nodes. uid names the wal that a promotion is for.
/// `durables` and `hold` carry reports for a ring with an arbiter
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Heartbeat {
    pub skip: Skip,
    pub cursor: Slot,
    pub applied: Option<Slot>,
    pub max_seen: Option<Slot>,
    pub accepted: Option<Slot>,
    pub witness: bool,
    /// of the newest state in the table of the sender
    pub epoch: u32,
    /// 0: not said
    pub digest: u64,
    /// highest slot with a durable accept or a decision of a change of the configuration
    pub config_seen: Option<Slot>,
    /// the cursor at the last sync that covered every record
    pub durable: Slot,
    /// false: `durable` means written and not synced
    pub fsync: bool,
    pub uid: u64,
    pub joined: bool,
    pub born: bool,
    pub fence: Option<Slot>,
    /// first slot whose value the sender holds
    pub base: Slot,
    /// `next` of the newest base file that the sender can serve
    pub have: Option<Slot>,
    /// 0: unknown
    pub wall_ms: u64,
    /// vote records that the wal has held
    pub votes: u64,
    pub ready: bool,
    pub hears_all: bool,
    /// the participants that the sender does not suspect, each with the flags of `peers::hears`
    pub hears: Vec<(NodeId, u8)>,
    /// id, uid and highest `durable` of each data member that the sender heard
    pub durables: Vec<(NodeId, u64, Slot)>,
    pub hold: Hold,
    /// r17: the sender claims its slots ahead
    pub gives_way: bool,
}

/// why a node does not leave
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeaveRefusal {
    NoQuorum,
    NotJoined,
    Leaving,
    /// a ring change is pending
    Pending,
    /// the node knows an epoch above that of the change
    Superseded,
    /// the newest table that the node knows does not name the one that asks
    NotMember,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Msg {
    /// r1: round-0 proposal of the owner; also claims owner slots in [skip_from, slot) as noop
    Propose {
        slot: Slot,
        value: Value,
        skip_from: Slot,
        /// the ring of the slot (r14), here and below; 0 is the genesis
        ring: u32,
    },
    /// r2: the sender accepted the round-0 proposal of slot; carries the sender's skip claim (r4)
    Accepted {
        slot: Slot,
        ballot: Ballot,
        skip: Skip,
    },
    Heartbeat(Heartbeat),
    /// rejection of ballot for owner slots in [from, to): a higher ballot was promised
    Nack {
        ballot: Ballot,
        promised: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
        revoked_to: Slot,
    },
    /// r6 phase 1a over owner slots in [from, to)
    Prepare {
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
        ring: u32,
    },
    /// r6 phase 1b: accepted and decided values of owner slots in [from, to)
    Promise {
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
        accepted: Vec<(Slot, Ballot, Value)>,
        decided: Vec<(Slot, Value)>,
        /// runs of its noops: each slot of the owner in [from, to) is decided, or accepted at this ballot
        noops: Vec<(Slot, Slot, Option<Ballot>)>,
    },
    /// r6 phase 2a: owner slots in [from, to) take the listed value, unlisted ones noop
    Accept {
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
        values: Vec<(Slot, Value)>,
        ring: u32,
    },
    /// r6 phase 2b, sent to the revoker
    AcceptedRange {
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
    },
    /// r6 decision: owner slots in [from, to) are decided, unlisted ones noop
    Decide {
        owner: NodeId,
        from: Slot,
        to: Slot,
        values: Vec<(Slot, Value)>,
    },
    /// catch-up: ask for decided values from slot from
    Fetch {
        from: Slot,
    },
    Entries {
        entries: Vec<(Slot, Value)>,
        /// runs [from, to) of decided noops, of any owner
        noops: Vec<(Slot, Slot)>,
    },
    // each message below is evidence of life, as every message is, but `Leaving`
    /// ask for the base of a log and the newest configuration
    BaseReq,
    Base(Box<Base>),
    /// the receiver is to order its own removal, with the id and the epoch of
    /// the origin of the change. with its own epoch it could make a void removal valid
    Leave {
        id: ChangeId,
        expects: u32,
    },
    LeaveRefused {
        id: ChangeId,
        reason: LeaveRefusal,
    },
    /// the sender dropped the values of the slots below base
    Compacted {
        base: Slot,
    },
    /// a12: the sender has written this birth list, and asks each other wal of it whether it has the same
    Join {
        birth: Birth,
    },
    /// the sender holds the list of this lineage
    JoinAck {
        birth: Lineage,
    },
    /// the sender stops
    Leaving,
}

/// durable state; replayed in order by Core::recover
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WalRecord {
    /// promised ballot for every undecided owner slot in [from, to)
    Promise {
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
    },
    /// accepted (ballot, value) for every undecided owner slot in [from, to); unlisted slots noop
    Accept {
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
        values: Vec<(Slot, Value)>,
    },
    Decided {
        values: Vec<(Slot, Value)>,
    },
    /// every undecided owner slot in [from, to) is decided noop
    Noops {
        owner: NodeId,
        from: Slot,
        to: Slot,
    },
    /// this node will never propose below this slot (r4 skip, r11): every own slot from the join
    /// fence up to it that this node did not propose is noop. any slot, not only an own one
    NextOwnSlot(Slot),
    /// a12: the node joined; it votes, proposes and skips only from the fence on, which is the first slot of
    /// the first state or of the ring that its promotion made, and uses rounds above round.
    /// repeated with the same fence whenever the node takes a new ballot round
    Joined {
        fence: Slot,
        round: u32,
    },
    /// own slots below this may have been proposed in an early send before their accept
    /// was durable. after a restart the own slots between the recorded frontier and it are
    /// uncertain: never proposed or claimed noop at round 0, settled only at a higher ballot
    Reserved(Slot),
    // no rule writes or reads the records below yet, but Base
    /// a valid change was delivered, and this is the new state
    Epoch(ConfigState),
    /// the values below base are gone
    Base {
        base: Slot,
        /// of slot base - 1, and 0 for base 0; none on a node without a store only. without it the
        /// marker of a backend cannot be judged
        t_eff: Option<u64>,
        /// with `at` = base this is the table from there on: at an install, and the first one of a new node. a trim
        /// begins the table at the base and has none. it has a lower `at` when the table begins there, because
        /// a voter that was removed below the base has not retired yet. then only `at` counts, as the states
        /// here can have a gap in their epochs
        config: Option<ConfigBase>,
    },
    /// every slot in [from, to) is decided noop. no build writes it yet
    NoopRun {
        from: Slot,
        to: Slot,
    },
    /// only in a checkpoint group: this node accepted a value at the open slot with this ballot. the
    /// value stands in the record of that accept, in a segment before the group (`hold`)
    Named {
        slot: Slot,
        ballot: Ballot,
        /// the vote of round 0, by which alone a node knows its own proposal. a higher accept of the same
        /// slot has a name of its own
        own: bool,
    },
    /// a12: each voter of the first state has joined. only with it this node votes, and says `born`
    Born,
    Recovery(Recovery),
}

/// the state that the records before a segment of the wal give, but for
/// the open slots, the configuration and the join.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub base: Slot,
    /// as `t_eff` of `WalRecord::Base`
    pub base_t_eff: Option<u64>,
    pub cursor: Slot,
    pub max_round: u32,
    /// by node id
    pub revoked_to: Vec<Slot>,
    pub next_own: Slot,
    pub noop_from: Slot,
    pub reserved: Slot,
    pub max_accepted: Option<Slot>,
    pub max_seen: Option<Slot>,
    pub born: bool,
}

/// decoded parts of one checkpoint group, before its counts and order have been checked.
#[derive(Clone)]
pub enum GroupRecord {
    Segment(Checkpoint),
    Configs(Vec<ConfigState>),
    Open(Vec<WalRecord>),
    SegmentEnd { configs: u64, opens: u64 },
}

pub type CheckpointGroup = (Checkpoint, Vec<ConfigState>, Vec<WalRecord>);

/// checks the structure on disk, including all configuration states. the open votes are judged by the
/// states of the group. whether a node serves the table is a question for its owner
pub fn read_group(
    seq: u64,
    cfg: &CoreConfig,
    parts: impl IntoIterator<Item = GroupRecord>,
) -> Result<CheckpointGroup, String> {
    let damage = |why: &str| format!("segment {seq:016x}: {why}");
    let mut parts = parts.into_iter();
    let Some(GroupRecord::Segment(head)) = parts.next() else {
        return Err(damage("missing Segment"));
    };
    let width = cfg
        .base
        .current
        .members
        .last()
        .map_or(0, |m| usize::from(m.id) + 1);
    if head.revoked_to.len() < width || head.base > head.cursor {
        return Err(damage("invalid checkpoint head"));
    }
    let mut configs = Vec::<ConfigState>::new();
    let mut votes = Vec::new();
    let mut last_votes = BTreeMap::new();
    while let Some(part) = parts.next() {
        match part {
            GroupRecord::Configs(states) if votes.is_empty() && !states.is_empty() => {
                for state in states {
                    // the states that an install passed are missing, and none above the base
                    if configs.last().map_or(state.start > head.base, |prev| {
                        prev.start >= state.start
                            || prev.epoch >= state.epoch
                            || state.start > head.base && prev.epoch + 1 != state.epoch
                    }) {
                        return Err(damage("Configs out of order"));
                    }
                    configs.push(state);
                }
            }
            GroupRecord::Open(records) if !configs.is_empty() && !records.is_empty() => {
                for rec in records {
                    let (slot, ballot, rank, sound) = match rec {
                        WalRecord::Joined { .. } if votes.is_empty() => {
                            votes.push(rec);
                            continue;
                        }
                        WalRecord::Named { slot, ballot, own } => {
                            (slot, ballot, u8::from(!own), own == (ballot.round == 0))
                        }
                        WalRecord::Promise {
                            ballot, from, to, ..
                        } => (from, ballot, 2, from.checked_add(1) == Some(to)),
                        // an Accept too: its value stands in an older segment
                        _ => return Err(damage("unexpected record in Open")),
                    };
                    let state = configs.iter().rfind(|state| state.start <= slot);
                    let owner = state.and_then(|state| state.owner(slot));
                    let of_owner = match rec {
                        WalRecord::Promise { owner: named, .. } => owner == Some(named),
                        _ => owner.is_some(),
                    };
                    if !sound
                        || !of_owner
                        || slot < head.base
                        || !state.is_some_and(|s| s.members.iter().any(|m| m.id == ballot.node))
                        || (ballot.round == 0 && Some(ballot.node) != owner)
                    {
                        return Err(damage("invalid open vote"));
                    }
                    if last_votes.insert(slot, (rank, ballot)).is_some_and(
                        |(prev_rank, prev_ballot)| rank <= prev_rank || ballot <= prev_ballot,
                    ) {
                        return Err(damage("open votes out of order"));
                    }
                    votes.push(rec);
                }
            }
            GroupRecord::SegmentEnd { configs: n, opens } => {
                if configs.is_empty() || configs.len() as u64 != n || votes.len() as u64 != opens {
                    return Err(damage("incorrect SegmentEnd counts"));
                }
                // a removed member keeps its place
                let used = configs.last().map_or(0, |state| usize::from(state.next_id));
                if head.revoked_to.len() > width.max(used) {
                    return Err(damage("invalid checkpoint head"));
                }
                if parts.next().is_some() {
                    return Err(damage("records after SegmentEnd"));
                }
                return Ok((head, configs, votes));
            }
            _ => return Err(damage("checkpoint frames out of order")),
        }
    }
    Err(damage("missing SegmentEnd"))
}

/// the highest slot for which a closed segment stays: the highest one that it decides, or that the group
/// after it names. such a value stands in this segment or in one before it, and those go first
pub fn hold(decided: Option<Slot>, next: &[WalRecord]) -> Option<Slot> {
    let named = next.iter().filter_map(|rec| match rec {
        WalRecord::Named { slot, .. } => Some(*slot),
        _ => None,
    });
    decided.max(named.max())
}

/// a group names a vote that no record before it holds, or a vote of round 0 is not that of the owner
#[derive(Debug, PartialEq, Eq)]
pub struct BadVote {
    /// place in the records of the recovery
    pub record: usize,
    pub slot: Slot,
    pub ballot: Ballot,
    /// it is a name
    pub named: bool,
}

impl fmt::Display for BadVote {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (slot, Ballot { round, node }) = (self.slot, self.ballot);
        if self.named {
            write!(
                f,
                "the group names an accept of slot {slot} with ballot {round}.{node}, and no segment before it holds that"
            )
        } else {
            write!(
                f,
                "a vote from slot {slot} on has ballot {round}.{node}, and node {node} is not the owner"
            )
        }
    }
}

/// why the records of a log give no core
#[derive(Debug, PartialEq, Eq)]
pub enum BadLog {
    Vote(BadVote),
    Recovery {
        record: usize,
        why: &'static str,
    },
    /// its table has a state that no change in its slots gives, or that of an install does not go on from the one
    /// before. the log lacks slots, or the table is damaged
    Table {
        /// place in the records of the recovery of the last one with a table. none: only the group has one
        record: Option<usize>,
        epoch: u32,
        /// the first slot that the log does not decide
        cursor: Slot,
    },
    /// a state does not follow the one before it. each with its first slot
    Order {
        record: usize,
        epoch: (u32, Slot),
        after: (u32, Slot),
    },
}

impl BadLog {
    /// the record at fault, by its place in the records of the recovery
    pub fn record(&self) -> Option<usize> {
        match self {
            Self::Vote(vote) => Some(vote.record),
            Self::Recovery { record, .. } => Some(*record),
            Self::Table { record, .. } => *record,
            Self::Order { record, .. } => Some(*record),
        }
    }
}

impl fmt::Display for BadLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Vote(vote) => vote.fmt(f),
            Self::Recovery { why, .. } => f.write_str(why),
            Self::Table { epoch, cursor, .. } => write!(
                f,
                "the log holds epoch {epoch}, and its slots below {cursor} do not give it"
            ),
            Self::Order { epoch, after, .. } => write!(
                f,
                "the log holds epoch {} from slot {} after epoch {} from slot {}",
                epoch.0, epoch.1, after.0, after.1
            ),
        }
    }
}

/// number of oldest closed segments removable after a synced base, from the `hold` of each. exclude the
/// active segment.
pub fn removable_segments(closed: impl IntoIterator<Item = Option<Slot>>, base: Slot) -> usize {
    closed
        .into_iter()
        .take_while(|end| end.is_none_or(|s| s < base))
        .count()
}

impl Output {
    /// may be acted on before the batch's records are durable. a Deliver waits until they are written (a11)
    pub fn early(&self) -> bool {
        matches!(
            self,
            Output::Send { early: true, .. }
                | Output::Deliver { early: true, .. }
                | Output::Chosen { early: true, .. }
        )
    }
}

impl WalRecord {
    pub fn joined(fence: Slot, round: u32) -> WalRecord {
        WalRecord::Joined { fence, round }
    }

    /// the name of a record that has bytes and no rule in this build. a log that holds one is refused:
    /// recover would lose a vote or a decision
    pub fn unsupported(&self) -> Option<&'static str> {
        match self {
            WalRecord::NoopRun { .. } => Some("WalRecord::NoopRun"),
            // it has its rule, but behind a group it says nothing
            WalRecord::Named { .. } => Some("WalRecord::Named"),
            WalRecord::Accept { .. }
            | WalRecord::Decided { .. }
            | WalRecord::Epoch(_)
            | WalRecord::Promise { .. }
            | WalRecord::Noops { .. }
            | WalRecord::NextOwnSlot(_)
            | WalRecord::Joined { .. }
            | WalRecord::Born
            | WalRecord::Recovery(_)
            | WalRecord::Base { .. }
            | WalRecord::Reserved(_) => None,
        }
    }

    /// a learned fact (another quorum's decision): it need not be durable before the outputs
    /// that follow it, because a restarted node relearns it from its peers. every other
    /// record is a vote, claim or join and must be durable before anything that depends on it
    pub fn learned(&self) -> bool {
        matches!(
            self,
            WalRecord::Decided { .. }
                | WalRecord::Noops { .. }
                | WalRecord::Epoch(_)
                | WalRecord::NoopRun { .. }
        )
    }
}

/// why a node does nothing about a change of the configuration that it was asked for
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigRefusal {
    /// as for an entry
    Rejected(RejectReason),
    /// the change is the removal of this node, and it does not leave now
    Leave(LeaveRefusal),
    // reasons to refuse a promotion
    NotLearner,
    /// it is not in the view, or its last heartbeat was made with another wal than the change names
    NotConnected,
    /// so many slots
    Behind(u64),
    /// of the number of voters, or of the one arbiter
    Limit,
    /// after a promotion or the removal of a voter
    NoMajority(NoMajority),
    /// of a promotion: the log of an arbiter begins above what the disk of a master holds, or nobody knows
    Promote(PromoteRefusal),
    /// of a promotion after which an arbiter votes: this master is not alive, and its removal has to come first
    DeadMaster(NodeId),
    /// of the removal of a master that this node does not hear: this voter hears it, and it can have entries
    /// that only it knows
    HeardBy {
        target: NodeId,
        by: NodeId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// r7: no majority heard within lease_ms; or the node leaves, which its owner knows by
    /// `Output::Leaving`
    Fenced,
    /// has not joined, or is not born yet: a first start needs every voter (a12)
    Joining,
    /// settling the uncertain own slots of a previous life at a higher ballot
    Settling,
    /// this node was removed, so the entry gets no slot and is in no log
    Removed,
    /// this node is an arbiter, which owns no slot
    Arbiter,
    /// the log of this arbiter is at its limit (`Core::log_full`)
    LogFull(NodeId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    /// a vote record (not WalRecord::learned) must be durable before acting on any later output
    /// of the same drain that is not early
    Persist(WalRecord),
    /// must be durable before acting on any later output of the same drain that is not early, as a
    /// vote record, but it is no vote
    Remember(PeerRecord),
    /// this node joins, or it takes its first table, and this is the history of the
    /// cluster. it goes to the wal before the records that follow, synced as they are. then the owner of the
    /// links opens them again, and drops each dial that is under way: over a link whose hello did not name it no
    /// vote passes
    Lineage(Lineage),
    /// the open link of this peer is to be closed with this reason: by what the peer says now, or because the own
    /// table names another wal for it. `on_hello` judges the next one
    Refused {
        peer: NodeId,
        refusal: Refusal,
    },
    /// early: may leave before the Persist records of the same batch are durable. only the
    /// first round-0 Propose of a slot under a durable reservation is early; it carries no skip
    /// claim, and the owner's vote follows in an Accepted sent after its accept is durable
    Send {
        to: NodeId,
        msg: Msg,
        early: bool,
    },
    /// gap-free, increasing slot order; restarts from the base after recover. early: the decision
    /// rests on no vote of this node that is not yet durable, so it may be acted on before the
    /// batch's records are durable; once one Deliver is held, later ones are held until synced
    Deliver {
        slot: Slot,
        value: Value,
        early: bool,
    },
    /// the origin's entry got a slot and its self-accept is durable (may repeat with a new slot)
    Proposed {
        id: EntryId,
        slot: Slot,
    },
    /// the origin's entry is chosen; early as for Deliver
    Chosen {
        id: EntryId,
        slot: Slot,
        early: bool,
    },
    ProposeRejected {
        id: EntryId,
        reason: RejectReason,
    },
    ViewChanged {
        view: BTreeSet<NodeId>,
    },
    /// a peer is ahead, and no peer of the view holds the slot at the cursor: only a base file with a
    /// `next` of at least lowest helps. repeated each suspect_ms while that holds, and at once for the first
    /// donor after none. donors: the peers of the view that have such a file, by id, each with the `next` of
    /// its newest one
    NeedBase {
        lowest: Slot,
        donors: Vec<(NodeId, Slot)>,
    },
    /// a change was delivered: the state that it made, or why it is void. every node tells the same of a
    /// slot, but for two reasons that come from the proposer only: `Void::Revoked`, before the Deliver of the
    /// slot, and `Void::Removed`, with `Slot::MAX` as there is no slot
    ConfigDecided {
        id: ChangeId,
        slot: Slot,
        verdict: Result<ConfigState, Void>,
    },
    /// the table or the participants are others now: a valid change was delivered, its ring is in effect,
    /// or a removed node has nothing to do any more. participants: whom to link to, and where
    ConfigChanged {
        current: ConfigState,
        pending: Option<ConfigState>,
        participants: Vec<(NodeId, String)>,
    },
    /// the peer has another state of this epoch (6.8): a wrong genesis or a defect, so an error for the log. its
    /// link is to be closed, and `on_hello` refuses it until the own table changes
    OtherTable {
        peer: NodeId,
        epoch: u32,
    },
    /// the owner has proposed two values for a slot, so one of its two logs is an older copy (a16). an error for
    /// the log, and nothing else came of it here
    TwoValues {
        peer: NodeId,
        slot: Slot,
    },
    /// this node stops its admission until `LeaveEnded`. when its own removal is delivered instead, it stays
    /// closed
    Leaving,
    LeaveEnded,
}

#[derive(Default, PartialEq, Eq)]
struct SlotState {
    promised: Ballot,
    accepted: Option<(Ballot, Value)>,
    /// round-0 value of the owner, if seen
    proposal: Option<Value>,
    /// voters whose round-0 accept is durable: this node from its own accept record, others from
    /// their Accepted (the owner's included: receiving a Propose is not its vote)
    votes: u64,
}

#[derive(PartialEq, Eq)]
struct Pending {
    value: Value,
    skip_from: Slot,
    /// when it was proposed. each further copy is in `Peer::owed`
    sent_at: u64,
    /// proposed by this process; false for entries recovered from the wal (a7: never re-proposed)
    live: bool,
    /// place of the entry among those that this process took over (r8)
    arrival: u64,
    /// a peer has promised the slot to a higher ballot
    nacked: bool,
    /// the first Propose; sent_at moves with each repetition
    began: u64,
    ring: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Prepare,
    Accept,
    /// beaten by a higher ballot, first told at since; the next ballot starts at until
    Backoff {
        since: u64,
        until: u64,
    },
}

#[derive(PartialEq, Eq)]
struct Revocation {
    ballot: Ballot,
    /// of all its slots (r9)
    ring: u32,
    to: Slot,
    phase: Phase,
    got: u64,
    sent_at: u64,
    /// repetitions of the message of this phase
    times: u32,
    /// first Prepare of this ballot; sent_at moves with each repetition
    began: u64,
    /// bound of the quiet time after a nack; doubles with each beaten ballot up to QUIET_LEASES
    quiet_limit: u64,
    best: BTreeMap<Slot, (Ballot, Value)>,
    values: Vec<(Slot, Value)>,
}

/// a3: the one open question for decided values
#[derive(Clone, Copy, PartialEq, Eq)]
struct Fetch {
    peer: NodeId,
    from: Slot,
    at: u64,
    times: u32,
}

/// the last `Output::NeedBase`
#[derive(Clone, Copy, PartialEq, Eq)]
struct Need {
    at: u64,
    lowest: Slot,
    /// it had a donor
    named: bool,
}

/// where a node gives votes: what its heartbeat says, or the state of this node
#[derive(Clone, Copy, PartialEq, Eq)]
struct Standing {
    joined: bool,
    born: bool,
    fence: Option<Slot>,
    cursor: Slot,
    /// of its log, and nothing of a vote. it stands here because a promotion is judged by the base and the join
    /// of one heartbeat
    base: Slot,
}

impl Standing {
    /// a12: it gives votes from its fence on. a node can have joined while another wal of the birth list has
    /// not, and a learner can be born and no voter
    fn votes(&self) -> bool {
        self.joined && self.born
    }

    /// whether the node can help decide every slot at or above c. below its fence it can only
    /// report slots it already knows as decided (a12). the caller checks liveness separately
    fn has_votes(&self, c: Slot) -> bool {
        self.votes() && self.fence.is_some_and(|fence| fence <= self.cursor.max(c))
    }
}

/// what we know of a peer; progress is per link, so a new link or a lower cursor (a new
/// incarnation) starts it over
#[derive(Default, PartialEq, Eq)]
struct Peer {
    /// this node has settled all slots of this owner here, by its own map (r8)
    scanned: Range<Slot>,
    last_heard: Option<u64>,
    /// the last heartbeat with its arrival. a new link leaves it here until its first heartbeat: the
    /// lease counts it for lease_ms, and nothing else counts it without `heartbeat_seen`
    word: Option<(u64, Standing)>,
    /// a12: the wal that said all that is kept here, by its hello and its heartbeats (`Peer::is_of`)
    wal: Option<u64>,
    /// on the present link
    heartbeat_seen: bool,
    cursor: Slot,
    applied: Option<Slot>,
    /// of its log, from its last heartbeat or a Compacted
    base: Slot,
    have: Option<Slot>,
    /// every slot below it is decided on its disk
    durable: Slot,
    /// `Heartbeat::durables` and `Heartbeat::hold`, as it said them last on the present link
    durables: Vec<(NodeId, u64, Slot)>,
    hold: Hold,
    /// it has another state of an epoch that this node knows too, by the table of now
    other_table: bool,
    // of its last heartbeat on the present link
    epoch: u32,
    digest: u64,
    config_seen: Option<Slot>,
    /// whether it has joined and is born, as it said last on the present link, also in its hello, or on the
    /// last one while there is none. none after `on_link_up`, which knows no hello, until the first heartbeat
    says: Option<(bool, bool)>,
    /// whom it hears, as it said last on the present link. none: it said nothing there yet
    hears: Option<Vec<(NodeId, u8)>>,
    /// by its lists of the last suspect_ms no majority chooses what it proposes (r15)
    alone: bool,
    /// when its list last named a majority, or its first one on this link came
    reached: u64,
    /// a `Join` on the open link has no answer yet
    question: bool,
    /// a3: the messages with values that wait for room in the queue of the link, or for an answer
    owed: BTreeMap<(Slot, What), Owed>,
    /// a3: the prepares whose promise found no room, each at its `Core::place`. so there are `lead` at most
    prepares: BTreeMap<Slot, Kept>,
    waits: Waits,
    /// bytes of values in the queue: what its owner read last, and what went into it since
    queued: usize,
    /// each owner that its last list leaves out, with the end of the last piece on this link (r6, relay)
    passed: BTreeMap<NodeId, Slot>,
}

/// what a prepare says
#[derive(Clone, Copy, PartialEq, Eq)]
struct Kept {
    ballot: Ballot,
    owner: NodeId,
    from: Slot,
    to: Slot,
    ring: u32,
}

/// by its slot, which is the first one of a range, or the place of a prepare
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum What {
    /// an own proposal
    Proposal,
    /// for a range of this owner
    Accept(NodeId),
    /// the decided values from here on, for the one open question of the peer
    Answer,
    /// for a range of this owner, from `Peer::prepares`
    Promise(NodeId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Owed {
    /// of the last copy, or since when it waits for its first
    at: u64,
    /// copies that went out. none: it goes as soon as there is room
    times: u32,
}

/// what the last round found no room for
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Waits {
    /// or only repeats
    #[default]
    Nothing,
    /// a first copy
    First,
    /// the lowest slot, which holds up all others
    Lowest,
    /// the answer to a question. what is missing there is decided, so nothing else brings it
    Answer,
    /// the promise for the slot at the cursor of the peer. no other node may have its value
    Promise,
}

impl Waits {
    /// nothing else with values goes to the peer
    fn holds_the_turn(self) -> bool {
        matches!(self, Waits::Lowest | Waits::Answer | Waits::Promise)
    }
}

/// the order in one round
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Turn {
    NeedsNoRoom,
    /// the lowest slot after `PATIENCE`, the answer, and the promise that the peer stands at, in this circle.
    /// the one that found no room in the last round begins
    Circle(u8),
    /// by the number of copies, then by the slot
    Other,
    /// a promise for another owner. its owner is often only slow, and then the values go to the peer twice
    LaterPromise,
}

impl Owed {
    fn new(at: u64) -> Self {
        Owed { at, times: 0 }
    }
}

impl Revocation {
    fn prepare(&self, owner: NodeId, from: Slot) -> Msg {
        Msg::Prepare {
            ballot: self.ballot,
            owner,
            from,
            to: self.to,
            ring: self.ring,
        }
    }

    fn accept(&self, owner: NodeId, from: Slot) -> Msg {
        Msg::Accept {
            ballot: self.ballot,
            owner,
            from,
            to: self.to,
            values: self.values.clone(),
            ring: self.ring,
        }
    }
}

#[cfg(test)]
thread_local! {
    static OWNER_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Peer {
    /// the two ends of a claim can arrive in either order. remember only one contiguous run.
    /// alternating disjoint claims can repeat a scan. fresh claims advance in slot order, but a
    /// retransmitted proposal can still carry an old claim.
    fn unscanned(&mut self, from: Slot, to: Slot) -> [Range<Slot>; 2] {
        let old = &mut self.scanned;
        if to < old.start || from > old.end {
            *old = from..to;
            return [from..to, 0..0];
        }
        let gaps = [from..to.min(old.start), from.max(old.end)..to];
        old.start = old.start.min(from);
        old.end = old.end.max(to);
        gaps
    }

    /// `total` is what the link holds
    fn takes(&mut self, bytes: usize, limit: usize, total: usize) -> bool {
        // an entry of a million arguments weighs more than its frame. it goes when next to nothing waits
        let above = (total / 4 * 3).saturating_sub(bytes).max(total / 64);
        let room = self.queued <= limit.min(above);
        if room {
            self.queued = self.queued.saturating_add(bytes);
        }
        room
    }

    fn reset(&mut self) {
        *self = Peer {
            last_heard: self.last_heard,
            word: self.word,
            wal: self.wal,
            other_table: self.other_table,
            question: self.question,
            says: self.says,
            // a restart of the peer empties no queue here
            queued: self.queued,
            ..Peer::default()
        };
    }

    /// a12: from here on this wal is the one of the id. what another one said of its disk, its join or its cursor is
    /// forgotten, whatever its link does
    fn is_of(&mut self, wal: u64) {
        if self.wal.is_some_and(|known| known != wal) {
            *self = Peer {
                other_table: self.other_table,
                queued: self.queued,
                ..Peer::default()
            };
        }
        self.wal = Some(wal);
    }
}

/// values in one answer
const FETCH_BATCH: usize = 512;
/// and slots, those of its runs of noops counted: what the peer takes over in one turn
const ANSWER_SLOTS: usize = 4096;
/// slots between two stamps: what `stamp_at` folds at most
const STAMP_EVERY: Slot = 4096;
/// own slots reserved ahead of use, so that their Propose can leave before the accept is durable
const RESERVE_OWN: u64 = 64;
/// windows a stuck owner revokes at once
const STUCK_BURST: usize = 16;
/// open ranges of one owner, each of one period: in a seal, and as far as one call asks for more than one range of an
/// owner that no majority hears
const SEAL_BURST: usize = 256;
/// heartbeat periods in which the owners claim their slots below a ring change by themselves
const SEAL_GRACE: u64 = 4;
/// what a value weighs beside its arguments, and an argument beside its bytes: the handle in memory of each
/// one that waits. the owner of a link has a budget for that too
const VALUE_BYTES: usize = 128;
const ARG_BYTES: usize = 32;
/// a run of noops: two slots, each at its longest. in a promise also a ballot
const RUN_BYTES: usize = 20;
const PROMISED_RUN_BYTES: usize = RUN_BYTES + 9;
/// largest quiet time after a nack, in lease_ms
const QUIET_LEASES: u64 = 8;
/// one state of the table of configurations, with its lists read out once, so
/// that no lookup of a slot walks the members
#[derive(PartialEq, Eq)]
struct State {
    config: ConfigState,
    /// every list is in ascending order of the ids
    members: Vec<NodeId>,
    /// the position of a voter here is its bit in a vote bitmap (r10)
    voters: Vec<NodeId>,
    /// slot s is owned by owners[(s - ring_start) % period]
    owners: Vec<NodeId>,
    majority: usize,
    digest: u64,
}

impl State {
    fn new(config: ConfigState) -> State {
        State {
            digest: config.digest(),
            members: config.members.iter().map(|m| m.id).collect(),
            voters: config.voters().map(|m| m.id).collect(),
            owners: config.owners().map(|m| m.id).collect(),
            majority: config.majority(),
            config,
        }
    }

    fn has(&self, node: NodeId) -> bool {
        self.members.binary_search(&node).is_ok()
    }

    /// the length of the ring in slots: one for each owner
    fn period(&self) -> u64 {
        self.owners.len() as u64
    }

    /// nothing for a node that is no voter
    fn bit(&self, node: NodeId) -> u64 {
        self.voters.binary_search(&node).map_or(0, |i| 1 << i)
    }

    /// first slot >= s of this ring that is owned by owner, if the ring has no end; `Slot::MAX`, past
    /// every range, for a node that owns none
    fn own_at_or_after(&self, owner: NodeId, s: Slot) -> Slot {
        let (period, start) = (self.period(), self.config.ring_start);
        let s = s.max(start);
        self.owners.binary_search(&owner).map_or(Slot::MAX, |i| {
            s + (i as u64 + period - (s - start) % period) % period
        })
    }
}

/// the states that a node knows, by their first slots: from the one in force at the base on. a ring
/// change that is decided and not in effect yet is the last one. states of one ring stand side by side
#[derive(PartialEq, Eq)]
struct Table {
    states: Vec<State>,
    /// how many of them follow from the values below the cursor. all, but in `recover`: it reads the
    /// states of the log before its cursor gets there
    judged: usize,
    /// in `recover` a change gave another state than the log has
    wrong: bool,
}

impl Table {
    fn new(states: Vec<ConfigState>) -> Table {
        Table {
            wrong: false,
            judged: states.len(),
            states: states.into_iter().map(State::new).collect(),
        }
    }

    /// from its slot on the table is the one of an install. the older states that this node knew stay in front,
    /// until a trim, although others can be missing behind them: they name the voters that were removed since
    fn install(&mut self, base: &ConfigBase) {
        let old = |state: &State| state.config.epoch < base.current.epoch;
        // a node without a table has one state, without a member
        self.states
            .retain(|state| old(state) && !state.config.members.is_empty());
        let states = [Some(&base.current), base.pending.as_ref()];
        let states = states.into_iter().flatten().cloned();
        self.states.extend(states.map(State::new));
        self.judged = self.states.len();
    }

    /// the state in force at a slot and the ring change that is pending there
    fn base_at(&self, slot: Slot) -> ConfigBase {
        let i = self.index(slot);
        let next = self.states.get(i + 1).map(|state| &state.config);
        let pending = next.filter(|state| state.decided_at().is_some_and(|c| c < slot));
        ConfigBase {
            at: slot,
            current: self.states[i].config.clone(),
            pending: pending.cloned(),
        }
    }

    fn index(&self, s: Slot) -> usize {
        let after = self.states.partition_point(|state| state.config.start <= s);
        after.saturating_sub(1)
    }

    /// the state in force at s, for a slot at or above the base. it is a fact below the window (r8), and
    /// above it when the starter of an action has named its ring (r14)
    fn at(&self, s: Slot) -> &State {
        &self.states[self.index(s)]
    }

    /// what the next change is judged by, a pending one included (5.2)
    fn newest(&self) -> &State {
        &self.states[self.judged - 1]
    }

    fn push(&mut self, state: ConfigState) {
        self.states.push(State::new(state));
        self.judged = self.states.len();
    }

    /// the state in force at this slot is the first one that stays
    fn cut(&mut self, from: Slot) {
        let below = self.index(from);
        self.states.drain(..below);
        self.judged -= below;
    }

    /// how many states follow from the values below the base alone
    fn judged_below(&self, base: Slot) -> usize {
        let above = self.states[1..].iter();
        let below = above.take_while(|x| x.config.decided_at().is_some_and(|c| c < base));
        1 + below.count()
    }

    /// r9: the first slot of the ring after the one of s
    fn ring_end(&self, s: Slot) -> Slot {
        let i = self.index(s);
        let ring = self.states[i].config.ring;
        let next = self.states[i + 1..].iter().find(|x| x.config.ring != ring);
        next.map_or(Slot::MAX, |state| state.config.start)
    }

    /// r9: [from, to), cut where a ring starts
    fn rings(&self, from: Slot, to: Slot) -> impl Iterator<Item = (Slot, Slot)> {
        let part = move |lo: Slot| (lo < to).then(|| (lo, to.min(self.ring_end(lo))));
        std::iter::successors(part(from), move |&(_, end)| part(end))
    }

    /// r14: whether the ring of this number is known here as the one of every slot in [from, to)
    fn has_ring(&self, ring: u32, from: Slot, to: Slot) -> bool {
        from < to
            && [from, to - 1]
                .iter()
                .all(|&s| self.at(s).config.ring == ring)
    }
}

/// a voter that a ring change removed: the first slot without it, and whether every voter that is left
/// holds all slots below that one
#[derive(Clone, Copy, PartialEq, Eq)]
struct Retiring {
    end: Slot,
    closed: bool,
}

/// this node is to order its own removal
#[derive(PartialEq, Eq)]
struct Leave {
    change: ConfigChange,
    /// the origin, if it is another node; none after a restart too
    asker: Option<NodeId>,
    /// where it is proposed, once every other value of this node has a decided slot
    slot: Option<Slot>,
}

#[derive(PartialEq, Eq)]
pub struct Core {
    cfg: CoreConfig,
    table: Table,
    out: Vec<Output>,
    loopback: VecDeque<Msg>,
    now: u64,
    /// when the message in hand came to this node
    came: u64,
    start: Option<u64>,
    next_hb: u64,
    // acceptor
    slots: BTreeMap<Slot, SlotState>,
    /// by id, as `revoke_end`. an owner that is not here has 0
    revoked_to: BTreeMap<NodeId, Slot>,
    max_round: u32,
    // frontiers from records only. incoming messages and reservation settlement can move
    // the corresponding live fields without advancing these.
    written_round: u32,
    written_noop_from: Slot,
    last_joined: Option<WalRecord>,
    // learner
    /// the first slot whose value this core holds. a slot below it is decided for ever, and its value
    /// is gone
    base: Slot,
    /// as `t_eff` of `WalRecord::Base`
    base_t_eff: Option<u64>,
    /// for the heartbeats: `next` of the newest base file that this node can serve
    have: Option<Slot>,
    decided: BTreeMap<Slot, Value>,
    /// last non-noop below the cursor, and one past the last such slot that this node owned
    last_delivered: Option<Slot>,
    after_own: Slot,
    /// the highest ts_ms of the entries that the cursor has passed
    latest: u64,
    /// `latest` as it was at each `STAMP_EVERY`th cursor above the base, so that nobody folds a whole log
    stamps: BTreeMap<Slot, u64>,
    /// the slots from the base on that hold a change of the configuration, accepted or decided
    configs: BTreeSet<Slot>,
    /// r7: the slots at or above the cursor that a peer has named as its `config_seen`, and since when. what a
    /// peer takes back stays, because the slot was used and the cursor will pass it
    news: BTreeMap<Slot, u64>,
    cursor: Slot,
    cursor_moved: u64,
    fetch_mark: Option<Slot>,
    fetch: Option<Fetch>,
    /// the last NeedBase, while a base file is needed
    need_base: Option<Need>,
    max_seen: Option<Slot>,
    /// highest slot with an accept record of an entry here; never lowered by a decision
    max_accepted: Option<Slot>,
    // proposer
    /// r17: none on a node that does not give way
    giving: Option<Giving>,
    /// r11: this node proposes nothing below it any more. any slot, not only an own one
    bound: Slot,
    /// no own proposal lies at or above it, so the claim begins there
    noop_from: Slot,
    /// the bound that the log holds, by a NextOwnSlot or an own proposal: the end of the claim
    claimed: Slot,
    announced: Slot,
    /// own slots below it that the claim covers are noop here: it follows the claim, and stays in the
    /// window
    skipped_to: Slot,
    /// r16: the first slot of the state without this node, `Slot::MAX` for a member. it holds nothing there
    end: Slot,
    /// the peers say that this node was removed (6.6)
    refused: bool,
    /// when this node delivered the last valid change, or started
    sealed_at: u64,
    /// r7: when this process delivered the last valid change. none for one that its log held: a start begins no
    /// time in which a node may do more
    delivered_at: Option<u64>,
    leaving: Option<Leave>,
    /// of the last leave that began here: a copy of the question begins no second one
    last_leave: Option<ChangeId>,
    /// r8: values without a slot, by their arrival. they wait for the window or the lease
    waiting: BTreeMap<u64, Value>,
    arrivals: u64,
    /// a12: none while joining
    fence: Option<Slot>,
    /// a12: the log holds `Born`
    born: bool,
    /// a vote can follow a new word of the join or of the birth: the next heartbeat goes before it, so that no
    /// peer counts the vote and has no record of the word
    say: bool,
    /// reservation: emitted, handed out by drain, and known durable through synced
    reserved: Slot,
    reserve_drained: Slot,
    reserve_durable: Slot,
    /// slot ranges this node accepted or skipped since the last drain, and those drained
    /// since the last sync; a decision inside one of them is not acted on before the sync
    fresh_votes: Vec<(Slot, Slot)>,
    drained_votes: Vec<(Slot, Slot)>,
    /// a Deliver waits for the sync, so every later one does too (gap-free order)
    held_fresh: bool,
    held_drained: bool,
    /// own slots [from, to) of a previous life that an early Propose may have used; settled at a
    /// higher ballot before this node proposes or claims anything from there on
    uncertain: Option<(Slot, Slot)>,
    pending: BTreeMap<Slot, Pending>,
    revocations: BTreeMap<(NodeId, Slot), Revocation>,
    revocations_started: u64,
    /// every slot of the owner from the cursor to here was in a range of this node
    revoke_end: BTreeMap<NodeId, Slot>,
    /// a range has ended since the last look below the pending ring
    range_done: bool,
    /// the cursor at the last drain, at the last `wal_durable` after it, and as all peers heard it
    drained: Slot,
    durable: Slot,
    told: Slot,
    retiring: BTreeMap<NodeId, Retiring>,
    // peers
    /// the participants, this node included
    peers: BTreeMap<NodeId, Peer>,
    /// one small item for each id that this process ever had a link to, also while no list names it. an id comes
    /// only once and has 16 bits, so nothing here is removed
    links: BTreeMap<NodeId, LinkState>,
    joins: Joins,
    reports: Reports,
    view: BTreeSet<NodeId>,
    applied: Option<Slot>,
    applied_dirty: bool,
    /// `count_retained`, kept up with each change. none on a node that is no arbiter, and until the next call that
    /// brings a time
    retained: Option<u64>,
    /// what a jump has passed, for the next `trim_arbiter`
    jumped: BTreeMap<Slot, Value>,
    /// an arbiter at its limit, until its log is well below
    full: bool,
    /// since when a voter of the view is further ahead than the window
    behind_since: Option<u64>,
}

/// bound of a quiet time after a nack, never above QUIET_LEASES
fn quiet_limit(cfg: &CoreConfig, ms: u64) -> u64 {
    ms.min(cfg.lease_ms.saturating_mul(QUIET_LEASES))
}

/// a node's share of the a8 startup target: its delivery cursor, and the slot after its highest
/// durable accept of an entry. an acknowledged entry is durably accepted by a majority, which
/// meets the startup majority even when no node kept its decision
pub fn witnessed(cursor: Slot, accepted: Option<Slot>) -> Slot {
    cursor.max(accepted.map_or(0, |slot| slot + 1))
}

/// a node's startup witness, if it counts as one (a8): a node without Joined never counts. a promoted
/// voter gave no vote below its fence; it counts only when its witness reaches that.
pub fn own_witness(cursor: Slot, accepted: Option<Slot>, fence: Option<Slot>) -> Option<Slot> {
    let local = witnessed(cursor, accepted);
    fence.is_some_and(|fence| local >= fence).then_some(local)
}

/// the owner's vote for its round-0 proposal of slot s with its skip claim before s; sent only
/// once its accept is durable
fn owner_vote(owner: NodeId, s: Slot, skip_from: Slot) -> Msg {
    Msg::Accepted {
        slot: s,
        ballot: Ballot::implicit(owner),
        skip: Skip::new(skip_from, s),
    }
}

/// decided values in the order of their slots, and their noops as runs
fn explicit(values: Vec<(Slot, Value)>) -> Msg {
    let (mut entries, mut noops) = (Vec::new(), Vec::<(Slot, Slot)>::new());
    for (s, v) in values {
        match noops.last_mut() {
            _ if v != Value::Noop => entries.push((s, v)),
            Some(run) if run.1 == s => run.1 += 1,
            _ => noops.push((s, s + 1)),
        }
    }
    Msg::Entries { entries, noops }
}

/// the values of an answer in the order of their slots. none for one that no node sends: more values or more slots than
/// an answer has, or a slot twice or out of its place
fn answered(entries: Vec<(Slot, Value)>, noops: &[(Slot, Slot)]) -> Option<Vec<(Slot, Value)>> {
    FETCH_BATCH.checked_sub(entries.len())?;
    let mut left = (ANSWER_SLOTS - entries.len()) as u64;
    for (from, to) in noops {
        left = left.checked_sub(to.checked_sub(*from).filter(|width| *width > 0)?)?;
    }
    let ordered =
        entries.is_sorted_by_key(|(s, _)| *s) && noops.is_sorted_by_key(|(from, _)| *from);
    let noops = noops.iter().flat_map(|(from, to)| *from..*to);
    let mut values = entries;
    values.extend(noops.map(|s| (s, Value::Noop)));
    values.sort_unstable_by_key(|(s, _)| *s);
    let once = values.windows(2).all(|pair| pair[0].0 < pair[1].0);
    (ordered && once).then_some(values)
}

/// a3: the answer to a question from slot lo on. it is cut at so many bytes, and the peer asks for the rest.
/// the first value goes whatever its size, above a gap too, else nobody would ever get it
fn answer_from(decided: &BTreeMap<Slot, Value>, lo: Slot, mut left: usize) -> Vec<(Slot, Value)> {
    let batch = decided.range(lo..).take(ANSWER_SLOTS).enumerate();
    let (mut run, mut values) = (None, 0);
    let fits = batch.take_while(|(i, (s, v))| {
        let more = run == Some(**s);
        run = (**v == Value::Noop).then_some(**s + 1);
        let bytes = match run {
            Some(_) if more => 0,
            Some(_) => RUN_BYTES,
            None => value_bytes(v),
        };
        values += usize::from(**v != Value::Noop);
        let fits = *i == 0 || bytes <= left && values <= FETCH_BATCH;
        left = left.saturating_sub(bytes);
        fits
    });
    fits.map(|(_, (s, v))| (*s, v.clone())).collect()
}

fn value_bytes(value: &Value) -> usize {
    let args = |args: &[bytes::Bytes]| -> usize { args.iter().map(|a| a.len() + ARG_BYTES).sum() };
    let value = match value {
        Value::Entry(e) => {
            let watch = e.watch.iter().map(|w| w.key.len() + VALUE_BYTES);
            let boundaries = e.boundaries.iter().map(|b| args(&b.keys) + ARG_BYTES);
            let cmds = e.cmds.iter().map(|cmd| args(cmd) + ARG_BYTES);
            let touches = e.touches.iter().map(|t| match t {
                Touch::Key { key, .. } => key.len() + VALUE_BYTES,
                Touch::Db(_) | Touch::All => ARG_BYTES,
            });
            let rest = watch.chain(boundaries).chain(touches);
            args(&e.keys) + cmds.chain(rest).sum::<usize>()
        }
        Value::Control { body, .. } => body.len(),
        Value::Config(_) => MAX_ADDR_LEN,
        Value::Noop => 0,
    };
    VALUE_BYTES + value
}

/// a3: the bytes of the values in a message, a little more than less. zero for one without values
pub fn value_bytes_of(msg: &Msg) -> usize {
    let sum = |values: &[(Slot, Value)]| values.iter().map(|(_, v)| value_bytes(v)).sum();
    match msg {
        Msg::Propose { value, .. } => value_bytes(value),
        Msg::Accept { values, .. } | Msg::Decide { values, .. } => sum(values),
        Msg::Entries { entries, noops } => sum(entries) + noops.len() * RUN_BYTES,
        Msg::Promise {
            accepted,
            decided,
            noops,
            ..
        } => {
            let accepted = accepted.iter().map(|(_, _, v)| value_bytes(v));
            accepted.sum::<usize>() + sum(decided) + noops.len() * PROMISED_RUN_BYTES
        }
        _ => 0,
    }
}

/// retransmission of an own pending proposal, accept durable: the proposal and the owner's vote
fn proposal(owner: NodeId, s: Slot, p: &Pending) -> [Msg; 2] {
    let propose = Msg::Propose {
        slot: s,
        value: p.value.clone(),
        skip_from: p.skip_from,
        ring: p.ring,
    };
    [propose, owner_vote(owner, s, p.skip_from)]
}

/// check the initial table and allow an empty one for a node waiting to join
fn check_table(cfg: &CoreConfig) -> Result<(), String> {
    if cfg.lead_override == Some(0) {
        return Err("a window of 0 slots".into());
    }
    if cfg.arbiter_log_bytes == 0 {
        return Err("no room for the log of an arbiter".into());
    }
    if cfg.base == ConfigBase::genesis(0) {
        // a new node, which takes its table from a member
        return Ok(());
    }
    check_first(&cfg.base, cfg.pair_first || cfg.origin.is_some())?;
    let members = &cfg.base.current.members;
    if !members.iter().any(|m| m.id == cfg.me) {
        let ids: Vec<NodeId> = members.iter().map(|m| m.id).collect();
        return Err(format!("node {} is no member of {ids:?}", cfg.me));
    }
    Ok(())
}

/// the same for the first table of a log, whoever reads it. `pair`: two data voters alone can be that table, in the
/// simulator (`CoreConfig::pair_first`) and after a restore, where an operator has named the voters
fn check_first(base: &ConfigBase, pair: bool) -> Result<(), String> {
    let ConfigBase {
        at,
        current: state,
        pending,
    } = base;
    // the genesis at slot 0, or a restored state
    if (state.start, state.ring_start, state.ring) != (*at, *at, state.epoch) {
        return Err(format!(
            "a history starts with a new ring at its first slot, not at slot {at} with epoch {} from slot {}, ring {} from slot {}",
            state.epoch, state.start, state.ring, state.ring_start
        ));
    }
    if let Some(m) = state.members.iter().find(|m| m.uid.is_some()) {
        return Err(format!("member {} has a uid, which the birth gives", m.id));
    }
    if pending.is_some() {
        return Err("a change of the configuration is pending".into());
    }
    if state.lead == 0 {
        return Err("a window of 0 slots".into());
    }
    let voters = state.voters().count();
    if !(1..=MAX_VOTERS).contains(&voters) {
        return Err(format!("{voters} voters, not 1 to {MAX_VOTERS}"));
    }
    if let Some(m) = state.members.iter().find(|m| !m.voting) {
        return Err(format!("member {} does not vote", m.id));
    }
    // an arbiter is the third voter beside two masters. each other ring with one is a step
    // between two changes
    let masters = state.owners().count();
    match voters - masters {
        0 if masters == 2 && !pair => {
            return Err("2 data voters alone: the loss of one would stop the other".into());
        }
        0 => {}
        1 if masters == 2 => {}
        1 => return Err(format!("an arbiter beside {masters} data voters, not 2")),
        arbiters => return Err(format!("{arbiters} arbiters, not 1")),
    }
    let ids: Vec<NodeId> = state.members.iter().map(|m| m.id).collect();
    if !ids.is_sorted_by(|a, b| a < b) || ids.contains(&NO_NODE) {
        return Err(format!("the ids {ids:?} are not ascending ids of nodes"));
    }
    // an id below it was used, and an addition keeps the ids in order
    if ids.last().is_some_and(|id| *id >= state.next_id) {
        return Err(format!("the next id is {} beside {ids:?}", state.next_id));
    }
    Ok(())
}

impl Core {
    pub fn new(cfg: CoreConfig) -> Self {
        Self::recover(cfg, None, [])
    }

    /// called at a rotation after the current batch was written and synced.
    pub fn checkpoint(&self) -> CheckpointGroup {
        assert!(
            !self.out.iter().any(|out| matches!(out, Output::Persist(_))),
            "checkpoint before the current records were drained"
        );
        let me = self.cfg.me;
        let floor = self.base.max(self.fence.unwrap_or(0));
        let next_own = self.claimed.max(floor);
        let noop_from = self.written_noop_from.max(floor);
        let noop_from = noop_from.max(self.after_own_entries());
        let max_seen = self
            .max_accepted
            .max(self.fence.and_then(|f| f.checked_sub(1)))
            .max(
                self.checkpoint_tail(None)
                    .rfind(|(_, v)| **v != Value::Noop)
                    .map(|(&s, _)| s)
                    .or(self.last_delivered),
            );
        let first = &self.cfg.base.current.members;
        let mut revoked_to = vec![0; first.last().map_or(0, |m| usize::from(m.id) + 1)];
        for (&id, &end) in self.revoked_to.iter().filter(|(_, end)| **end > 0) {
            let id = usize::from(id);
            revoked_to.resize(revoked_to.len().max(id + 1), 0);
            revoked_to[id] = end;
        }
        let head = Checkpoint {
            base: self.base,
            base_t_eff: self.base_t_eff,
            cursor: self.cursor,
            max_round: self.written_round,
            revoked_to,
            next_own,
            noop_from,
            reserved: self.reserved,
            max_accepted: self.max_accepted,
            max_seen,
            born: self.born,
        };
        let mut open: Vec<_> = self.last_joined.iter().cloned().collect();
        for (&from, state) in &self.slots {
            let owner = self.owner(from);
            let mut name = |ballot, own| {
                open.push(WalRecord::Named {
                    slot: from,
                    ballot,
                    own,
                })
            };
            if state.votes & self.table.at(from).bit(me) != 0 && state.proposal.is_some() {
                name(Ballot::implicit(owner), true);
            }
            if let Some((ballot, _)) = &state.accepted
                && ballot.round != 0
            {
                name(*ballot, false);
            }
            if state.promised.round != 0
                && state
                    .accepted
                    .as_ref()
                    .is_none_or(|(b, _)| *b < state.promised)
            {
                open.push(WalRecord::Promise {
                    ballot: state.promised,
                    owner,
                    from,
                    to: from + 1,
                });
            }
        }
        let states = self.table.states.iter().map(|state| state.config.clone());
        (head, states.collect(), open)
    }

    /// `try_recover` of a log that is known to be whole
    pub fn recover(
        cfg: CoreConfig,
        checkpoint: Option<(Checkpoint, Vec<ConfigState>)>,
        records: impl IntoIterator<Item = WalRecord>,
    ) -> Self {
        Self::try_recover(cfg, checkpoint, records).unwrap_or_else(|lost| panic!("{lost}"))
    }

    /// rebuilds durable state from the wal; a wal without Joined starts the node as joining. the records
    /// are those of the oldest group and of the log after it, with the names of each later group in its
    /// place. a name adds nothing: its vote stands before it, or lies below the base that the log ends with.
    /// a vote of round 0 that is not that of the owner is damage, wherever it stands
    pub fn try_recover(
        cfg: CoreConfig,
        checkpoint: Option<(Checkpoint, Vec<ConfigState>)>,
        records: impl IntoIterator<Item = WalRecord>,
    ) -> Result<Self, BadLog> {
        if let Err(fault) = check_table(&cfg) {
            panic!("the core starts from no such table: {fault}");
        }
        Self::read_log(cfg, checkpoint, records)
    }

    /// `recover` without the check of the first table, which a test can leave out on purpose
    #[cfg(test)]
    fn rebuild(
        cfg: CoreConfig,
        checkpoint: Option<(Checkpoint, Vec<ConfigState>)>,
        records: impl IntoIterator<Item = WalRecord>,
    ) -> Self {
        Self::read_log(cfg, checkpoint, records).unwrap_or_else(|lost| panic!("{lost}"))
    }

    fn read_log(
        cfg: CoreConfig,
        checkpoint: Option<(Checkpoint, Vec<ConfigState>)>,
        records: impl IntoIterator<Item = WalRecord>,
    ) -> Result<Self, BadLog> {
        let (head, states) = match checkpoint {
            Some((head, states)) => (Some(head), states),
            None => (None, vec![cfg.first_state()]),
        };
        let first = cfg.base.at;
        let mut c = Core {
            out: Vec::new(),
            loopback: VecDeque::new(),
            now: 0,
            came: 0,
            start: None,
            next_hb: 0,
            slots: BTreeMap::new(),
            revoked_to: BTreeMap::new(),
            max_round: 0,
            written_round: 0,
            written_noop_from: 0,
            last_joined: None,
            base: first,
            base_t_eff: (first == 0).then_some(0),
            have: None,
            decided: BTreeMap::new(),
            last_delivered: None,
            after_own: 0,
            latest: 0,
            stamps: BTreeMap::new(),
            configs: BTreeSet::new(),
            news: BTreeMap::new(),
            cursor: 0,
            cursor_moved: 0,
            fetch_mark: None,
            fetch: None,
            need_base: None,
            max_seen: None,
            max_accepted: None,
            giving: cfg.ahead.map(Giving::new),
            bound: 0,
            noop_from: 0,
            claimed: 0,
            announced: 0,
            skipped_to: 0,
            end: Slot::MAX,
            refused: false,
            sealed_at: 0,
            delivered_at: None,
            leaving: None,
            last_leave: None,
            waiting: BTreeMap::new(),
            arrivals: 0,
            fence: None,
            born: false,
            say: false,
            reserved: 0,
            reserve_drained: 0,
            reserve_durable: 0,
            fresh_votes: Vec::new(),
            drained_votes: Vec::new(),
            held_fresh: false,
            held_drained: false,
            uncertain: None,
            pending: BTreeMap::new(),
            revocations: BTreeMap::new(),
            revocations_started: 0,
            revoke_end: BTreeMap::new(),
            range_done: false,
            drained: 0,
            durable: 0,
            told: 0,
            retiring: BTreeMap::new(),
            peers: BTreeMap::new(),
            links: BTreeMap::new(),
            joins: Joins::default(),
            reports: Reports::default(),
            view: BTreeSet::new(),
            applied: None,
            applied_dirty: false,
            retained: None,
            jumped: BTreeMap::new(),
            full: false,
            behind_since: None,
            table: Table::new(states),
            cfg,
        };
        let me = c.cfg.me;
        let mut own = BTreeMap::new();
        let mut checkpoint_cursor = first;
        let mut reserved = 0;
        if let Some(head) = head {
            checkpoint_cursor = head.cursor;
            c.base = head.base;
            c.base_t_eff = head.base_t_eff;
            c.max_round = head.max_round;
            c.written_round = head.max_round;
            c.bound = head.next_own;
            c.noop_from = head.noop_from;
            c.max_accepted = head.max_accepted;
            c.max_seen = head.max_seen;
            c.born = head.born;
            // ends with the highest id. a range without an end goes one above it
            let ends = (0..=NodeId::MAX).zip(head.revoked_to);
            c.revoked_to = ends.filter(|(_, end)| *end > 0).collect();
            reserved = head.reserved;
        }
        // and where the table begins: with all that the group holds
        let mut cut = (c.base, c.base_t_eff, 0);
        // of the highest slot. a crash between the removal of two segments leaves names without their votes
        // too, but only below a base that a later segment can have
        let mut lost: Option<BadVote> = None;
        // the last record with a table
        let mut tabled = None;
        for (record, rec) in records.into_iter().enumerate() {
            if let WalRecord::Promise {
                ballot,
                owner,
                from,
                ..
            }
            | WalRecord::Accept {
                ballot,
                owner,
                from,
                ..
            } = &rec
                && ballot.round == 0
                && ballot.node != *owner
            {
                return Err(BadLog::Vote(BadVote {
                    record,
                    slot: *from,
                    ballot: *ballot,
                    named: false,
                }));
            }
            if matches!(rec, WalRecord::Joined { .. }) {
                c.last_joined = Some(rec.clone());
            }
            match rec {
                WalRecord::Promise {
                    ballot,
                    owner,
                    from,
                    to,
                } => c.apply_promise(ballot, owner, from, to),
                WalRecord::Accept {
                    ballot,
                    owner,
                    from,
                    to,
                    values,
                } => {
                    if ballot == Ballot::implicit(me) {
                        for (s, v) in &values {
                            if *v != Value::Noop {
                                own.insert(*s, v.clone());
                            }
                            c.bound = c.bound.max(s + 1);
                            c.noop_from = c.noop_from.max(s + 1);
                        }
                    }
                    c.apply_accept(ballot, owner, from, to, &values);
                }
                WalRecord::Decided { values } => {
                    for (s, v) in values {
                        if c.decided.get(&s).is_some_and(|old| old != &v) {
                            return Err(BadLog::Recovery {
                                record,
                                why: "WAL changes a decided slot",
                            });
                        }
                        c.slots.remove(&s);
                        c.decided.insert(s, v);
                    }
                }
                WalRecord::Noops { owner, from, to } => {
                    for s in c.owner_slots(owner, from, to) {
                        if !c.settled(s) {
                            c.slots.remove(&s);
                            c.decided.insert(s, Value::Noop);
                        }
                    }
                }
                WalRecord::NextOwnSlot(s) => c.bound = c.bound.max(s),
                WalRecord::Joined { fence, round } => c.join(fence, round),
                WalRecord::Born => c.born = true,
                WalRecord::Recovery(recovery) => {
                    // a later base can explain missing slots and named votes in this prefix.
                    // derive the table here, and let the ordinary walk judge the complete log.
                    let mut newest = c.table.newest().config.clone();
                    let from = newest.start;
                    for (&slot, value) in c.decided.range(from..) {
                        if let Value::Config(change) = value
                            && let Ok(state) = newest.change(slot, change)
                        {
                            c.table.push(state.clone());
                            newest = state;
                            tabled = Some(record);
                        }
                    }
                    let next = c
                        .decided
                        .last_key_value()
                        .map_or(checkpoint_cursor, |(&slot, _)| {
                            checkpoint_cursor.max(slot.saturating_add(1))
                        })
                        .max(cut.0);
                    if next > recovery.next {
                        return Err(BadLog::Recovery {
                            record,
                            why: "recovery below a known decision",
                        });
                    }
                    let birth = recovery
                        .birth(c.cfg.lineage, me, c.cfg.uid, recovery.next, &newest)
                        .map_err(|why| BadLog::Recovery { record, why })?;
                    c.cfg.lineage = Some(birth.lineage(&c.cfg.cluster));
                    c.cfg.recovery_next = Some(recovery.next);
                    c.restore_birth([PeerRecord::Birth(birth)]);
                    c.born = true;
                }
                WalRecord::Reserved(s) => reserved = reserved.max(s),
                WalRecord::Named { slot, ballot, own } => {
                    let held = c.slots.get(&slot).is_some_and(|state| {
                        if own {
                            // the bit is the accept with the ballot of the owner (apply_accept)
                            ballot == Ballot::implicit(c.owner(slot))
                                && state.votes & c.table.at(slot).bit(me) != 0
                        } else {
                            state.accepted.as_ref().is_some_and(|(b, _)| *b == ballot)
                        }
                    });
                    if !held && lost.as_ref().is_none_or(|l| l.slot < slot) {
                        lost = Some(BadVote {
                            record,
                            slot,
                            ballot,
                            named: true,
                        });
                    }
                }
                WalRecord::Base {
                    base,
                    t_eff,
                    config,
                } => {
                    let mut from = config.as_ref().map_or(base, |config| config.at);
                    // every range after it is expanded with this table. it cuts no state
                    if let Some(config) = config.filter(|_| from == base) {
                        if c.takes_base(&config).is_err() {
                            return Err(BadLog::Table {
                                record: Some(record),
                                epoch: config.newest().epoch,
                                cursor: config.at,
                            });
                        }
                        c.table.install(&config);
                        tabled = Some(record);
                        from = cut.2;
                    }
                    // it never decreases
                    if base > cut.0 {
                        cut = (base, t_eff, from);
                    }
                }
                // the ranges after it are written by the map of this state. a checkpoint can hold it already
                WalRecord::Epoch(state) if c.table.states.iter().any(|s| s.config == state) => {}
                WalRecord::Epoch(state) => {
                    let last = &c.table.newest().config;
                    if last.epoch.checked_add(1) != Some(state.epoch) || last.start >= state.start {
                        return Err(BadLog::Order {
                            record,
                            epoch: (state.epoch, state.start),
                            after: (last.epoch, last.start),
                        });
                    }
                    c.table.push(state);
                    tabled = Some(record);
                }
                // the owner of the log refuses it before (WalRecord::unsupported)
                WalRecord::NoopRun { .. } => {
                    panic!("no rule for {rec:?}")
                }
            }
        }
        // what the records say about a slot below the last base is over
        c.cut(cut.0, cut.1, cut.2);
        // before an own slot without its vote could pass for a skipped one
        if let Some(lost) = lost
            && lost.slot >= c.base
        {
            return Err(BadLog::Vote(lost));
        }
        // the cursor judges each change at or above the base again, and has to find the same states
        c.table.judged = c.table.judged_below(c.base);
        for i in 0..c.table.judged {
            c.derive(i);
        }
        // r5: delivery restarts from the base
        c.cursor = c.base;
        // a crash can come between the table of an install and the join that rests on it
        c.join_by_promotion();
        c.set_peers();
        c.view = c.peers.keys().copied().collect();
        if c.table.newest().config != c.cfg.first_state() {
            // the owner of the links knows the first table only
            c.config_changed();
        }
        c.walk();
        // own slots from the join fence and the base below the bound that we did not propose were
        // skipped. every proposal was made below the window of its time, and the sync of its accept
        // covers what moved the cursor until then (r13), so none lies above this one
        // the cursor and with it the window move as the slots are filled. a running node claims from its
        // last proposal on, so what is left out below that one here stays open
        if let Some(f) = c.fence {
            c.skipped_to = f.max(c.base);
            while c.skipped_to < c.bound.min(c.window_end()) {
                let to = c.bound.min(c.window_end());
                for s in c.owner_slots(me, c.skipped_to, to) {
                    if !own.contains_key(&s) && !c.settled(s) {
                        c.slots.remove(&s);
                        c.decided.insert(s, Value::Noop);
                    }
                }
                c.skipped_to = to;
                c.walk();
            }
        }
        // the record of a state stands behind the decisions that its change rests on
        if let Some(state) = c.table.states.get(c.table.judged) {
            return Err(BadLog::Table {
                record: tabled,
                epoch: state.config.epoch,
                cursor: c.cursor,
            });
        }
        if let Some(boundary) = c.cfg.recovery_next
            && c.cursor < boundary
        {
            return Err(BadLog::Table {
                record: tabled,
                epoch: c.table.newest().config.epoch,
                cursor: c.cursor,
            });
        }
        // an own slot decided as an entry without an accept record here (an early Propose of an
        // earlier life, settled at a higher ballot) bounds the skip claims like a proposal
        c.noop_from = c.noop_from.max(c.after_own_entries());
        // before the uncertain slots are known, so that they never begin below the base
        c.own_from_base();
        c.written_noop_from = c.noop_from;
        c.written_round = c.max_round;
        c.claimed = c.bound;
        c.announced = c.bound;
        // an early Propose may have used own slots from the recorded frontier up to the
        // reservation; a later record would have made its accept durable (the wal is a prefix)
        if c.fence.is_some() && c.own_at_or_after(me, c.bound) < reserved {
            c.uncertain = Some((c.bound, reserved));
            c.bound = reserved;
        }
        c.reserved = reserved;
        c.reserve_drained = reserved;
        c.reserve_durable = reserved;
        // a7: entries of a previous incarnation are never re-proposed; an undecided own slot is
        // still retransmitted with the same value so that it gets decided
        for (s, e) in own {
            if !c.settled(s) && s < c.end {
                let p = Pending {
                    value: e,
                    skip_from: s,
                    sent_at: 0,
                    live: false,
                    arrival: 0,
                    nacked: false,
                    began: 0,
                    ring: c.table.at(s).config.ring,
                };
                c.pending.insert(s, p);
            }
        }
        // a learned-only bound from a head no longer counts below the final base.
        c.max_seen = c
            .max_seen
            .filter(|&slot| slot >= c.base)
            .max(c.max_accepted)
            .max(c.fence.and_then(|f| f.checked_sub(1)));
        if let Some((&s, _)) = c.decided.iter().rfind(|(_, v)| **v != Value::Noop) {
            c.max_seen = c.max_seen.max(Some(s));
        }
        let accepted = c
            .slots
            .iter()
            .filter_map(|(s, st)| Some((s, &st.accepted.as_ref()?.1)));
        let held = c.decided.iter().chain(accepted);
        let held = held.filter(|(_, v)| matches!(v, Value::Config(_)));
        c.configs = held.map(|(s, _)| *s).collect();
        // 6.6: the removal that this node ordered can still come, so its admission stays closed
        let open = c.pending.iter().map(|(s, p)| (*s, &p.value));
        let decided = c.decided.range(c.cursor..).map(|(s, v)| (*s, v));
        let own = open.chain(decided).filter(|(s, _)| c.owner(*s) == me);
        let mut own = own.filter(|_| c.end == Slot::MAX);
        c.leaving = own.find_map(|(s, v)| match v {
            Value::Config(change) if change.op == (Op::Remove { id: me }) => Some(Leave {
                change: change.clone(),
                asker: None,
                slot: Some(s),
            }),
            _ => None,
        });
        if let Some(leave) = &c.leaving {
            c.last_leave = Some(leave.change.id);
            c.out.push(Output::Leaving);
        }
        // the log holds no claim for it yet, so it comes after all that rests on the claim, and after the
        // uncertain slots: with this bound none of them would be seen
        c.seal();
        // a crash can come between the delivery of a promotion and the record of the loss
        c.judge_links();
        Ok(c)
    }

    pub fn propose(&mut self, now_ms: u64, entry: Entry) {
        self.enter(now_ms);
        let full = || self.log_full().map(RejectReason::LogFull);
        match self.refusal(now_ms).or_else(full) {
            Some(reason) => self.out.push(Output::ProposeRejected {
                id: entry.id,
                reason,
            }),
            None => self.wait_for_slot(Value::Entry(entry.into())),
        }
        self.finish();
    }

    /// submit a control item through the same owner and revocation paths as a command
    pub fn propose_control(&mut self, now_ms: u64, kind: u16, body: bytes::Bytes) {
        self.enter(now_ms);
        if self.refusal(now_ms).is_none() {
            self.wait_for_slot(Value::Control { kind, body });
        }
        self.finish();
    }

    /// why this node takes over no value now
    fn refusal(&self, now_ms: u64) -> Option<RejectReason> {
        if self.removed() {
            Some(RejectReason::Removed)
        } else if self.arbiter() {
            // a value that waited here would never get a slot, and would make each owner skip its window
            Some(RejectReason::Arbiter)
        } else if self.silent() {
            Some(RejectReason::Joining)
        } else if self.leaving.is_some() || !self.has_quorum(now_ms) {
            // r7 fencing
            Some(RejectReason::Fenced)
        } else if self.uncertain.is_some() {
            Some(RejectReason::Settling)
        } else {
            None
        }
    }

    /// orders a change of the configuration, like an entry but once only. the
    /// removal of a data voter that this node hears goes to it as `Msg::Leave`, and it answers with
    /// `Msg::LeaveRefused` or orders its removal itself. a change that got through ends with
    /// `Output::ConfigDecided`, unless its proposer stops or the peers refuse it while the change has a slot
    /// (`on_removed`). the leave of this node itself can end with `Output::LeaveEnded` alone, when the
    /// lease is lost before the change has a slot
    pub fn propose_config(
        &mut self,
        now_ms: u64,
        change: ConfigChange,
    ) -> Result<(), ConfigRefusal> {
        self.enter(now_ms);
        let result = self.order_change(change);
        self.finish();
        result
    }

    fn order_change(&mut self, change: ConfigChange) -> Result<(), ConfigRefusal> {
        let target = match change.op {
            Op::Remove { id } => Some(id),
            Op::Promote { .. } | Op::Add { .. } | Op::SetAddr { .. } => None,
        };
        let leaves = target == Some(self.cfg.me);
        // the leave has refusals of its own. a node that settles its slots can leave: the change waits for the end
        // of that
        if leaves {
            self.may_leave(&change).map_err(ConfigRefusal::Leave)?;
        } else if let Some(reason) = self.refusal(self.now) {
            return Err(ConfigRefusal::Rejected(reason));
        }
        self.judge_order(&change)?;
        if leaves {
            return self.leave(None, change).map_err(ConfigRefusal::Leave);
        }
        // what it said on its last link too: when in doubt it is asked, because it can have entries that
        // only it knows
        let active = |id: &NodeId| {
            self.table.newest().config.role(*id) == Role::Member
                && self.view.contains(id)
                && self.peers[id].word.is_some_and(|(_, w)| w.votes())
        };
        match target.filter(active) {
            Some(id) => {
                let (id, expects, to) = (change.id, change.expects, id);
                self.send(to, Msg::Leave { id, expects });
            }
            None => self.wait_for_slot(Value::Config(change)),
        }
        Ok(())
    }

    /// what only the view of the origin can tell. a change that has no effect passes: the
    /// verdict at its delivery says why. a second arbiter does not
    fn judge_order(&self, change: &ConfigChange) -> Result<(), ConfigRefusal> {
        let newest = &self.table.newest().config;
        let promoted = match change.op {
            Op::Promote { id, uid } => {
                self.may_promote(id, uid)?;
                Some(id)
            }
            _ => None,
        };
        let arbiter = |m: &config::Member| m.kind == Kind::Arbiter;
        let second = matches!(
            change.op,
            Op::Add {
                kind: Kind::Arbiter,
                ..
            }
        ) && newest.members.iter().any(arbiter);
        let next = match newest.change(self.cursor.max(newest.start), change) {
            Ok(next) if next.ring == next.epoch => next,
            Err(Void::Invalid) if promoted.is_some() || second => {
                return Err(ConfigRefusal::Limit);
            }
            _ => return Ok(()),
        };
        // by the own table: a removal names no new voter
        let reports = self.reports();
        if let Op::Remove { id: target } = change.op
            && let Some(by) = remove_refused(newest, target, &reports)
        {
            return Err(ConfigRefusal::HeardBy { target, by });
        }
        let word = |id: NodeId| {
            if id == self.cfg.me {
                let own = self.standing();
                return own.votes().then_some(own.cursor);
            }
            if !self.view.contains(&id) {
                return self.reach_of_unheard(id, &reports);
            }
            let cursor = self.present_word(id).filter(Standing::votes)?.cursor;
            // r14: without the newest ring it cannot vote on the change
            let knows = self.peers[&id].epoch >= newest.ring;
            let op = &change.op;
            let votes_at_the_head =
                knows && alive_behind_base(op, &next, id, Some(cursor), self.base, &reports);
            Some(if votes_at_the_head {
                self.cursor
            } else {
                cursor
            })
        };
        // an arbiter that never delivers the change has no vote in the ring after it
        let word = |id| {
            let gets_there =
                |at: &Slot| next.role(id) != Role::Arbiter || self.log_goes_on(id, *at);
            word(id).filter(gets_there)
        };
        alive_after(&next, promoted, self.cursor, word).map_err(ConfigRefusal::NoMajority)
    }

    /// the learner is here, it is the one that the change names, and it has applied nearly all. an arbiter applies
    /// nothing, so its log counts, and some log here has to go on from its cursor: until a jump it would not get
    /// to its own promotion, and a jump can wait for the word of a dead master as long as nobody removes that one.
    /// and no master may need a slot that the log of the arbiter begins above
    fn may_promote(&self, id: NodeId, uid: u64) -> Result<(), ConfigRefusal> {
        let role = self.table.newest().config.role(id);
        if !matches!(role, Role::Learner | Role::ArbiterLearner) {
            return Err(ConfigRefusal::NotLearner);
        }
        let progress = self.progress(id).filter(|_| self.view.contains(&id));
        // 0 is the uid of a build that has none
        let Some(progress) = progress.filter(|p| p.uid == uid && uid != 0) else {
            return Err(ConfigRefusal::NotConnected);
        };
        let has = match role {
            Role::ArbiterLearner => progress.cursor,
            _ => progress.applied.map_or(0, |s| s + 1),
        };
        let behind = self.cursor.saturating_sub(has);
        let no_log = role == Role::ArbiterLearner && !self.log_goes_on(id, has);
        if no_log || behind >= self.table.newest().config.promote_lag() {
            return Err(ConfigRefusal::Behind(behind));
        }
        let kind = match role {
            Role::ArbiterLearner => Kind::Arbiter,
            _ => Kind::Data,
        };
        if let Some(dead) = self.dead_master(kind) {
            return Err(ConfigRefusal::DeadMaster(dead));
        }
        // by the own table: the wal of the learner is that of its link, as checked above
        promote_allowed(&self.rings_at_cursor(), id, kind, &self.reports())
            .map_err(ConfigRefusal::Promote)
    }

    /// whether an arbiter with this cursor gets to the slots here by some log. without one it needs a jump, and that can
    /// wait for ever for the word of a lost master
    fn log_goes_on(&self, arbiter: NodeId, at: Slot) -> bool {
        let others = self.view.iter();
        let others = others.filter(|p| ![arbiter, self.cfg.me].contains(p));
        // before its first heartbeat nobody knows what the log of a peer holds
        let mut said = others.map(|p| &self.peers[p]).filter(|p| p.heartbeat_seen);
        // a log that ends below the base here leaves a gap, whatever it begins with
        self.base <= at || said.any(|p| p.base <= at && p.cursor >= self.base)
    }

    fn may_leave(&self, change: &ConfigChange) -> Result<(), LeaveRefusal> {
        if self.leaving.is_some() {
            return Err(LeaveRefusal::Leaving);
        }
        if self.pending_start().is_some() {
            return Err(LeaveRefusal::Pending);
        }
        if self.table.newest().config.epoch > change.expects {
            return Err(LeaveRefusal::Superseded);
        }
        // a member without slots orders nothing itself, and no entry waits for it
        if self.silent() || self.role() != Role::Member {
            return Err(LeaveRefusal::NotJoined);
        }
        if !self.has_quorum(self.now) {
            return Err(LeaveRefusal::NoQuorum);
        }
        Ok(())
    }

    /// 6.6: begins the removal of this node by itself. its admission is closed from here on, and the change
    /// is proposed once nothing else of this node is open (`order_leave`)
    fn leave(&mut self, asker: Option<NodeId>, change: ConfigChange) -> Result<(), LeaveRefusal> {
        self.may_leave(&change)?;
        self.last_leave = Some(change.id);
        self.leaving = Some(Leave {
            change,
            asker,
            slot: None,
        });
        self.out.push(Output::Leaving);
        Ok(())
    }

    /// 6.6: the removal gets its slot when every other value of this node has a decided one, so it strands
    /// none. a leave that lost its quorum before that ends
    fn order_leave(&mut self) {
        let Some(leave) = self.leaving.as_ref().filter(|l| l.slot.is_none()) else {
            return;
        };
        let change = leave.change.clone();
        if !self.has_quorum(self.now) {
            self.waiting
                .retain(|_, v| !matches!(v, Value::Config(c) if c.id == change.id));
            self.end_leave(Some(LeaveRefusal::NoQuorum));
        } else if self.pending.is_empty() && self.waiting.is_empty() && self.uncertain.is_none() {
            self.wait_for_slot(Value::Config(change));
        }
    }

    /// the leave ends without a change, and the admission opens again. every node says by itself that a
    /// change is void, so the origin is told of another end only
    fn end_leave(&mut self, reason: Option<LeaveRefusal>) {
        let Some(leave) = self.leaving.take() else {
            return;
        };
        self.out.push(Output::LeaveEnded);
        if let (Some(to), Some(reason)) = (leave.asker, reason)
            && self.peers.contains_key(&to)
        {
            let id = leave.change.id;
            self.send(to, Msg::LeaveRefused { id, reason });
        }
    }

    /// this node was removed in another way than by its leave, so that one gets no slot any more. the
    /// admission stays closed
    fn drop_leave(&mut self) {
        let Some(leave) = self.leaving.take().filter(|leave| leave.slot.is_none()) else {
            return;
        };
        let id = leave.change.id;
        self.waiting
            .retain(|_, v| !matches!(v, Value::Config(c) if c.id == id));
        match leave.asker.filter(|to| self.peers.contains_key(to)) {
            Some(to) => {
                let reason = LeaveRefusal::Superseded;
                self.send(to, Msg::LeaveRefused { id, reason });
            }
            None => self.never_placed(id),
        }
    }

    fn never_placed(&mut self, id: ChangeId) {
        self.out.push(Output::ConfigDecided {
            id,
            slot: Slot::MAX,
            verdict: Err(Void::Removed),
        });
    }

    /// this node is no member of the newest state that it knows of
    fn removed(&self) -> bool {
        self.end < Slot::MAX || self.refused
    }

    /// the peers refuse this node because they know its removal and close its ring (6.6). it never learns the
    /// outcome of an own proposal that is still open, and what waits for a slot is rejected
    pub fn on_removed(&mut self, now_ms: u64) {
        self.enter(now_ms);
        self.refused = true;
        self.drop_leave();
        self.finish();
    }

    pub fn on_message(&mut self, now_ms: u64, from: NodeId, msg: Msg) {
        self.on_message_at(now_ms, now_ms, from, msg);
    }

    /// r6, r7: a message that came to this node at `came_ms` and waited for this call. its sender was heard
    /// then, and not now
    pub fn on_message_at(&mut self, now_ms: u64, came_ms: u64, from: NodeId, msg: Msg) {
        if self.link(from).deaf || self.peers.get(&from).is_some_and(|p| p.other_table) {
            return;
        }
        self.came = came_ms.min(now_ms);
        // the goodbye is no sign of life, or it would bring back for a moment a peer that is out of the view
        if msg == Msg::Leaving {
            self.deafen(from, true);
        } else {
            self.heard(from, self.came);
        }
        self.enter(now_ms);
        let known = from != self.cfg.me && self.peers.contains_key(&from);
        if !known || self.stopped().is_some() {
            return;
        }
        // a12: what goes over a link between two histories
        let birth = matches!(
            msg,
            Msg::Heartbeat(_)
                | Msg::Join { .. }
                | Msg::JoinAck { .. }
                | Msg::BaseReq
                | Msg::Leaving
        );
        if self.has_table() {
            if birth || self.linked(from) {
                self.handle(from, msg);
            }
        } else {
            match msg {
                Msg::Base(base) => self.on_base(from, *base),
                Msg::Leaving => self.on_leaving(from),
                // it comes from a node that has a table. here only one word of it counts, for `gives_way`
                Msg::Heartbeat(beat) => {
                    let link = self.links.get_mut(&from);
                    if let Some(life) = link.and_then(|link| link.life.as_mut()) {
                        life.joined |= beat.joined;
                    }
                    let peer = self.peers.get_mut(&from).expect("a guest");
                    peer.heartbeat_seen = true;
                    peer.have = beat.have;
                }
                _ => {}
            }
        }
        self.finish();
    }

    /// r6: a message of the peer came at `came_ms`, also one that still waits to be handled. it keeps its
    /// sender in the view; the lease takes what a heartbeat says, so it waits for `on_message_at`. nothing of
    /// a peer with another table counts, so its link can still bring something until it is closed
    pub fn heard(&mut self, peer: NodeId, came_ms: u64) {
        if let Some(link) = self.links.get_mut(&peer) {
            if link.deaf {
                return;
            }
            link.left = false;
        }
        if let Some(peer) = self.peers.get_mut(&peer).filter(|p| !p.other_table) {
            peer.last_heard = peer.last_heard.max(Some(came_ms));
        }
    }

    pub fn tick(&mut self, now_ms: u64) {
        self.tick_with_join(now_ms, true);
    }

    /// `may_join` false: the server stops, so this node writes no birth list and asks for no answer
    pub fn tick_with_join(&mut self, now_ms: u64, may_join: bool) {
        self.enter(now_ms);
        self.first_start(may_join);
        if self.stopped().is_some() {
            return;
        }
        if self.now >= self.next_hb {
            self.next_hb = self.now.saturating_add(self.cfg.heartbeat_ms);
            self.heartbeat_round();
        }
        self.finish();
    }

    pub fn on_local_applied(&mut self, upto: Slot) {
        if self.applied.is_some_and(|a| a >= upto) {
            return;
        }
        self.applied = Some(upto);
        // a6: gossiped promptly, once per drain
        self.applied_dirty = true;
    }

    /// a3: the bytes that wait in the queue of the link to this peer, zero without a link. the owner of the
    /// links says it before each tick and after it sent what the core gave out. in between the core adds what
    /// it gives out itself, so no call goes beyond the limits
    pub fn set_queued(&mut self, peer: NodeId, bytes: usize) {
        if let Some(peer) = self.peers.get_mut(&peer) {
            peer.queued = bytes;
        }
    }

    /// a3: the link to peer was (re)established; a heartbeat, then the outstanding state: votes, proposals
    pub fn on_link_up(&mut self, now_ms: u64, peer: NodeId) {
        self.link_up(now_ms, peer, None);
    }

    fn link_up(&mut self, now_ms: u64, peer: NodeId, life: Option<Life>) {
        self.enter(now_ms);
        if peer == self.cfg.me {
            return;
        }
        let link = LinkState {
            left: self.link(peer).left,
            life,
            since: self.now,
            ..LinkState::default()
        };
        self.links.insert(peer, link);
        // the link before it can have ended without a word, and the other end may be a new incarnation
        self.end_link(peer);
        if !self.admit(peer, self.now) {
            return;
        }
        let other = self.peers.get_mut(&peer).expect("admitted");
        if other.other_table {
            return;
        }
        other.durable = 0;
        if let Some(life) = life {
            other.is_of(life.uid);
        }
        other.says = life.map(|life| (life.joined, life.born));
        if !self.has_table() {
            return;
        }
        // its waits belong to the old link
        for r in self.revocations.values_mut() {
            r.times = 0;
        }
        let me = self.cfg.me;
        // the lease of the peer rests on the heartbeat, and the votes close its slots. the proposals follow
        // as far as there is room: a link that gets more than it holds closes, and what waits in it is lost,
        // the heartbeat too. with all of them at once that would go on for ever
        let mut msgs = vec![self.heartbeat()];
        let skip = self.claim();
        for (s, st) in &self.slots {
            if let Some((b, _)) = &st.accepted
                && b.round == 0
                && b.node != me
            {
                msgs.push(Msg::Accepted {
                    slot: *s,
                    ballot: *b,
                    skip,
                });
            }
        }
        for (&s, p) in &self.pending {
            let bit = self.table.at(s).bit(peer);
            if self.slots.get(&s).is_some_and(|st| st.votes & bit != 0) {
                // it may have missed the vote of the owner
                msgs.push(owner_vote(me, s, p.skip_from));
            }
        }
        // the claims can deliver the removal of this peer
        if self.peers.contains_key(&peer) {
            for m in msgs {
                self.send(peer, m);
            }
            self.fill_owed(peer, true);
            self.send_owed(peer);
        }
        self.finish();
    }

    pub fn drain(&mut self) -> Vec<Output> {
        if self.applied_dirty {
            self.broadcast_heartbeat();
        }
        self.drained = self.cursor;
        self.reserve_drained = self.reserved;
        self.records_drained();
        self.drained_votes.append(&mut self.fresh_votes);
        self.held_drained |= std::mem::take(&mut self.held_fresh);
        std::mem::take(&mut self.out)
    }

    /// every non-learned record drained so far is durable (the server calls this after each
    /// synced batch): own slots below the drained reservation may now be proposed early. true: the next
    /// drain has the answer to a join, which waited for that
    pub fn synced(&mut self) -> bool {
        self.reserve_durable = self.reserve_drained;
        self.drained_votes.clear();
        self.held_drained = false;
        self.records_synced()
    }

    /// every record drained so far is durable, the learned ones too: a sync, or a write without `fsync`,
    /// that came after all of them. the peers hear how far (6.8), and a removed voter waits for it
    pub fn wal_durable(&mut self) {
        self.durable = self.drained;
    }

    /// every slot below it is decided in the log here, as `wal_durable` said last
    pub fn durable(&self) -> Slot {
        self.durable
    }

    /// the configuration at the cursor, and a ring change that is decided and starts above it
    pub fn table(&self) -> (&ConfigState, Option<&ConfigState>) {
        let pending = self.pending_start().map(|_| &self.table.newest().config);
        (&self.table.at(self.cursor).config, pending)
    }

    /// what the newest state says about this node
    pub fn role(&self) -> Role {
        if self.refused {
            return Role::Removed;
        }
        self.table.newest().config.role(self.cfg.me)
    }

    /// the removed voters of the retained states, by id. true: each voter that is left holds every slot of
    /// the old ring, so the removed one may stop (6.6)
    pub fn retiring(&self) -> Vec<(NodeId, bool)> {
        self.retiring
            .iter()
            .map(|(id, r)| (*id, r.closed))
            .collect()
    }

    /// the first slot whose value this node holds; every slot below it is decided for ever
    pub fn base(&self) -> Slot {
        self.base
    }

    /// the t_eff of slot base - 1: 0 for base 0, none above it on a node without a store
    pub fn base_t_eff(&self) -> Option<u64> {
        self.base_t_eff
    }

    /// the t_eff of a slot from the base to below the cursor, and none for another one. none without
    /// base_t_eff too: then nothing proves it
    pub fn t_eff_at(&self, slot: Slot) -> Option<u64> {
        let (_, latest) = self.stamp_at(slot)?;
        Some(self.base_t_eff?.max(latest))
    }

    /// of a slot from the base to below the cursor: whether it is an entry, and the highest ts_ms of the entries
    /// from the base through it, 0 without one. entries below the base can count too, so without `base_t_eff`
    /// it is no t_eff
    pub fn stamp_at(&self, slot: Slot) -> Option<(bool, u64)> {
        if slot < self.base || slot >= self.cursor {
            return None;
        }
        let stamp = self.stamps.range(..=slot).next_back();
        let (from, latest) = stamp.map_or((self.base, 0), |(from, latest)| (*from, *latest));
        let entries = self.decided.range(from..=slot);
        let stamps = entries.filter_map(|(_, v)| match v {
            Value::Entry(e) => Some(e.ts_ms),
            _ => None,
        });
        let entry = matches!(self.decided.get(&slot), Some(Value::Entry(_)));
        Some((entry, stamps.fold(latest, u64::max)))
    }

    /// the decided slots from `from` (at or above the base) to below the cursor, in order
    pub fn decided(&self, from: Slot) -> impl Iterator<Item = (Slot, &Value)> {
        assert!(
            from >= self.base,
            "slot {from} is below the base {}",
            self.base
        );
        let slots = from..self.cursor.max(from);
        self.decided.range(slots).map(|(s, v)| (*s, v))
    }

    /// the forced prefix of an offline recovery plan, including decisions beyond the first gap.
    pub fn recovery_slots(&self) -> impl Iterator<Item = (Slot, &Value)> {
        self.recovery_inputs()
            .map(|(slot, value)| (slot, value.unwrap_or(&Value::Noop)))
    }

    /// a gap is distinct from an accepted or decided noop in the loss report.
    pub fn recovery_inputs(&self) -> impl Iterator<Item = (Slot, Option<&Value>)> {
        let accepted = self
            .slots
            .iter()
            .rfind(|(_, state)| state.accepted.is_some());
        let last = accepted
            .map(|(&slot, _)| slot)
            .max(self.decided.last_key_value().map(|(&slot, _)| slot));
        last.into_iter().flat_map(move |last| {
            (self.cursor..=last).map(|slot| {
                let held = self
                    .slots
                    .get(&slot)
                    .and_then(|state| state.accepted.as_ref());
                let value = self
                    .decided
                    .get(&slot)
                    .or_else(|| held.map(|(_, value)| value));
                (slot, value)
            })
        })
    }

    /// the `next` of the newest base file that this node can serve, for its heartbeats
    pub fn set_have(&mut self, have: Option<Slot>) {
        self.have = have;
    }

    /// moves the base up to a slot at or below the cursor and drops the values below it. t_eff is that
    /// of slot base - 1, from the base file whose `next` is the base, and none on an arbiter. nothing happens at or
    /// below the present base. returns the values: a million of them takes most of a second to drop, which is no
    /// work for whoever drives this core.
    ///
    /// not for an arbiter: `trim_arbiter` finds the slot itself
    pub fn trim(&mut self, base: Slot, t_eff: Option<u64>) -> BTreeMap<Slot, Value> {
        assert!(!self.arbiter(), "an arbiter cuts its log by its own rule");
        self.trim_to(base, t_eff)
    }

    fn trim_to(&mut self, base: Slot, t_eff: Option<u64>) -> BTreeMap<Slot, Value> {
        assert!(
            base <= self.cursor,
            "trim to {base} above the cursor {}",
            self.cursor
        );
        if base <= self.base {
            return BTreeMap::new();
        }
        if let (Some(ours), Some(theirs)) = (self.t_eff_at(base - 1), t_eff) {
            assert!(
                ours == theirs,
                "the t_eff below {base} is {ours}, and {theirs} in the base file"
            );
        }
        // the removed voters that some peer still needs. only the state before the removal names their wals
        let open = self.retiring.values().filter(|r| !r.closed);
        let ends = open.map(|r| r.end).filter(|end| *end <= base);
        let from = ends.min().map(|end| end - 1);
        self.persist(WalRecord::Base {
            base,
            t_eff,
            config: from.map(|from| self.table.base_at(from)),
        });
        let below = self.cut(base, t_eff, from.unwrap_or(base));
        self.stop_revocations_below(base);
        below
    }

    /// moves the base and the cursor to `base.at`, above the cursor. on a node with a store a base
    /// file of that slot is durable, and t_eff is its. the slots that this passes are not delivered,
    /// and an own proposal among them gets no output: its outcome stays unknown here.
    ///
    /// `base` is the table from its slot on, because the slots that this passes can hold changes. what stays open
    /// at or above `base.at` stays right: a vote rests on a ring that was known here, and an own slot lies
    /// below the window, where no change that was missed starts a ring. a node that was added has its history
    /// before (`Msg::Base`). returns the values below the new base, as `trim` does
    pub fn install(
        &mut self,
        now_ms: u64,
        base: ConfigBase,
        t_eff: Option<u64>,
    ) -> BTreeMap<Slot, Value> {
        self.enter(now_ms);
        self.takes_base(&base).unwrap_or_else(|why| panic!("{why}"));
        assert!(
            self.has_table() || self.cfg.lineage.is_some() && self.birth().is_some(),
            "an install on a node without a history"
        );
        let next = base.at;
        assert!(
            next > self.cursor,
            "install at {next}, not above the cursor {}",
            self.cursor
        );
        let newest = self.has_table().then(|| self.table.newest().config.epoch);
        self.table.install(&base);
        let states = &self.table.states;
        let new = states.partition_point(|state| Some(state.config.epoch) <= newest);
        self.persist(WalRecord::Base {
            base: next,
            t_eff,
            config: Some(base),
        });
        let below = self.cut(next, t_eff, 0);
        self.cursor = next;
        self.cursor_moved = self.now;
        self.need_base = None;
        self.own_from_base();
        if let Some((lo, hi)) = self.uncertain {
            let left = self.own_at_or_after(self.cfg.me, next) < hi;
            self.uncertain = left.then_some((lo.max(next), hi));
        }
        self.stop_revocations_below(next);
        // a Deliver from here on rests on the Base record, so it waits for its sync
        self.held_fresh = true;
        if new < self.table.states.len() {
            self.take_states(new);
        }
        if self.end < Slot::MAX {
            self.drop_leave();
        } else if self
            .leaving
            .as_ref()
            .is_some_and(|leave| leave.slot.is_some_and(|slot| slot < next))
        {
            self.end_leave(None);
        }
        self.advance_cursor();
        self.finish();
        below
    }

    /// the lowest open slot with a vote or a proposal here, for the simulator
    pub fn lowest_open(&self) -> Option<Slot> {
        self.slots.keys().next().copied()
    }

    /// a3: whether each prepare that waits here is in the window of its peer, for the simulator
    pub fn prepares_in_their_windows(&self) -> bool {
        self.peers.values().all(|p| {
            let window = p.cursor..p.cursor.saturating_add(self.lead());
            p.prepares.keys().all(|place| window.contains(place))
        })
    }

    /// the highest slot with a vote, a proposal or a decision here, and no claim, fence or
    /// reservation, which are bounds. the simulator checks c7 with it: a removed node holds nothing at or
    /// above its end, also right after a recovery
    pub fn highest_held_slot(&self) -> Option<Slot> {
        let slots = [
            self.slots.keys().next_back(),
            self.pending.keys().next_back(),
            self.decided.keys().next_back(),
        ];
        slots.into_iter().flatten().max().copied()
    }

    /// as of the last call that brought a time. a caller that needs more asks `has_quorum` with its own
    pub fn view(&self) -> &BTreeSet<NodeId> {
        &self.view
    }

    pub fn peer_applied(&self, n: NodeId) -> Option<Slot> {
        if n == self.cfg.me {
            self.applied
        } else {
            self.peers.get(&n).and_then(|p| p.applied)
        }
    }

    /// r7: the voters that count for the lease are a majority of the ring at the cursor, and of the one
    /// that is pending. a removed node has no lease, nor has one that is behind a change
    /// which a peer has told of for longer than lease_ms: that can have made a ring in which the majority of
    /// this node is none
    pub fn has_quorum(&self, now_ms: u64) -> bool {
        let late = |since: &u64| now_ms.saturating_sub(*since) > self.cfg.lease_ms;
        !self.removed()
            && self.stopped().is_none()
            && !self.news.range(self.cursor..).any(|(_, since)| late(since))
            && (self.ring_votes(now_ms)).all(|(votes, ring)| votes >= ring.majority)
    }

    /// each open ring with its votes for the lease
    fn ring_votes(&self, now_ms: u64) -> impl Iterator<Item = (usize, &State)> {
        let rings = [Some(self.cursor), self.pending_start()];
        let of = move |c| (self.lease_votes(now_ms, c), self.table.at(c));
        rings.into_iter().flatten().map(of)
    }

    /// how many votes the lease has above a majority, in the open ring that has the fewest, and how many voters
    /// do not count for it, in the one that misses the most. below 0 there is no lease. from 0 on there can be
    /// none for another reason (`has_quorum`)
    pub fn quorum_margin(&self, now_ms: u64) -> (i64, usize) {
        let rings = self.ring_votes(now_ms);
        let counts = rings.map(|(votes, ring)| {
            let margin = votes as i64 - ring.majority as i64;
            (margin, ring.voters.len() - votes)
        });
        counts.fold((i64::MAX, 0), |all, one| {
            (all.0.min(one.0), all.1.max(one.1))
        })
    }

    /// r7: how many voters can accept at the cursor by their last heartbeat, which came within lease_ms, and
    /// this node by the same rule. a new link takes no heartbeat away
    pub fn quorum_votes(&self, now_ms: u64) -> usize {
        self.lease_votes(now_ms, self.cursor)
    }

    /// the same for the newest ring: that of a pending change from its first slot on
    pub fn newest_votes(&self, now_ms: u64) -> usize {
        self.lease_votes(now_ms, self.pending_start().unwrap_or(self.cursor))
    }

    fn lease_votes(&self, now_ms: u64, c: Slot) -> usize {
        let ring = self.table.at(c);
        let delivered = self.delivered_at;
        let promoted = delivered.and_then(|at| self.promoted(now_ms, at));
        let votes = |&&p: &&NodeId| {
            if p == self.cfg.me {
                return self.standing().has_votes(c);
            }
            let uid = promoted.filter(|(new, _)| *new == p).map(|(_, uid)| uid);
            let word = self
                .peers
                .get(&p)
                .and_then(|peer| peer.fresh_word(now_ms, self.cfg.lease_ms));
            word.is_some_and(|(standing, by)| standing.has_votes(c) || uid.is_some() && uid == by)
        };
        ring.voters.iter().filter(votes).count()
    }

    /// r7: the learner that the pending change promotes, and the wal that it names, for lease_ms from `since` on.
    /// it writes its `Joined` record when it delivers the same change, so for that time after the delivery here it
    /// counts in the pending ring without one. else each promotion beside a dead voter would take the lease away
    fn promoted(&self, now_ms: u64, since: u64) -> Option<(NodeId, u64)> {
        self.pending_start()?;
        if now_ms.saturating_sub(since) > self.cfg.lease_ms {
            return None;
        }
        let before = &self.table.states[self.table.judged.checked_sub(2)?];
        let mut voters = self.table.newest().config.voters();
        let new = voters.find(|m| before.voters.binary_search(&m.id).is_err())?;
        Some((new.id, new.uid?))
    }

    /// how many values of this node wait for a slot in the window
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// 6.6: this node leaves, and takes over no value
    pub fn leaving(&self) -> bool {
        self.leaving.is_some()
    }

    /// every slot below the cursor is decided and delivered
    pub fn cursor(&self) -> Slot {
        self.cursor
    }

    /// a12: none while joining; after joining the node votes on an undecided slot only from here on
    pub fn fence(&self) -> Option<Slot> {
        self.fence
    }

    /// the highest slot this node has seen proposed, accepted or decided
    pub fn max_seen(&self) -> Option<Slot> {
        self.max_seen
    }

    /// the highest slot at which this node accepted an entry (a vote or its own proposal); its
    /// accept record precedes every output that reports it, so it is durable once reported (a8)
    pub fn max_accepted(&self) -> Option<Slot> {
        self.max_accepted
    }

    // ---- plumbing ----

    /// c1: the table of an install goes on from the own one. one that says something else of an epoch, or knows
    /// less, is of another log or damaged, and no vote may rest on it. `install` panics on such a one, so the
    /// owner of the core asks first; a recovery judges the record of an install in the same way
    pub fn takes_base(&self, base: &ConfigBase) -> Result<(), String> {
        base.check()?;
        let ConfigBase {
            at,
            current,
            pending,
        } = base;
        let follows = |next: &ConfigState| {
            current.epoch.checked_add(1) == Some(next.epoch)
                && next.start > *at
                && next.decided_at().is_some_and(|c| c < *at)
                && next.lead == current.lead
        };
        if current.start > *at || !pending.iter().all(follows) {
            return Err(format!(
                "no table at slot {at}: epoch {} from slot {}, then {:?}",
                current.epoch,
                current.start,
                pending.as_ref().map(|next| (next.epoch, next.start))
            ));
        }
        if !self.has_table() {
            // after an offline recovery nothing below the first slot of the new history is proof of it
            let first = self.birth().map_or(0, |birth| birth.first.start);
            return match *at < first {
                true => Err(format!(
                    "the install at slot {at} is below slot {first}, where this history begins"
                )),
                false => Ok(()),
            };
        }
        let (own, newest) = (&self.table.newest().config, base.newest());
        let same = |state: &State| {
            let mut theirs = [Some(current), pending.as_ref()].into_iter().flatten();
            theirs.all(|s| s.epoch != state.config.epoch || *s == state.config)
        };
        if own.epoch > newest.epoch
            || own.lead != newest.lead
            || !self.table.states.iter().all(same)
        {
            return Err(format!(
                "the table of the install at slot {at} ends with epoch {}, and is not the one that gave epoch {} here",
                newest.epoch, own.epoch
            ));
        }
        Ok(())
    }

    /// what follows from the states that an install brought, from this place of the table on, as `judge` does it
    /// for one. a voter that is missing in the first of them was removed below its start at the latest, so it
    /// retires from there. nothing was delivered, so no lease comes of it: `delivered_at` is none
    fn take_states(&mut self, new: usize) {
        for i in new..self.table.states.len() {
            self.derive(i);
        }
        self.join_by_promotion();
        // the ids that the new table has passed go first: a refusal among them takes others away
        self.set_peers();
        self.judge_links();
        self.sealed_at = self.now;
        self.delivered_at = None;
        for peer in self.peers.values_mut() {
            peer.other_table = false;
        }
        self.config_changed();
    }

    /// r8: a node starts nothing at or above it: no proposal, no revocation, no reservation. it does not
    /// know the owners there either, so it expands no range of an owner and counts no round-0 vote. every
    /// slot below it is of a ring that it knows, because a change at the cursor starts one no lower
    fn window_end(&self) -> Slot {
        self.cursor.saturating_add(self.lead()).min(self.end)
    }

    fn lead(&self) -> u64 {
        self.table.states[0].config.lead
    }

    /// the first slot of a ring change that is decided and not in effect yet
    fn pending_start(&self) -> Option<Slot> {
        let start = self.table.newest().config.start;
        (start > self.cursor).then_some(start)
    }

    /// where this node itself gives votes
    fn standing(&self) -> Standing {
        Standing {
            joined: !self.joining(),
            born: self.born,
            fence: self.fence,
            cursor: self.cursor,
            base: self.base,
        }
    }

    /// r15: the voters of the view and this node that have votes from c on are a majority. without it a
    /// revocation that starts at c cannot end. what a heartbeat of an old link said does not count
    fn active_majority(&self, c: Slot) -> bool {
        let ring = self.table.at(c);
        let votes = |&&p: &&NodeId| {
            if p == self.cfg.me {
                return self.standing().has_votes(c);
            }
            let present = self.view.contains(&p).then(|| self.present_word(p));
            present.flatten().is_some_and(|w| w.has_votes(c))
        };
        ring.voters.iter().filter(votes).count() >= ring.majority
    }

    /// what the last heartbeat on the present link says
    fn present_word(&self, p: NodeId) -> Option<Standing> {
        let peer = self.peers.get(&p)?;
        peer.word
            .filter(|_| peer.heartbeat_seen)
            .map(|(_, standing)| standing)
    }

    /// the values below base go, and nothing below it is open any more. the states from the one in force at
    /// `from` on stay (c5)
    fn cut(&mut self, base: Slot, t_eff: Option<u64>, from: Slot) -> BTreeMap<Slot, Value> {
        for peer in self.peers.values_mut() {
            peer.scanned = 0..0;
        }
        self.base = base;
        self.base_t_eff = t_eff;
        self.table.cut(from);
        self.last_delivered = self.last_delivered.filter(|s| *s >= base);
        if self.after_own <= base {
            self.after_own = 0;
        }
        let kept = self.decided.split_off(&base);
        self.stamps = self.stamps.split_off(&base);
        self.configs = self.configs.split_off(&base);
        let open = self.slots.split_off(&base);
        let open = std::mem::replace(&mut self.slots, open);
        self.pending = self.pending.split_off(&base);
        self.retiring.retain(|_, r| !r.closed || r.end > base);
        let below = std::mem::replace(&mut self.decided, kept);
        if let Some(retained) = &mut self.retained {
            *retained -= bytes_of(&below, &open);
        }
        below
    }

    /// only decisions above a gap can be missing from the two marks of the walk
    fn checkpoint_tail(
        &self,
        limit: Option<Slot>,
    ) -> impl DoubleEndedIterator<Item = (&Slot, &Value)> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let end = limit.map_or(Unbounded, |s| Excluded(s.max(self.cursor)));
        self.decided.range((Included(self.cursor), end))
    }

    /// above each own slot that is decided as something. every own proposal lies below the window (r13), and
    /// above it the table can name the wrong owner
    fn after_own_entries(&self) -> Slot {
        let mut known = self.checkpoint_tail(Some(self.window_end()));
        let own = known.rfind(|(s, v)| self.owner(**s) == self.cfg.me && **v != Value::Noop);
        own.map_or(self.after_own, |(s, _)| s + 1)
    }

    /// this node does not know what it proposed below its base, so it claims nothing there
    fn own_from_base(&mut self) {
        self.bound = self.bound.max(self.base);
        self.noop_from = self.noop_from.max(self.base);
    }

    /// the highest base among the voters of the view, that of this node included. nobody asks the others for a
    /// promise, so what a learner says keeps no voter from its duty
    fn top_base(&self) -> Slot {
        let voters = self.view.iter().filter(|p| self.is_asked(**p));
        voters
            .map(|p| self.peers[p].base)
            .fold(self.base, Slot::max)
    }

    /// whether a majority can need the promise of this node
    fn is_asked(&self, p: NodeId) -> bool {
        let rings = [self.table.at(self.cursor), self.table.newest()];
        rings.iter().any(|r| r.bit(p) != 0)
    }

    /// r12: counted in the ring of s
    fn revoke_window(&self, s: Slot) -> u64 {
        let window = self.cfg.revoke_window;
        window.unwrap_or(self.table.at(s).period()).max(1)
    }

    /// [from, to) in ranges of a revocation, each in one ring
    fn ranges(&self, from: Slot, to: Slot) -> impl Iterator<Item = (Slot, Slot)> {
        self.table.rings(from, to).flat_map(move |(lo, hi)| {
            let window = self.revoke_window(lo);
            let part = move |lo: Slot| (lo, hi.min(lo.saturating_add(window)));
            (lo..hi).step_by(window as usize).map(part)
        })
    }

    fn joining(&self) -> bool {
        self.fence.is_none()
    }

    fn owner(&self, s: Slot) -> NodeId {
        let ring = self.table.at(s);
        let place = s.saturating_sub(ring.config.ring_start) % ring.period();
        ring.owners[place as usize]
    }

    /// first slot >= s owned by owner; `Slot::MAX`, past every range, for a node that owns none
    fn own_at_or_after(&self, owner: NodeId, s: Slot) -> Slot {
        let slot = self.table.at(s).own_at_or_after(owner, s);
        match self.table.ring_end(s) {
            end if slot < end || end == Slot::MAX => slot,
            end => self.own_at_or_after(owner, end),
        }
    }

    /// the slots of the owner in [from, to), in each ring by its map
    fn owner_slots(
        &self,
        owner: NodeId,
        from: Slot,
        to: Slot,
    ) -> impl Iterator<Item = Slot> + use<> {
        let part = |(from, to): (Slot, Slot)| {
            let ring = self.table.at(from);
            (ring.own_at_or_after(owner, from)..to).step_by(ring.period() as usize)
        };
        let end = self.table.ring_end(from);
        let above: Vec<_> = self.table.rings(end, to).map(part).collect();
        part((from, to.min(end))).chain(above.into_iter().flatten())
    }

    /// who is told about the slots of the ring of s: its members, as far as they are participants
    fn members_at(&self, s: Slot) -> Vec<NodeId> {
        let members = self.table.at(s).members.iter().copied();
        members
            .filter(|p| *p != self.cfg.me && self.peers.contains_key(p))
            .collect()
    }

    /// each call that brings a time starts here. it can start a ballot before the next tick, so the view has
    /// to be the one of this time (r15)
    fn enter(&mut self, now_ms: u64) {
        self.now = self.now.max(now_ms);
        if self.start.is_none() {
            self.start = Some(self.now);
            self.cursor_moved = self.now;
            self.sealed_at = self.now;
        }
        self.update_view();
        self.judge_limit();
    }

    fn finish(&mut self) {
        if std::mem::take(&mut self.say) && self.has_table() {
            self.broadcast_heartbeat();
        }
        // cover outstanding proposals on the slots of an owner that claims nothing as the quorum makes
        // progress.
        if !self.silent() && self.max_seen.is_some_and(|s| s >= self.cursor) {
            self.revoke_unclaimed();
        }
        loop {
            if std::mem::take(&mut self.range_done) {
                self.revoke_below_seal();
            }
            if let Some(msg) = self.loopback.pop_front() {
                self.handle(self.cfg.me, msg);
                continue;
            }
            self.skip_claimed();
            self.order_leave();
            if !self.propose_waiting() {
                break;
            }
        }
        if self.removed() {
            self.reject_waiting();
        }
        // r4: announce a claim of further own slots immediately. the claim can deliver a ring change, whose
        // seal is the next one
        while !self.silent() && self.own_at_or_after(self.cfg.me, self.announced) < self.bound {
            self.broadcast_heartbeat();
        }
        self.pass_on();
        self.note_lag();
        self.close_rings();
    }

    /// 6.6: a removed node has no slot for what waits, so it is in no log
    fn reject_waiting(&mut self) {
        for value in std::mem::take(&mut self.waiting).into_values() {
            match value {
                Value::Entry(entry) => self.out.push(Output::ProposeRejected {
                    id: entry.id,
                    reason: RejectReason::Removed,
                }),
                Value::Config(change) => self.never_placed(change.id),
                Value::Noop | Value::Control { .. } => {}
            }
        }
    }

    /// 5.3: a removed voter has no more to do once each voter of the newest ring holds every slot below its
    /// end on its disk. this node waits until its peers have heard that of itself too, so that the removed
    /// node can find the same, also when this one is no voter of the newest ring
    fn close_rings(&mut self) {
        if self.retiring.values().all(|r| r.closed) {
            return;
        }
        let voters = self.table.newest().voters.iter();
        let others = voters.filter(|p| **p != self.cfg.me);
        let durable = |p| self.peers.get(p).map_or(0, |peer: &Peer| peer.durable);
        let held = others.map(durable).min();
        let mut closed = false;
        for (id, r) in self.retiring.iter_mut().filter(|(_, r)| !r.closed) {
            let told = *id == self.cfg.me || self.told >= r.end;
            r.closed = told && held.is_none_or(|held| held >= r.end);
            closed |= r.closed;
        }
        if closed {
            self.config_changed();
        }
    }

    fn persist(&mut self, rec: WalRecord) {
        match &rec {
            WalRecord::Joined { round, .. } => {
                self.last_joined = Some(rec.clone());
                self.written_round = self.written_round.max(*round);
            }
            WalRecord::Accept { ballot, values, .. } => {
                self.written_round = self.written_round.max(ballot.round);
                if *ballot == Ballot::implicit(self.cfg.me) {
                    for (slot, _) in values {
                        self.written_noop_from = self.written_noop_from.max(slot + 1);
                    }
                }
            }
            WalRecord::Promise { ballot, .. } => {
                self.written_round = self.written_round.max(ballot.round)
            }
            _ => {}
        }
        if let WalRecord::Accept { from, to, .. } = rec {
            self.fresh_votes.push((from, to));
        }
        self.out.push(Output::Persist(rec));
    }

    /// s may be decided on a vote of this node that is not durable yet, or on the word of a peer (b4)
    fn unsynced_vote(&self, s: Slot) -> bool {
        if self.unsynced_word() {
            return true;
        }
        self.fresh_votes
            .iter()
            .chain(&self.drained_votes)
            .any(|&(lo, hi)| lo <= s && s < hi)
    }

    fn send(&mut self, to: NodeId, msg: Msg) {
        if to == self.cfg.me {
            self.loopback.push_back(msg);
        } else {
            self.out.push(Output::Send {
                to,
                msg,
                early: false,
            });
        }
    }

    fn broadcast(&mut self, msg: Msg) {
        self.broadcast_marked(msg, false);
    }

    fn broadcast_marked(&mut self, msg: Msg, early: bool) {
        for to in self.others() {
            self.out.push(Output::Send {
                to,
                msg: msg.clone(),
                early,
            });
        }
    }

    fn broadcast_heartbeat(&mut self) {
        let hb = self.heartbeat();
        self.broadcast(hb);
        self.told = self.durable;
    }

    /// to the ring of the range that starts at lo. our own copy goes first, so that our promise is durable
    /// before a peer sees it
    fn broadcast_prepare(&mut self, owner: NodeId, lo: Slot) {
        let msg = self.revocations[&(owner, lo)].prepare(owner, lo);
        self.handle(self.cfg.me, msg.clone());
        for to in self.members_at(lo) {
            self.send(to, msg.clone());
        }
    }

    fn suspected(&self, p: NodeId) -> bool {
        let peer = &self.peers[&p];
        let since = peer.last_heard.or(self.start).unwrap_or(self.now);
        self.link(p).left || self.now.saturating_sub(since) > self.cfg.suspect_ms
    }

    /// r6: suspicion changes the view
    fn update_view(&mut self) {
        let participants = self.peers.keys().copied();
        let view: BTreeSet<NodeId> = participants
            .filter(|&p| p == self.cfg.me || !self.suspected(p))
            .collect();
        if view != self.view {
            // the others wait for this word before they revoke (r15)
            self.say = true;
            self.view = view.clone();
            self.out.push(Output::ViewChanged { view });
        }
    }

    /// a12: from the fence on this node votes, once it is born
    fn join(&mut self, fence: Slot, round: u32) {
        self.fence = Some(self.fence.map_or(fence, |f| f.max(fence)));
        self.max_round = self.max_round.max(round);
        self.noop_from = self.noop_from.max(fence);
        // each owner takes the fence as a bound from the next heartbeats, so what lies below it is
        // decided at once and not when traffic gets there
        if let Some(last) = fence.checked_sub(1) {
            self.observe(last);
        }
    }

    /// whether this node may vote on owner slots in [from, to), of one ring: never before it is born or as a
    /// member without a vote, and below the fence only where every slot is decided
    fn votes(&self, owner: NodeId, from: Slot, to: Slot) -> bool {
        let ring = self.table.at(from);
        ring.bit(self.cfg.me) != 0
            && !self.silent()
            && self.fence.is_some_and(|f| {
                self.owner_slots(owner, from, to.min(f))
                    .all(|s| self.settled(s))
            })
    }

    /// r4 skip claim of this node; persists the bound before it is announced. without a slot in any ring that it
    /// knows it has nothing to claim: an arbiter, also when no state names it any more
    fn claim(&mut self) -> Skip {
        let owns = |state: &State| state.owners.contains(&self.cfg.me);
        if self.silent() || !self.table.states.iter().rev().any(owns) {
            return Skip::default();
        }
        // c5: never claim the uncertain own slots of a previous life. when the record passes
        // them, those that became entries stand before it in the log, so a later life claims none
        let to = self
            .uncertain
            .map_or(self.bound, |(lo, _)| self.bound.min(lo));
        if to > self.claimed {
            self.persist(WalRecord::NextOwnSlot(to));
            self.claimed = to;
        }
        self.announced = self.announced.max(self.bound);
        self.skip_claimed();
        Skip::new(self.noop_from, to)
    }

    /// the own slots that the claim covers, as far as the window reaches. it moves with the cursor
    fn skip_claimed(&mut self) {
        loop {
            let from = self.skipped_to.max(self.noop_from);
            let to = self.claimed.min(self.window_end());
            if from >= to {
                return;
            }
            self.skipped_to = to;
            self.skip_own(from, to);
        }
    }

    /// our own skipped slots in [from, to) are noop for us too once the skip is durable; recover
    /// rebuilds them from NextOwnSlot and our proposals, so they need no record of their own
    fn skip_own(&mut self, from: Slot, to: Slot) {
        let skipped: Vec<Slot> = self
            .owner_slots(self.cfg.me, from.max(self.cursor), to)
            .filter(|s| !self.settled(*s))
            .collect();
        // the noop rests on this node's own claim, durable only with its batch
        if let (Some(&lo), Some(&hi)) = (skipped.first(), skipped.last()) {
            self.fresh_votes.push((lo, hi + 1));
        }
        for s in skipped {
            self.learn(s, Value::Noop);
        }
        self.advance_cursor();
    }

    /// for a node that the table names no more, as long as the owner of the links keeps its
    /// link. it says to a removed one what this node holds on its disk, and it claims no slot, because the record of a
    /// claim goes before it
    pub fn last_word(&self) -> Msg {
        Msg::Heartbeat(self.beat())
    }

    fn heartbeat(&mut self) -> Msg {
        self.applied_dirty = false;
        let skip = self.claim();
        Msg::Heartbeat(Heartbeat {
            skip,
            ..self.beat()
        })
    }

    fn beat(&self) -> Heartbeat {
        Heartbeat {
            cursor: self.cursor,
            applied: self.applied,
            max_seen: self.max_seen,
            accepted: self.max_accepted,
            witness: own_witness(self.cursor, self.max_accepted, self.fence).is_some(),
            joined: !self.joining(),
            born: self.born,
            fence: self.fence,
            base: self.base,
            have: self.have,
            durable: self.durable,
            fsync: self.cfg.fsync,
            hears: self.hears(),
            durables: self.durables(),
            hold: self.hold(),
            epoch: self.table.newest().config.epoch,
            digest: self.table.newest().digest,
            config_seen: self.config_seen(),
            uid: self.cfg.uid,
            gives_way: self.cfg.ahead.is_some(),
            ..Heartbeat::default()
        }
    }

    /// a proposal exists at s: mencius rule, skip own unused slots below it (r2/r4)
    fn observe(&mut self, s: Slot) {
        self.bound = self.bound.max(s + 1);
        if self.max_seen < Some(s) {
            self.max_seen = Some(s);
            self.claim_ahead(false);
        }
    }

    /// every slot between a decided ring change and its start is claimed by its
    /// owner, so the cursor gets there without traffic. the others take the bound from max_seen of the
    /// next heartbeat, also when they do not know the change yet
    fn seal(&mut self) {
        if let Some(start) = self.sealed_start() {
            self.observe(start - 1);
        }
    }

    /// the start of the pending ring, once the slots below it may close without a word. a voter that is alone closes
    /// them all in one call, and from there on it needs the vote of the second one. so it waits as long as the lease
    /// counts that one without its word (`promoted`). the word itself closes them before: who has the fence of the new
    /// ring has seen the slot below it (`join`)
    fn sealed_start(&self) -> Option<Slot> {
        let start = self.pending_start()?;
        let alone = self.table.at(self.cursor).voters.len() == 1;
        let new = self.delivered_at.and_then(|at| self.promoted(self.now, at));
        (!alone || new.is_none()).then_some(start)
    }

    // ---- proposer (r1) ----

    /// r8: a value gets its slot in finish, after those that came before it
    fn wait_for_slot(&mut self, value: Value) {
        self.waiting.insert(self.arrivals, value);
        self.arrivals += 1;
    }

    /// r8: the first waiting value gets a slot, if there is one for it. the lease is tested for each slot
    fn propose_waiting(&mut self) -> bool {
        if self.waiting.is_empty() || !self.has_quorum(self.now) {
            return false;
        }
        let Some(slot) = self.free_slot() else {
            // the window can end below the first free slot while nothing is open: a revocation or the
            // reservation of a previous life took the own slots up to there. then no cursor moves by
            // itself, so every owner has to claim what is left
            self.observe(self.window_end() - 1);
            return false;
        };
        let (arrival, value) = self.waiting.pop_first().expect("a value waits");
        self.propose_value(slot, arrival, value);
        true
    }

    /// the next own slot, if it lies in the window
    fn free_slot(&self) -> Option<Slot> {
        let me = self.cfg.me;
        let mine = Ballot::implicit(me);
        let low = self.bound.max(self.cursor).max(self.revoked(me));
        self.owner_slots(me, low, self.window_end())
            .find(|s| !self.settled(*s) && self.slots.get(s).is_none_or(|st| st.promised <= mine))
    }

    fn propose_value(&mut self, s: Slot, arrival: u64, value: Value) {
        let me = self.cfg.me;
        let mine = Ballot::implicit(me);
        let skip_from = self.noop_from;
        self.pay_for(s);
        self.bound = s + 1;
        self.noop_from = self.bound;
        self.claimed = self.bound;
        self.announced = self.announced.max(self.bound);
        let values = vec![(s, value.clone())];
        self.persist(WalRecord::Accept {
            ballot: mine,
            owner: me,
            from: s,
            to: s + 1,
            values: values.clone(),
        });
        self.apply_accept(mine, me, s, s + 1, &values);
        self.skip_own(skip_from.max(self.skipped_to), s);
        // a slot under a durable reservation is proposed before its accept is durable;
        // its skip claim and the owner's vote wait for the accept in the confirmation below. a change of
        // the configuration is never early, and nothing is while the majority
        // can rest on a word that is not durable (b4)
        let early =
            s < self.reserve_durable && !matches!(value, Value::Config(_)) && !self.unsynced_word();
        // r13: never above the window, so a restarted node can settle all of it at once. what the cursor
        // rests on stands before the record in the log
        let end = self.window_end();
        let ring = self.table.at(s);
        let (period, ring) = (ring.period(), ring.config.ring);
        if self.reserved < end.min(s + period * (RESERVE_OWN / 2)) {
            self.reserved = end.min(s + period * RESERVE_OWN);
            self.persist(WalRecord::Reserved(self.reserved));
        }
        if let Value::Entry(entry) = &value {
            self.out.push(Output::Proposed {
                id: entry.id,
                slot: s,
            });
        }
        if let (Value::Config(change), Some(leave)) = (&value, &mut self.leaving)
            && change.id == leave.change.id
        {
            leave.slot = Some(s);
        }
        self.pending.insert(
            s,
            Pending {
                value: value.clone(),
                skip_from,
                sent_at: self.now,
                live: true,
                arrival,
                nacked: false,
                began: self.now,
                ring,
            },
        );
        // an early Propose carries no claim; the owner's vote, sent once the accept (and with it
        // the skip of its own slots below s) is durable, carries it
        let propose = Msg::Propose {
            slot: s,
            value,
            skip_from: if early { s } else { skip_from },
            ring,
        };
        for to in self.members_at(s) {
            if self.has_room(to, &propose, FIRST) {
                self.out.push(Output::Send {
                    to,
                    msg: propose.clone(),
                    early,
                });
                self.send(to, owner_vote(me, s, skip_from));
            } else {
                self.owe(to, s, What::Proposal);
            }
        }
        // the only voter of a ring is its majority
        self.check_chosen(s);
        self.claim_ahead(false);
    }

    // ---- acceptor state ----

    fn revoked(&self, owner: NodeId) -> Slot {
        self.revoked_to.get(&owner).copied().unwrap_or(0)
    }

    fn check_ballot(
        &self,
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
    ) -> Result<(), Ballot> {
        let higher = self
            .owner_slots(owner, from, to)
            .filter_map(|s| self.slots.get(&s))
            .map(|st| st.promised)
            .filter(|p| *p > ballot)
            .max();
        match higher {
            Some(p) => Err(p),
            None => Ok(()),
        }
    }

    fn apply_promise(&mut self, ballot: Ballot, owner: NodeId, from: Slot, to: Slot) {
        self.max_round = self.max_round.max(ballot.round);
        if ballot.round > 0 {
            let r = self.revoked_to.entry(owner).or_default();
            *r = (*r).max(to);
        }
        for s in self.owner_slots(owner, from, to) {
            if !self.settled(s) {
                let before = self.charge(s);
                let st = self.slots.entry(s).or_default();
                st.promised = st.promised.max(ballot);
                self.recharge(s, before);
            }
        }
    }

    fn apply_accept(
        &mut self,
        ballot: Ballot,
        owner: NodeId,
        from: Slot,
        to: Slot,
        values: &[(Slot, Value)],
    ) {
        self.apply_promise(ballot, owner, from, to);
        let listed: BTreeMap<Slot, &Value> = values.iter().map(|(s, v)| (*s, v)).collect();
        let me = self.cfg.me;
        for s in self.owner_slots(owner, from, to) {
            let v = listed.get(&s).map_or(Value::Noop, |v| (*v).clone());
            // even a matching accept of a decided entry is a written accept. a legal cut can
            // remove the decision before it, and both histories must give the same head.
            if v != Value::Noop {
                self.max_seen = self.max_seen.max(Some(s));
                self.max_accepted = self.max_accepted.max(Some(s));
            }
            if self.settled(s) {
                continue;
            }
            let before = self.charge(s);
            let st = self.slots.entry(s).or_default();
            st.promised = st.promised.max(ballot);
            if ballot == Ballot::implicit(owner) {
                st.proposal = Some(v.clone());
                st.votes |= self.table.at(s).bit(me);
            }
            if matches!(v, Value::Config(_)) {
                self.configs.insert(s);
            } else {
                self.configs.remove(&s);
            }
            st.accepted = Some((ballot, v));
            self.recharge(s, before);
        }
    }

    // ---- learner (r3, r5) ----

    /// whether s is decided, with its value here or below the base. no other test may ask this: a slot
    /// that is only absent from `decided` can be a decided one
    fn settled(&self, s: Slot) -> bool {
        s < self.base || self.decided.contains_key(&s)
    }

    /// i1: whether s is decided with its value here. it stops the node when v, which is decided too, is another one
    fn holds(&self, s: Slot, v: &Value) -> bool {
        let Some(old) = self.decided.get(&s) else {
            return false;
        };
        // the ids and a hash: the commands of an entry are the data of clients
        let name = |value: &Value| {
            use std::hash::{DefaultHasher, Hash, Hasher};
            let mut hash = DefaultHasher::new();
            format!("{value:?}").hash(&mut hash);
            let kind = match value {
                Value::Entry(entry) => format!("{:?}", entry.id),
                Value::Noop => "Noop".into(),
                Value::Config(_) => "Config".into(),
                Value::Control { .. } => "Control".into(),
            };
            format!("{kind} (hash {:016x})", hash.finish())
        };
        assert!(
            old == v,
            "i1 violated on node {}: slot {s} decided as {} and {}",
            self.cfg.me,
            name(old),
            name(v)
        );
        true
    }

    /// the single decision path; returns whether s was newly decided
    fn learn(&mut self, s: Slot, v: Value) -> bool {
        if s < self.base || self.holds(s, &v) {
            return false;
        }
        let before = self.charge(s);
        self.slots.remove(&s);
        if v != Value::Noop {
            self.observe(s);
        }
        if let Some(leave) = &self.leaving
            && leave.slot == Some(s)
            && !matches!(&v, Value::Config(change) if change.id == leave.change.id)
        {
            self.end_leave(Some(LeaveRefusal::NoQuorum));
        }
        if let Some(p) = self.pending.remove(&s).filter(|p| p.live) {
            match (&v, &p.value) {
                (Value::Entry(e), Value::Entry(own)) if e.id == own.id => {
                    let early = !self.unsynced_vote(s);
                    self.out.push(Output::Chosen {
                        id: e.id,
                        slot: s,
                        early,
                    })
                }
                // the operator repeats it: nobody knows if it still fits
                (_, Value::Config(own)) if v != p.value => self.out.push(Output::ConfigDecided {
                    id: own.id,
                    slot: s,
                    verdict: Err(Void::Revoked),
                }),
                // r6: the old slot was decided as another value, so this one waits for a new slot, before
                // those that came later
                _ if v != p.value => {
                    self.waiting.insert(p.arrival, p.value);
                }
                _ => {}
            }
        }
        if matches!(v, Value::Config(_)) {
            self.configs.insert(s);
        } else {
            self.configs.remove(&s);
        }
        self.decided.insert(s, v);
        self.recharge(s, before);
        true
    }

    fn decide_explicit(&mut self, values: Vec<(Slot, Value)>) {
        let new: Vec<(Slot, Value)> = values
            .into_iter()
            .filter(|(s, v)| *s >= self.base && !self.holds(*s, v) && *s < self.end)
            .collect();
        if new.is_empty() {
            return;
        }
        self.persist(WalRecord::Decided {
            values: new.clone(),
        });
        for (s, v) in new {
            self.learn(s, v);
        }
        self.advance_cursor();
    }

    /// i1: the decision of a range by a peer against what is held here, below the cursor too. what it does not list
    /// is noop, for a slot whose owner this node knows (r8)
    fn compare(&self, owner: NodeId, from: Slot, to: Slot, values: &[(Slot, Value)]) {
        let listed: BTreeMap<Slot, &Value> = values.iter().map(|(s, v)| (*s, v)).collect();
        let to = to.min(self.window_end());
        let rest = self.owner_slots(owner, from.max(self.base), to);
        let rest = rest.filter(|s| !listed.contains_key(s));
        for s in rest {
            self.holds(s, &Value::Noop);
        }
        for (s, v) in listed {
            self.holds(s, v);
        }
    }

    /// decide owner slots in [from, to): listed value, else noop. a listed value is a fact at any slot. the
    /// others are those of the owner by the own map, so only below the window (r8): the rest comes with
    /// a Fetch
    fn decide_range(&mut self, owner: NodeId, from: Slot, to: Slot, values: Vec<(Slot, Value)>) {
        let from = from.max(self.cursor);
        let to = to.min(self.window_end());
        let listed: BTreeMap<Slot, Value> =
            values.into_iter().filter(|(s, _)| *s >= from).collect();
        let explicit: Vec<(Slot, Value)> = listed
            .into_iter()
            .filter(|(s, _)| !self.settled(*s) && *s < self.end)
            .collect();
        // only the search gets shorter. keep the original bounds for the log and all explicit decisions.
        let gaps = match self.peers.get_mut(&owner) {
            Some(peer) if from < to => peer.unscanned(from, to),
            _ => [from..to, 0..0],
        };
        let slots = gaps
            .into_iter()
            .filter(|part| !part.is_empty())
            .flat_map(|part| self.owner_slots(owner, part.start, part.end));
        #[cfg(test)]
        let slots = slots.inspect(|_| OWNER_CHECKS.set(OWNER_CHECKS.get() + 1));
        let noops: Vec<Slot> = slots
            .filter(|s| !self.settled(*s) && !explicit.iter().any(|(x, _)| x == s))
            .collect();
        if !explicit.is_empty() {
            self.persist(WalRecord::Decided {
                values: explicit.clone(),
            });
        }
        let rings: Vec<(Slot, Slot)> = self.table.rings(from, to).collect();
        for (from, to) in rings {
            if noops.iter().any(|s| (from..to).contains(s)) {
                self.persist(WalRecord::Noops { owner, from, to });
            }
        }
        for (s, v) in explicit {
            self.learn(s, v);
        }
        for s in noops {
            self.learn(s, Value::Noop);
        }
        self.advance_cursor();
    }

    /// r4: a skip claim is learned without acceptance (only the owner proposes at round 0). a
    /// claim may cover a slot this node saw proposed: an early Propose of the owner's previous
    /// life whose accept was lost, which the owner settled as noop at a higher ballot
    fn learn_claim(&mut self, owner: NodeId, skip: Skip) {
        let from = skip.from.max(self.cursor);
        if from >= skip.to {
            return;
        }
        self.decide_range(owner, from, skip.to, Vec::new());
    }

    fn check_chosen(&mut self, s: Slot) {
        let Some(st) = self.slots.get(&s) else { return };
        if (st.votes.count_ones() as usize) < self.table.at(s).majority {
            return;
        }
        if let Some(v) = st.proposal.clone() {
            // r3: a majority accepted the round-0 proposal
            self.decide_explicit(vec![(s, v)]);
        }
    }

    fn advance_cursor(&mut self) {
        self.walk();
        self.seal();
    }

    fn walk(&mut self) {
        while !self.table.wrong
            && let Some(v) = self.decided.get(&self.cursor)
        {
            // r3: a node that is in no birth list knows by the first thing that was decided that there was a
            // birth. the record goes to the log behind the decision, and the word `born` after both
            if !self.born && *v != Value::Noop && !self.first_voter() {
                self.be_born();
                continue;
            }
            let change = match v {
                Value::Config(change) => Some(change.clone()),
                _ => None,
            };
            if let Value::Entry(entry) = v {
                self.latest = self.latest.max(entry.ts_ms);
            }
            if *v != Value::Noop {
                self.last_delivered = Some(self.cursor);
                if self.owner(self.cursor) == self.cfg.me {
                    self.after_own = self.cursor + 1;
                }
            }
            // a control can stop this build. write its decision before delivery so a restart
            // finds the same item even when no peer is available. a change can close this node too
            let early = !matches!(v, Value::Control { .. } | Value::Config(_))
                && !self.held_fresh
                && !self.held_drained
                && !self.unsynced_vote(self.cursor);
            self.held_fresh |= !early;
            self.out.push(Output::Deliver {
                slot: self.cursor,
                value: v.clone(),
                early,
            });
            self.cursor += 1;
            if self.cursor.is_multiple_of(STAMP_EVERY) {
                self.stamps.insert(self.cursor, self.latest);
            }
            self.cursor_moved = self.now;
            let changed = change.is_some_and(|change| self.judge(self.cursor - 1, &change));
            // a ring that was pending is in effect from here on
            if changed || self.table.at(self.cursor).config.ring_start == self.cursor {
                self.config_changed();
            }
        }
    }

    /// the one place where the table changes. the verdict rests on the values
    /// below the slot alone, so it is the same on every node, and never on what was known when the change
    /// was proposed. the record stands in the log before all that rests on the new state. returns whether
    /// there is one
    fn judge(&mut self, slot: Slot, change: &ConfigChange) -> bool {
        let verdict = self.table.newest().config.change(slot, change);
        if let Ok(state) = &verdict {
            match self.table.states.get(self.table.judged) {
                // `recover` read another one from the log. it ends with an error
                Some(known) if known.config != *state => {
                    self.table.wrong = true;
                    return false;
                }
                Some(_) => self.table.judged += 1,
                None => {
                    self.persist(WalRecord::Epoch(state.clone()));
                    self.table.push(state.clone());
                }
            }
            self.derive(self.table.judged - 1);
            self.join_by_promotion();
            self.judge_links();
            self.sealed_at = self.now;
            // `recover` has no time yet
            self.delivered_at = self.start.map(|_| self.now);
            // a peer with another table can be right
            for peer in self.peers.values_mut() {
                peer.other_table = false;
            }
        }
        self.out.push(Output::ConfigDecided {
            id: change.id,
            slot,
            verdict: verdict.clone(),
        });
        if self.end < Slot::MAX {
            self.drop_leave();
        } else if self
            .leaving
            .as_ref()
            .is_some_and(|leave| leave.change.id == change.id)
        {
            self.end_leave(None);
        }
        verdict.is_ok()
    }

    /// what the state at this place of the table says beside the map of the slots: which voters retire, and
    /// where this node ends (r16)
    fn derive(&mut self, i: usize) {
        let me = self.cfg.me;
        let state = &self.table.states[i];
        let end = state.config.start;
        if let Some(before) = i.checked_sub(1) {
            for voter in self.table.states[before].config.voters() {
                if !state.has(voter.id) && self.cfg.recovery_next.is_none_or(|next| end > next) {
                    let retiring = Retiring { end, closed: false };
                    self.retiring.insert(voter.id, retiring);
                }
            }
        }
        if state.config.role(me) == Role::Removed && end < self.end {
            self.end = end;
            // an explicit decision can have come from beyond it
            self.slots.split_off(&end);
            self.decided.split_off(&end);
            // once in the life of a node, so it is counted anew
            self.retained = None;
            self.configs.split_off(&end);
            self.pending.split_off(&end);
            self.revocations.retain(|(_, lo), _| *lo < end);
        }
    }

    /// 5.3: the members of the state at the cursor and of the newest one, the retiring nodes, and while a peer
    /// has told of a newer configuration, the nodes of that one. a peer that is none any more is forgotten with
    /// all that it said
    fn set_peers(&mut self) {
        self.reports.settle(&self.table.newest().config);
        let mut ids = BTreeSet::from([self.cfg.me]);
        ids.extend(&self.table.at(self.cursor).members);
        ids.extend(&self.table.newest().members);
        let open = self.retiring.iter().filter(|(_, r)| !r.closed);
        ids.extend(open.map(|(id, _)| *id));
        ids.extend(self.reports.ids());
        self.peers.retain(|id, _| ids.contains(id));
        for &id in &ids {
            self.peers.entry(id).or_default();
        }
        self.fetch = self.fetch.filter(|f| ids.contains(&f.peer));
        self.reports.ask_only(&ids);
    }

    /// whom to link to, and where: the addresses are the newest that this node knows, reported or in its table
    /// (5.4). empty: none. a guest is no participant, because it comes and goes with its link
    pub fn participants(&self) -> Vec<(NodeId, String)> {
        let addr = |id: &NodeId| {
            let states = self.table.states.iter().rev();
            let mut members = states.flat_map(|state| &state.config.members);
            let own = members.find(|m| m.id == *id).map(|m| m.addr.as_str());
            self.reports
                .addr(*id)
                .or(own)
                .unwrap_or_default()
                .to_owned()
        };
        let mut ids = self.others();
        ids.retain(|id| !self.reports.is_guest(*id));
        ids.iter().map(|id| (*id, addr(id))).collect()
    }

    fn config_changed(&mut self) {
        self.set_peers();
        if self.table.at(self.cursor).config.ring_start == self.cursor {
            for peer in self.peers.values_mut() {
                peer.scanned = 0..0;
            }
        }
        self.update_view();
        let (current, pending) = self.table();
        let changed = Output::ConfigChanged {
            current: current.clone(),
            pending: pending.cloned(),
            participants: self.participants(),
        };
        self.out.push(changed);
    }

    // ---- messages ----

    fn handle(&mut self, from: NodeId, msg: Msg) {
        match msg {
            Msg::Propose {
                slot,
                value,
                skip_from,
                ring,
            } => {
                if self.knows(from, ring, slot, slot.saturating_add(1)) {
                    self.on_propose(from, slot, value, skip_from);
                }
            }
            Msg::Accepted { slot, ballot, skip } => {
                self.learn_claim(from, skip);
                if slot < self.base || slot >= self.end {
                    return;
                }
                self.observe(slot);
                let known = slot < self.window_end() && !self.settled(slot);
                if known && ballot == Ballot::implicit(self.owner(slot)) {
                    let vote = self.table.at(slot).bit(from);
                    let before = self.charge(slot);
                    self.slots.entry(slot).or_default().votes |= vote;
                    self.recharge(slot, before);
                    self.check_chosen(slot);
                }
            }
            Msg::Heartbeat(Heartbeat {
                skip,
                cursor,
                applied,
                max_seen,
                joined,
                born,
                fence,
                base,
                have,
                durable,
                epoch,
                digest,
                config_seen,
                uid,
                hears,
                durables,
                hold,
                ..
            }) => {
                let link = self.link(from).life;
                // a word is not taken back while the link is up
                let life = Life {
                    uid,
                    joined: joined || link.is_some_and(|life| life.joined),
                    born: born || link.is_some_and(|life| life.born),
                    first: link.and_then(|life| life.first),
                    lineage: link.map_or(self.cfg.lineage, |life| life.lineage),
                };
                let verdict = match link {
                    Some(link) if link.uid != uid => Err(Refusal::HaveLink),
                    _ => self.hear_life(from, life),
                };
                if let Err(refusal) = verdict {
                    self.refuse(from, refusal);
                    return;
                }
                if let Some(link) = self.links.get_mut(&from) {
                    link.life = link.life.map(|_| life);
                }
                let p = self.peers.get_mut(&from).expect("sender is a member");
                p.is_of(uid);
                p.says = Some((joined, born));
                // before its claim: that goes by the owners of the own table
                if !self.linked(from) || self.has_other_table(from, epoch, digest) {
                    return;
                }
                self.learn_claim(from, skip);
                let reaches = peers::reaches_majority(from, &hears, self.table.at(self.cursor));
                // the claim can deliver a promotion that names another wal than the one that sent it
                if self.link(from).deaf {
                    return;
                }
                let p = self.peers.get_mut(&from).expect("sender is a member");
                let moved = cursor != p.cursor;
                if cursor < p.cursor {
                    p.reset();
                }
                p.heartbeat_seen = true;
                let standing = Standing {
                    joined,
                    born,
                    fence,
                    cursor,
                    base,
                };
                p.word = Some((self.came, standing));
                p.cursor = cursor;
                p.applied = p.applied.max(applied);
                p.base = p.base.max(base);
                p.have = have;
                p.durable = durable;
                p.durables = durables;
                p.hold = hold;
                p.epoch = epoch;
                p.digest = digest;
                p.config_seen = config_seen;
                // where one link comes back others do too, and the first lists do not name them yet
                if reaches || p.hears.is_none() {
                    p.reached = self.now;
                }
                p.alone = self.now.saturating_sub(p.reached) >= self.cfg.suspect_ms;
                p.hears = Some(hears);
                self.note_unheard(from);
                if moved {
                    self.place_prepares(from);
                }
                if let Some(m) = max_seen {
                    self.observe(m);
                }
                if let Some(s) = config_seen.filter(|s| *s >= self.cursor) {
                    self.news = self.news.split_off(&self.cursor);
                    self.news.entry(s).or_insert(self.came);
                }
                self.has_base(from, base);
            }
            Msg::Nack {
                ballot,
                promised,
                owner,
                from: lo,
                revoked_to,
                ..
            } => {
                if lo < self.base {
                    return;
                }
                self.max_round = self.max_round.max(promised.round);
                if ballot.round == 0 && owner == self.cfg.me {
                    // r6: a revoked owner proposes only above the revoked range
                    self.bound = self.bound.max(revoked_to);
                    if let Some(p) = self.pending.get_mut(&lo) {
                        p.nacked = true;
                    }
                } else if let Some(r) = self.revocations.get_mut(&(owner, lo))
                    && r.ballot == ballot
                {
                    // r6: the rival needs its round trips without another ballot. the time since
                    // the first prepare is no measure of them, it can hold a partition. but what
                    // was sent again before the first nack is still answered for one round trip:
                    // rest for as long again as nacks have kept coming, and for a quiet time in
                    // which the next one would have come
                    let since = match r.phase {
                        Phase::Backoff { since, .. } => since,
                        _ => self.now,
                    };
                    // the place in the ring and not the id, which can be any number
                    let voters = &self.table.at(lo).voters;
                    let place = voters.partition_point(|&p| p < self.cfg.me);
                    let turn = self.cfg.heartbeat_ms.saturating_mul(place as u64 + 1);
                    let quiet = self.now.saturating_sub(r.began).min(r.quiet_limit);
                    let rest = turn
                        .saturating_add(quiet)
                        .saturating_add(self.now.saturating_sub(since));
                    r.phase = Phase::Backoff {
                        since,
                        until: self.now.saturating_add(rest),
                    };
                }
            }
            // round 0 has neither: the owner proposes there. a log with such a vote does not open
            Msg::Prepare { ballot, .. } | Msg::Accept { ballot, .. } if ballot.round == 0 => {}
            Msg::Prepare {
                ballot,
                owner,
                from: lo,
                to,
                ring,
            } => {
                let prepare = Kept {
                    ballot,
                    owner,
                    from: lo,
                    to,
                    ring,
                };
                self.on_prepare(from, prepare);
            }
            Msg::Promise {
                ballot,
                owner,
                from: lo,
                to,
                accepted,
                decided,
                noops,
            } => self.on_promise(from, ballot, owner, (lo, to), accepted, decided, noops),
            Msg::Accept {
                ballot,
                owner,
                from: lo,
                to,
                values,
                ring,
            } => {
                if self.knows(from, ring, lo, to) {
                    self.on_accept(from, ballot, owner, lo, to, values);
                }
            }
            Msg::AcceptedRange {
                ballot,
                owner,
                from: lo,
                to: _,
            } => self.on_accepted_range(from, ballot, owner, lo),
            Msg::Decide {
                owner,
                from: lo,
                to,
                values,
            } => {
                self.compare(owner, lo, to, &values);
                self.decide_range(owner, lo, to, values);
            }
            // decided slots above the cursor go too: after a restart that lost learned records,
            // each node may know a different part of the range
            Msg::Fetch { from: lo } => {
                // the peer has one question open, the newest. the same one keeps its age
                let key = (lo, What::Answer);
                let promise_waits = self.stands_at(from).is_some();
                let other = self.peers.get_mut(&from).expect("sender is a member");
                let old = other.owed.remove(&key);
                other.owed.retain(|(_, what), _| *what != What::Answer);
                if other.waits == Waits::Answer && !promise_waits {
                    // the turn that waited is that of this question, or of nobody when it has no answer. a first
                    // copy can then wait for one round. a promise that waits is next, so the round decides
                    other.waits = Waits::First;
                }
                if self.compacted(from, lo) {
                    return;
                }
                let entries = answer_from(&self.decided, lo, self.cfg.link_bytes / AGAIN);
                if entries.is_empty() {
                    return;
                }
                let answer = explicit(entries);
                if self.has_room(from, &answer, AGAIN) {
                    self.send(from, answer);
                    return;
                }
                let other = self.peers.get_mut(&from).expect("sender is a member");
                other.owed.insert(key, old.unwrap_or(Owed::new(self.now)));
                if !other.waits.holds_the_turn() {
                    other.waits = Waits::Answer;
                }
            }
            Msg::Entries { entries, noops } => {
                let values = entries.len();
                let Some(entries) = answered(entries, &noops) else {
                    return;
                };
                let known = self.peers[&from].cursor;
                // a proposal and an accept get values too, and an answer can come twice or from a peer that is
                // asked no more. only the answer to the open question starts the next one. it begins with the
                // slot of the question, or above it when the peer does not know that slot itself
                let open = self.fetch.filter(|f| f.peer == from);
                let answered = open.zip(entries.first()).is_some_and(|(f, (first, _))| {
                    *first == f.from || *first > f.from && known <= f.from
                });
                if answered {
                    self.fetch = None;
                }
                let next = entries.last().map(|(s, _)| s + 1);
                // a full batch, or one that was cut for its large values
                let full = values >= FETCH_BATCH || entries.len() >= ANSWER_SLOTS;
                let next = next.filter(|s| answered && (full || *s < known));
                self.decide_explicit(entries);
                if let Some(next) = next.filter(|next| *next < self.end) {
                    self.ask(from, next.max(self.cursor), 0);
                }
            }
            // no answer to anything: the fetch or the revocation that met it finds another way
            Msg::Compacted { base } => {
                let p = self.peers.get_mut(&from).expect("sender is a member");
                p.base = p.base.max(base);
                self.has_base(from, base);
            }
            // 6.6: the first copy of a question alone begins a leave, or is refused
            Msg::Leave { id, expects } if self.last_leave != Some(id) => {
                let op = Op::Remove { id: self.cfg.me };
                let change = ConfigChange { id, expects, op };
                // a guest and a removed node can have a link too
                let left = match self.table.newest().config.role(from) {
                    Role::Candidate | Role::Removed => Err(LeaveRefusal::NotMember),
                    _ => self.leave(Some(from), change),
                };
                if let Err(reason) = left {
                    self.send(from, Msg::LeaveRefused { id, reason });
                }
            }
            Msg::BaseReq => self.on_base_req(from),
            Msg::Base(base) => self.on_base(from, *base),
            // the owner of the core reads LeaveRefused by itself
            Msg::Leave { .. } | Msg::LeaveRefused { .. } => {}
            Msg::Leaving => self.on_leaving(from),
            Msg::Join { birth } => self.on_join(from, birth),
            Msg::JoinAck { birth } => self.on_join_ack(from, birth),
        }
    }

    /// answers a message about slots from lo on with the base when lo is below it. nothing else may
    /// follow: a vote there could let another value be chosen, and so could an empty promise
    fn compacted(&mut self, from: NodeId, lo: Slot) -> bool {
        let below = lo < self.base;
        if below {
            self.send(from, Msg::Compacted { base: self.base });
        }
        below
    }

    /// r14: whether this node answers a message that begins an action on [lo, to). its sender took the ring
    /// from a complete prefix (r8), so a node that holds a ring of this number there uses the same voters
    /// and owners, also above its own window. in any other case it cannot know them, and the sender
    /// repeats. nothing at or above the end of a removed node either (r16)
    fn knows(&mut self, from: NodeId, ring: u32, lo: Slot, to: Slot) -> bool {
        !self.compacted(from, lo) && lo < self.end && self.table.has_ring(ring, lo, to)
    }

    fn on_propose(&mut self, from: NodeId, slot: Slot, value: Value, skip_from: Slot) {
        if self.owner(slot) != from {
            return;
        }
        // a log never does that, so the peer is an older copy of one. it gets no vote, and its claim is no
        // better than its proposal. this node goes on
        let known = self.slots.get(&slot).and_then(|st| st.proposal.as_ref());
        if known.is_some_and(|known| *known != value) {
            self.out.push(Output::TwoValues { peer: from, slot });
            return;
        }
        let new = known.is_none() && !self.settled(slot);
        self.learn_claim(from, Skip::new(skip_from, slot));
        let b = Ballot::implicit(from);
        let votes = self.votes(from, slot, slot + 1);
        let known = slot < self.window_end();
        // the owner's vote arrives in its Accepted, sent once its accept is durable. without a
        // vote of this node the proposal is kept below the window only (r8)
        let promised = self.slots.get(&slot).map(|st| st.promised);
        let keeps = known || votes && promised.is_none_or(|promised| promised <= b);
        // r17: one without a place here comes again
        if new && keeps {
            self.count_proposal(slot);
        }
        self.observe(slot);
        if let Some(v) = self.decided.get(&slot) {
            self.answer(from, explicit(vec![(slot, v.clone())]));
            return;
        }
        if !votes && !known {
            return;
        }
        let before = self.charge(slot);
        let st = self.slots.entry(slot).or_default();
        if keeps {
            st.proposal = Some(value.clone());
        }
        self.recharge(slot, before);
        let st = &self.slots[&slot];
        if !votes {
            // a12: learn only
        } else if st.promised <= b {
            // r2: accept, persist, broadcast with our skip claim
            if st.accepted.as_ref().map(|(ab, _)| *ab) != Some(b) {
                let values = vec![(slot, value)];
                self.persist(WalRecord::Accept {
                    ballot: b,
                    owner: from,
                    from: slot,
                    to: slot + 1,
                    values: values.clone(),
                });
                self.apply_accept(b, from, slot, slot + 1, &values);
            }
            let skip = self.claim();
            self.broadcast(Msg::Accepted {
                slot,
                ballot: b,
                skip,
            });
        } else {
            let promised = st.promised;
            let revoked_to = self.revoked(from);
            self.send(
                from,
                Msg::Nack {
                    ballot: b,
                    promised,
                    owner: from,
                    from: slot,
                    to: slot + 1,
                    revoked_to,
                },
            );
        }
        self.check_chosen(slot);
    }

    /// a3: without room the prepare waits as if the link still had it. it changes nothing here until then
    fn on_prepare(&mut self, from: NodeId, prepare: Kept) {
        if let Some(place) = self.place(from, &prepare) {
            let other = self.peers.get_mut(&from).expect("it has a place");
            let kept = other.prepares.get(&place);
            if kept.is_some_and(|kept| kept.ballot > prepare.ballot) {
                return;
            }
            other.prepares.remove(&place);
        }
        let Some(promise) = self.promise_for(from, prepare) else {
            return;
        };
        if from == self.cfg.me || self.has_room(from, &promise, AGAIN) {
            self.give_promise(from, promise);
        } else {
            self.keep(from, prepare);
            let stands = self.stands_at(from).is_some();
            let other = self.peers.get_mut(&from).expect("sender is a member");
            if stands && !other.waits.holds_the_turn() {
                other.waits = Waits::Promise;
            }
        }
    }

    /// a3: where a prepare can wait: at the first slot of its range that the peer needs, in the window of the
    /// peer. that begins at its cursor in the last heartbeat here, and the peer starts no range above it (r8).
    /// none for any other one: the peer has passed it, or this node does not know yet how far the peer is
    fn place(&self, peer: NodeId, prepare: &Kept) -> Option<Slot> {
        let c = self.peers.get(&peer)?.cursor;
        let mut slots = self.owner_slots(prepare.owner, prepare.from.max(c), prepare.to);
        let end = c.saturating_add(self.lead());
        slots.next().filter(|s| *s < end)
    }

    /// a3: one prepare for a place, that with the highest ballot. its promise refuses the lower one while the slot
    /// is open, and the peer asks again for what is left
    fn keep(&mut self, peer: NodeId, prepare: Kept) {
        let Some(place) = self.place(peer, &prepare) else {
            return;
        };
        let other = self.peers.get_mut(&peer).expect("it has a place");
        let kept = other.prepares.get(&place);
        if kept.is_none_or(|kept| kept.ballot < prepare.ballot) {
            other.prepares.insert(place, prepare);
        }
    }

    /// a3: what waits as the cursor of the peer and the rings are now. a question brings what is decided here
    fn place_prepares(&mut self, peer: NodeId) {
        let other = self.peers.get_mut(&peer).expect("peer is a member");
        for prepare in std::mem::take(&mut other.prepares).into_values() {
            let mut slots = self.owner_slots(prepare.owner, prepare.from, prepare.to);
            if !slots.all(|s| self.settled(s)) {
                self.keep(peer, prepare);
            }
        }
    }

    /// a3: the slot at the cursor of the peer and its owner, when a range waits for a promise there. only this
    /// one stops the peer
    fn stands_at(&self, peer: NodeId) -> Option<(Slot, NodeId)> {
        let other = &self.peers[&peer];
        let kept = other.prepares.get(&other.cursor)?;
        Some((other.cursor, kept.owner))
    }

    /// the answer to a prepare as things are now, also to one that waited: the base, the end of this node and
    /// the states can be others than at its arrival (r14, r16). nothing when it is refused, or answered here
    /// without one
    fn promise_for(&mut self, from: NodeId, prepare: Kept) -> Option<Msg> {
        let Kept {
            ballot,
            owner,
            from: lo,
            to,
            ring,
        } = prepare;
        if !self.knows(from, ring, lo, to) {
            return None;
        }
        self.max_round = self.max_round.max(ballot.round);
        if !self.votes(owner, lo, to) {
            return None;
        }
        if let Err(promised) = self.check_ballot(ballot, owner, lo, to) {
            let revoked_to = self.revoked_to[&owner];
            self.send(
                from,
                Msg::Nack {
                    ballot,
                    promised,
                    owner,
                    from: lo,
                    to,
                    revoked_to,
                },
            );
            return None;
        }
        let (mut accepted, mut decided) = (Vec::new(), Vec::new());
        let mut noops = Vec::<(Slot, Slot, Option<Ballot>)>::new();
        // the ballot of the noop at the slot of the owner before this one
        let mut last = None;
        for s in self.owner_slots(owner, lo, to) {
            let open = self.slots.get(&s).and_then(|st| st.accepted.as_ref());
            let known = match self.decided.get(&s) {
                Some(v) => Some((None, v)),
                None => open.map(|(b, v)| (Some(*b), v)),
            };
            let before = last.take();
            match known {
                Some((ballot, Value::Noop)) => {
                    match noops.last_mut() {
                        Some(run) if before == Some(ballot) => run.1 = s + 1,
                        _ => noops.push((s, s + 1, ballot)),
                    }
                    last = Some(ballot);
                }
                Some((None, v)) => decided.push((s, v.clone())),
                Some((Some(b), v)) => accepted.push((s, b, v.clone())),
                None => {}
            }
        }
        Some(Msg::Promise {
            ballot,
            owner,
            from: lo,
            to,
            accepted,
            decided,
            noops,
        })
    }

    fn give_promise(&mut self, from: NodeId, promise: Msg) {
        let Msg::Promise {
            ballot,
            owner,
            from: lo,
            to,
            ..
        } = promise
        else {
            unreachable!("only a promise is given");
        };
        self.persist(WalRecord::Promise {
            ballot,
            owner,
            from: lo,
            to,
        });
        self.apply_promise(ballot, owner, lo, to);
        if owner == self.cfg.me {
            self.bound = self.bound.max(to);
        }
        self.send(from, promise);
    }

    /// each slot of the owner in [lo, to) once, in a value or in a run, and the runs in their order. judged by the
    /// lists alone, before any range is walked
    fn can_promise(
        &self,
        owner: NodeId,
        (lo, to): (Slot, Slot),
        accepted: &[(Slot, Ballot, Value)],
        decided: &[(Slot, Value)],
        noops: &[(Slot, Slot, Option<Ballot>)],
    ) -> bool {
        let asked = |s: Slot| lo <= s && s < to && self.owner(s) == owner;
        let ordered =
            accepted.is_sorted_by_key(|(s, ..)| *s) && decided.is_sorted_by_key(|(s, _)| *s);
        let accepted = accepted.iter().map(|(s, ..)| *s);
        let mut values: Vec<Slot> = accepted.chain(decided.iter().map(|(s, _)| *s)).collect();
        values.sort_unstable();
        let in_a_run = |s: Slot| {
            let after = noops.partition_point(|(from, ..)| *from <= s);
            after > 0 && s < noops[after - 1].1
        };
        let whole = |(from, to, _): &(Slot, Slot, _)| from < to && asked(*from) && asked(to - 1);
        ordered
            && noops.iter().all(whole)
            && noops.windows(2).all(|pair| pair[0].1 <= pair[1].0)
            && values.windows(2).all(|pair| pair[0] < pair[1])
            && values.iter().all(|s| asked(*s) && !in_a_run(*s))
    }

    #[allow(clippy::too_many_arguments)]
    fn on_promise(
        &mut self,
        from: NodeId,
        ballot: Ballot,
        owner: NodeId,
        (lo, to): (Slot, Slot),
        mut accepted: Vec<(Slot, Ballot, Value)>,
        mut decided: Vec<(Slot, Value)>,
        mut noops: Vec<(Slot, Slot, Option<Ballot>)>,
    ) {
        // nobody knows the owners of the slots below the base any more
        let first = self.own_at_or_after(owner, self.base);
        accepted.retain(|(s, ..)| *s >= self.base);
        decided.retain(|(s, _)| *s >= self.base);
        noops.retain_mut(|(from, to, _)| {
            let below = *from < self.base;
            *from = if below { first } else { *from };
            !below || from < to
        });
        let asked = (lo.max(self.base), to);
        if !self.can_promise(owner, asked, &accepted, &decided, &noops) {
            return;
        }
        // before each look at the range: a late promise can tell of a fault too
        for (s, v) in &decided {
            self.holds(*s, v);
        }
        for (from, to, _) in noops.iter().filter(|run| run.2.is_none()) {
            let held = self.decided.range(*from..*to).map(|(s, _)| *s);
            for s in held.filter(|s| self.owner(*s) == owner) {
                self.holds(s, &Value::Noop);
            }
        }
        if lo < self.base {
            return;
        }
        let open = self.revocations.get(&(owner, lo));
        let open = open.filter(|r| r.ballot == ballot);
        // a vote for a part of the range is none
        if open.is_some_and(|r| r.to != to) {
            return;
        }
        let asked = open.is_some_and(|r| r.phase == Phase::Prepare);
        // a good answer to a ballot that is over still tells which rounds are used
        let ballots = accepted.iter().map(|(_, b, _)| *b);
        let rounds = ballots.chain(noops.iter().filter_map(|(.., b)| *b));
        self.max_round = rounds.fold(self.max_round, |max, b| max.max(b.round));
        if !asked {
            return;
        }
        for (from, to, ballot) in noops {
            for s in self.owner_slots(owner, from, to) {
                match ballot {
                    Some(b) => accepted.push((s, b, Value::Noop)),
                    None => decided.push((s, Value::Noop)),
                }
            }
        }
        let r = self.revocations.get_mut(&(owner, lo)).expect("just seen");
        // r10: what a member without a vote accepted is no vote and no value to choose. what it knows as
        // decided is a fact
        let ring = self.table.at(lo);
        let bit = ring.bit(from);
        r.got |= bit;
        for (s, b, v) in accepted.into_iter().filter(|_| bit != 0) {
            if r.best.get(&s).is_none_or(|(bb, _)| b > *bb) {
                r.best.insert(s, (b, v));
            }
        }
        let quorum = r.got.count_ones() as usize >= ring.majority;
        self.decide_explicit(decided);
        if !quorum {
            return;
        }
        // r6 phase 2: the value with the highest accepted ballot, else noop
        let slots: Vec<Slot> = self.owner_slots(owner, lo, to).collect();
        let Some(r) = self.revocations.get(&(owner, lo)) else {
            return;
        };
        let mut values = Vec::new();
        for s in slots {
            let v = match self.decided.get(&s) {
                Some(v) => Some(v.clone()),
                None => r.best.get(&s).map(|(_, v)| v.clone()),
            };
            if let Some(v) = v.filter(|v| *v != Value::Noop) {
                values.push((s, v));
            }
        }
        let r = self
            .revocations
            .get_mut(&(owner, lo))
            .expect("revocation present");
        r.phase = Phase::Accept;
        r.got = 0;
        r.sent_at = self.now;
        r.times = 0;
        r.values = values;
        let accept = r.accept(owner, lo);
        self.handle(self.cfg.me, accept.clone());
        for peer in self.members_at(lo) {
            if self.has_room(peer, &accept, AGAIN) {
                let (at, times) = (self.now, 1);
                let other = self.peers.get_mut(&peer).expect("peer is a member");
                let key = (lo, What::Accept(owner));
                other.owed.insert(key, Owed { at, times });
                self.send(peer, accept.clone());
            } else {
                self.owe(peer, lo, What::Accept(owner));
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_accept(
        &mut self,
        from: NodeId,
        ballot: Ballot,
        owner: NodeId,
        lo: Slot,
        to: Slot,
        values: Vec<(Slot, Value)>,
    ) {
        self.max_round = self.max_round.max(ballot.round);
        if !self.votes(owner, lo, to) {
            return;
        }
        if let Err(promised) = self.check_ballot(ballot, owner, lo, to) {
            let revoked_to = self.revoked(owner);
            self.send(
                from,
                Msg::Nack {
                    ballot,
                    promised,
                    owner,
                    from: lo,
                    to,
                    revoked_to,
                },
            );
            return;
        }
        // a decided slot keeps no promise, so never vouch for a different value there: hand the
        // decision to the revoker and make it start over
        let listed: BTreeMap<Slot, &Value> = values.iter().map(|(s, v)| (*s, v)).collect();
        let decided: Vec<(Slot, Value)> = self
            .owner_slots(owner, lo, to)
            .filter_map(|s| self.decided.get(&s).map(|v| (s, v.clone())))
            .collect();
        if decided
            .iter()
            .any(|(s, v)| listed.get(s).map_or(*v != Value::Noop, |l| *l != v))
        {
            let revoked_to = self.revoked(owner);
            // no more slots than an answer has
            let some = decided.into_iter().take(FETCH_BATCH).collect();
            self.answer(from, explicit(some));
            self.send(
                from,
                Msg::Nack {
                    ballot,
                    promised: ballot,
                    owner,
                    from: lo,
                    to,
                    revoked_to,
                },
            );
            return;
        }
        self.persist(WalRecord::Accept {
            ballot,
            owner,
            from: lo,
            to,
            values: values.clone(),
        });
        let seen = self.max_seen;
        self.apply_accept(ballot, owner, lo, to, &values);
        if self.max_seen > seen {
            self.claim_ahead(false);
        }
        self.send(
            from,
            Msg::AcceptedRange {
                ballot,
                owner,
                from: lo,
                to,
            },
        );
    }

    fn on_accepted_range(&mut self, from: NodeId, ballot: Ballot, owner: NodeId, lo: Slot) {
        let ring = self.table.at(lo);
        let Some(r) = self.revocations.get_mut(&(owner, lo)) else {
            return;
        };
        if r.ballot != ballot || r.phase != Phase::Accept {
            return;
        }
        r.got |= ring.bit(from);
        if (r.got.count_ones() as usize) < ring.majority {
            return;
        }
        let r = self
            .revocations
            .remove(&(owner, lo))
            .expect("revocation present");
        self.range_done = true;
        let decide = Msg::Decide {
            owner,
            from: lo,
            to: r.to,
            values: r.values.clone(),
        };
        for peer in self.members_at(lo) {
            // one with a full queue fetches the values
            if self.has_room(peer, &decide, FIRST) {
                self.send(peer, decide.clone());
            }
        }
        self.decide_range(owner, lo, r.to, r.values);
    }

    // ---- timers (r4 heartbeat, r6 revocation, catch-up) ----

    fn heartbeat_round(&mut self) {
        if !self.has_table() {
            self.ask_base();
            // the next answer, which asks for the file again, can be a long pause away
            let last = self.need_base.filter(|last| !last.named);
            if let Some(Need { lowest, .. }) = last
                && !self.donors(lowest).is_empty()
            {
                self.ask_file(lowest);
            }
            return;
        }
        self.claim_ahead(true);
        self.broadcast_heartbeat();
        self.retransmit_pending();
        self.fetch_if_behind();
        self.ask_base();
        if !self.silent() {
            self.revoke_unclaimed();
            self.revoke_below_seal();
            self.revoke_stuck_own();
            self.settle_uncertain();
        }
        self.revocation_timers();
    }

    fn retransmit_pending(&mut self) {
        for peer in self.others() {
            self.fill_owed(peer, false);
            self.send_owed(peer);
        }
    }

    /// a3: all that has no answer of the peer is owed to it. each round looks at all of it again, because a
    /// peer that starts anew begins with an empty list
    fn fill_owed(&mut self, peer: NodeId, new_link: bool) {
        let now = self.now;
        // on a standing link the first copy went out when it was sent, else it is in the list already
        let owed_since = |sent_at| match new_link {
            true => Owed::new(now),
            false => Owed {
                at: sent_at,
                times: 1,
            },
        };
        let other = self.peers.get_mut(&peer).expect("peer is a member");
        for (&s, p) in self.pending.range(other.cursor..) {
            let ring = self.table.at(s);
            let voted = self
                .slots
                .get(&s)
                .is_some_and(|st| st.votes & ring.bit(peer) != 0);
            if !voted && ring.has(peer) {
                let owed = other.owed.entry((s, What::Proposal));
                owed.or_insert(owed_since(p.sent_at));
            }
        }
        for (&(owner, lo), r) in &self.revocations {
            let bit = self.table.at(lo).bit(peer);
            if r.phase == Phase::Accept && bit != 0 && r.got & bit == 0 {
                let owed = other.owed.entry((lo, What::Accept(owner)));
                owed.or_insert(owed_since(r.sent_at));
            }
        }
    }

    /// a3: what is owed to the peer and due goes out as far as there is room, first what went out least often
    /// and then the lowest slot. that alone lets a stream of first copies hold up a repeat for ever, so the
    /// lowest slot of all, which holds up the others, goes ahead after `PATIENCE`. while it finds no room
    /// then, nothing else with values goes to the peer, so it goes in the first round after the queue has
    /// come down. it rests after each copy, so the others have their turn too.
    ///
    /// the answer to a question waits in the same way from the start, and so does the promise for the slot at
    /// the cursor of the peer. the three take turns in this order, and the one that found no room begins the
    /// next round, so none of them can hold up another one for ever. a turn lasts until the queue is down to
    /// what `Peer::takes` asks for this message, and a round: an eighth of the link, less for a message of more
    /// than five eighths, and a 64th for the largest. the longest waits, with the own turn: three turns for the
    /// answer, three for the promise since the cursor of the peer stands at its slot, and `PATIENCE` and three
    /// for the lowest slot
    fn send_owed(&mut self, peer: NodeId) {
        let (me, now) = (self.cfg.me, self.now);
        let (base, share) = (self.base, self.cfg.link_bytes / AGAIN);
        let other = self.peers.get_mut(&peer).expect("peer is a member");
        let cursor = other.cursor;
        other.owed.retain(|(s, what), _| match what {
            What::Proposal => {
                let bit = self.table.at(*s).bit(peer);
                let voted = self.slots.get(s).is_some_and(|st| st.votes & bit != 0);
                *s >= cursor && !voted && self.pending.contains_key(s)
            }
            What::Accept(owner) => {
                let bit = self.table.at(*s).bit(peer);
                let r = self.revocations.get(&(*owner, *s));
                r.is_some_and(|r| r.phase == Phase::Accept && bit != 0 && r.got & bit == 0)
            }
            What::Answer | What::Promise(_) => true,
        });
        self.place_prepares(peer);
        let stops = self.stands_at(peer);
        let stops = stops.map(|(place, owner)| (place, What::Promise(owner)));
        let other = self.peers.get_mut(&peer).expect("peer is a member");
        // these need no room, so they neither wait nor hold up others
        let no_values = |s: Slot, what: What| match what {
            What::Proposal | What::Promise(_) => false,
            What::Accept(owner) => self.revocations[&(owner, s)].values.is_empty(),
            // the log was cut while the question waited
            What::Answer => s < base,
        };
        let is_due =
            |o: &Owed| o.times == 0 || now.saturating_sub(o.at) >= self.cfg.wait(o.times - 1);
        let old = self.cfg.lease_ms.saturating_mul(PATIENCE);
        // a question of the peer holds up nothing here
        let holds_up = |s: Slot, what: What| what != What::Answer && !no_values(s, what);
        let lowest = other.owed.iter().find(|((s, w), _)| holds_up(*s, *w));
        let lowest = lowest.filter(|(_, o)| now.saturating_sub(o.at) >= old);
        let lowest = lowest.map(|(key, _)| *key);
        // the other ranges of that owner come next, so they go along as far as there is room
        let same_owner = |what: What| stops.is_some_and(|(_, first)| first == what);
        let begins = match other.waits {
            Waits::Answer => 1,
            Waits::Promise => 2,
            _ => 0,
        };
        let circle = |place: u8| Turn::Circle((place + 3 - begins) % 3);
        let turn = |s: Slot, what: What| match what {
            _ if no_values(s, what) => Turn::NeedsNoRoom,
            _ if lowest == Some((s, what)) => circle(0),
            What::Answer => circle(1),
            What::Promise(_) if same_owner(what) => circle(2),
            What::Promise(_) => Turn::LaterPromise,
            _ => Turn::Other,
        };
        let owed = other.owed.iter().filter(|(_, o)| is_due(o));
        let owed = owed.map(|(&key, o)| (key, o.times));
        let waiting = other.prepares.iter();
        let owed = owed.chain(waiting.map(|(&place, k)| ((place, What::Promise(k.owner)), 0)));
        let due = owed.map(|((s, what), times)| (turn(s, what), times, s, what));
        let mut due: Vec<(Turn, u32, Slot, What)> = due.collect();
        due.sort_unstable();
        other.waits = Waits::Nothing;
        for (_, times, s, what) in due {
            let (msg, vote) = match what {
                What::Proposal => {
                    let [propose, vote] = proposal(me, s, &self.pending[&s]);
                    (propose, Some(vote))
                }
                What::Accept(owner) => (self.revocations[&(owner, s)].accept(owner, s), None),
                What::Answer if s < base => (Msg::Compacted { base }, None),
                What::Answer => (explicit(answer_from(&self.decided, s, share)), None),
                What::Promise(_) => {
                    let kept = self.peers[&peer].prepares[&s];
                    // by the rules for one that comes now: one that went out in this round can change the answer
                    let Some(promise) = self.promise_for(peer, kept) else {
                        let other = self.peers.get_mut(&peer).expect("peer is a member");
                        other.prepares.remove(&s);
                        continue;
                    };
                    (promise, None)
                }
            };
            let bytes = value_bytes_of(&msg);
            let other = self.peers.get_mut(&peer).expect("peer is a member");
            if bytes > 0 && !other.takes(bytes, share, self.cfg.link_bytes) {
                other.waits = match what {
                    _ if lowest == Some((s, what)) => Waits::Lowest,
                    What::Answer => Waits::Answer,
                    _ if stops == Some((s, what)) => Waits::Promise,
                    // it holds no turn, and one of the circle can stand behind it
                    What::Promise(_) => continue,
                    _ if times == 0 => Waits::First,
                    _ => Waits::Nothing,
                };
                break;
            }
            match what {
                What::Answer => {
                    other.owed.remove(&(s, what));
                    self.send(peer, msg);
                }
                What::Promise(_) => {
                    other.prepares.remove(&s);
                    self.give_promise(peer, msg);
                }
                What::Proposal | What::Accept(_) => {
                    let times = times + 1;
                    other.owed.insert((s, what), Owed { at: now, times });
                    self.send(peer, msg);
                }
            }
            if let Some(vote) = vote {
                self.send(peer, vote);
            }
        }
    }

    fn others(&self) -> Vec<NodeId> {
        let others = self.peers.keys().copied();
        others.filter(|p| *p != self.cfg.me).collect()
    }

    /// it never went out to this peer
    fn owe(&mut self, peer: NodeId, s: Slot, what: What) {
        let other = self.peers.get_mut(&peer).expect("peer is a member");
        other.owed.insert((s, what), Owed::new(self.now));
        if other.waits == Waits::Nothing {
            other.waits = Waits::First;
        }
    }

    /// a3: whether a message goes into the queue of the link now, by its share of what the link holds. a first
    /// copy does not go past an older one that waits, and nothing goes past a lowest slot, an answer
    /// or a promise that waits
    fn has_room(&mut self, peer: NodeId, msg: &Msg, share: usize) -> bool {
        let bytes = value_bytes_of(msg);
        let limit = self.cfg.link_bytes / share;
        let other = self.peers.get_mut(&peer).expect("peer is a member");
        let turn = match other.waits {
            Waits::Nothing => true,
            Waits::First => share == AGAIN,
            Waits::Lowest | Waits::Answer | Waits::Promise => false,
        };
        bytes == 0 || turn && other.takes(bytes, limit, self.cfg.link_bytes)
    }

    /// values for a proposal or an accept of the peer, which comes again when they do not
    fn answer(&mut self, peer: NodeId, msg: Msg) {
        if self.has_room(peer, &msg, AGAIN) {
            self.send(peer, msg);
        }
    }

    /// a3: one question at a time, so that the answers do not pile up in the queue of the link
    fn ask(&mut self, peer: NodeId, from: Slot, times: u32) {
        let at = self.now;
        self.fetch = Some(Fetch {
            peer,
            from,
            at,
            times,
        });
        self.send(peer, Msg::Fetch { from });
    }

    /// asks the peer that is furthest ahead among those that hold the slot at the cursor
    fn fetch_if_behind(&mut self) {
        // r16: a removed node needs nothing from its end on
        if self.cursor >= self.end {
            self.need_base = None;
            return;
        }
        let ahead: Vec<NodeId> = self.ahead().collect();
        let best = ahead
            .iter()
            .copied()
            .filter(|&p| self.peers[&p].base <= self.cursor)
            .max_by_key(|&p| (self.peers[&p].cursor, std::cmp::Reverse(p)));
        if let Some(best) = best
            && self.fetch_mark == Some(self.cursor)
        {
            // an answer that is late can still come, also when a slot of it was decided meanwhile
            let open = self.fetch.filter(|f| f.peer == best);
            let due = open.is_none_or(|f| self.now.saturating_sub(f.at) >= self.cfg.wait(f.times));
            if due {
                let again = self.fetch.filter(|f| f.from == self.cursor);
                self.ask(best, self.cursor, again.map_or(0, |f| f.times + 1));
            }
        }
        self.fetch_mark = Some(self.cursor);
        // no file is of use to an arbiter (`behind_bases`), and a new node that has started again does not know what
        // it is before somebody has told it (`ask_base`)
        if ahead.is_empty() || best.is_some() || self.kind() != Some(Kind::Data) {
            self.need_base = None;
        } else {
            self.ask_file(self.cursor + 1);
        }
    }

    fn ahead(&self) -> impl Iterator<Item = NodeId> {
        let others = self.view.iter().copied().filter(|p| *p != self.cfg.me);
        others.filter(|p| self.peers[p].cursor > self.cursor)
    }

    /// for an arbiter that no log of its view can bring further: the lowest base there. until its jump
    /// (`jump_target`) it waits, votes at the head and keeps what it accepts
    pub fn behind_bases(&self) -> Option<Slot> {
        if !self.arbiter() || self.cursor >= self.end {
            return None;
        }
        let lowest = self.ahead().map(|p| self.peers[&p].base).min();
        lowest.filter(|base| *base > self.cursor)
    }

    /// at once, and then each suspect_ms. a peer without a file, as an arbiter, can be heard before the first one that
    /// has it, and that one does not wait
    pub(crate) fn ask_file(&mut self, lowest: Slot) {
        let donors = self.donors(lowest);
        let named = !donors.is_empty();
        let waits = |last: Need| {
            (last.named || !named) && self.now.saturating_sub(last.at) < self.cfg.suspect_ms
        };
        if !self.need_base.is_some_and(waits) {
            let at = self.now;
            self.need_base = Some(Need { at, lowest, named });
            self.out.push(Output::NeedBase { lowest, donors });
        }
    }

    /// the peers of the view that have a base file at or above this slot, by their last heartbeats
    pub fn donors(&self, lowest: Slot) -> Vec<(NodeId, Slot)> {
        let others = self.view.iter().filter(|&&p| p != self.cfg.me);
        others
            .filter_map(|&p| Some((p, self.peers[&p].have?)))
            .filter(|(_, have)| *have >= lowest)
            .collect()
    }

    /// r15: the lowest id among the voters of the view that can do it revokes. such a voter
    /// - is born;
    /// - hears a majority: else it decides nothing, and all others would wait for it;
    /// - is not far behind: less than a window below the cursor of the node that judges, or, for this node
    ///   itself, below the highest one that a voter of the view reports. else it cannot start at the head;
    /// - is able: its cursor is at or above every base of the view. one that is behind has to fetch a base
    ///   file first and would hold up the writes of all until then.
    ///
    /// two nodes can judge differently for a moment and both revoke; their ballots order them. the voters are
    /// those of the ring at the cursor: no range that rests on the duty goes beyond it
    fn has_duty(&self) -> bool {
        let me = self.cfg.me;
        let top = self.top_base();
        // what a peer said on its last link too, so that a reset moves the duty nowhere. but a hello of a
        // voter that is not born takes it away
        let word = |p: NodeId| {
            let peer = &self.peers[&p];
            let word = peer
                .word
                .filter(|_| peer.heartbeat_seen || !peer.says_silent());
            word.map(|(_, standing)| standing)
        };
        let voters = self.table.at(self.cursor).voters.iter().copied();
        let present: Vec<NodeId> = voters.filter(|p| self.view.contains(p)).collect();
        let peers = present.iter().filter(|&&p| p != me);
        let highest = peers.filter_map(|&p| word(p)).map(|w| w.cursor).max();
        let first = present.iter().find(|&&p| {
            let (standing, head) = if p == me {
                (Some(self.standing()), highest.unwrap_or(0))
            } else {
                (word(p), self.cursor)
            };
            self.can_choose(p)
                && standing.is_some_and(|w| {
                    w.votes() && head < w.cursor.saturating_add(self.lead()) && top <= w.cursor
                })
        });
        first == Some(&me)
    }

    /// a learner begins at a high base and gives no promise anywhere, so it ends no revocation
    fn has_base(&mut self, peer: NodeId, base: Slot) {
        if self.is_asked(peer) {
            self.stop_revocations_below(base);
        }
    }

    /// a revocation that starts below a base cannot end, because the node with that base gives no
    /// promise. all of its owner stop, and the next range starts at the cursor again: else no range
    /// would cover the slots from there to the old end
    fn stop_revocations_below(&mut self, base: Slot) {
        let owners: BTreeSet<NodeId> = self
            .revocations
            .keys()
            .filter(|(_, lo)| *lo < base)
            .map(|(owner, _)| *owner)
            .collect();
        self.revocations
            .retain(|(owner, _), _| !owners.contains(owner));
        for owner in owners {
            self.revoke_end.insert(owner, self.cursor);
        }
    }

    /// r6, r15: revokes the undecided slots of each owner that no majority hears
    fn revoke_unclaimed(&mut self) {
        // the seal goes up to the start of the pending ring, and nothing above it can be delivered yet
        if self.pending_start().is_some() {
            return;
        }
        let owners = self.table.at(self.cursor).owners.iter().copied();
        let owners: Vec<NodeId> = owners.filter(|&j| self.is_lost(j)).collect();
        if owners.is_empty() || !self.has_duty() {
            return;
        }
        let window = self.revoke_window(self.cursor);
        for j in owners {
            let target = self.cursor.max(self.max_seen.map_or(0, |m| m + 1)) + window;
            let target = target.min(self.window_end());
            // one range in each call has no limit. else a ring with long ways and many writes waits for the answers
            let room = SEAL_BURST.saturating_sub(self.open_ranges(j)).max(1);
            for _ in 0..room {
                let end = self.revoke_end.get(&j).copied().unwrap_or(0);
                let lo = if end <= self.cursor {
                    self.cursor
                } else if target >= end + window / 2 {
                    end
                } else {
                    break;
                };
                let to = target.min(lo.saturating_add(window));
                let Some(to) = self.start_revocation(j, lo, to) else {
                    break;
                };
                self.revoke_end.insert(j, to);
            }
        }
    }

    /// those of a seal and those of an owner that no majority hears count together
    fn open_ranges(&self, owner: NodeId) -> usize {
        let ranges = (owner, 0)..=(owner, Slot::MAX);
        self.revocations.range(ranges).count()
    }

    fn is_lost(&self, j: NodeId) -> bool {
        j != self.cfg.me && !self.can_choose(j)
    }

    /// r15: whether a majority can choose what the owner proposes, as this node knows. an owner that it hears
    /// says so itself. of another one the voters of the view tell: when a majority hears the owner, one of them
    /// is in each other majority. so a node with a majority is never wrong for longer than the lists are
    /// under way. who said nothing yet on the present link hears everybody
    fn can_choose(&self, owner: NodeId) -> bool {
        let ring = self.table.at(self.cursor);
        if owner == self.cfg.me {
            return self.born && peers::reaches_majority(owner, &self.hears(), ring);
        }
        if self.view.contains(&owner) {
            let peer = &self.peers[&owner];
            // its hello is enough: it can stop before its first heartbeat, and come back again and again
            return !peer.says_silent() && !peer.alone;
        }
        let mut others = ring.voters.iter().filter(|p| **p != self.cfg.me);
        others.any(|p| {
            let list = self.peers.get(p).filter(|_| self.view.contains(p));
            list.is_some_and(|p| {
                let said = p.hears.as_deref();
                said.is_none_or(|list| peers::says_served(list, owner))
            })
        })
    }

    /// the driver of a seal: below a ring change that is pending it revokes
    /// the slots of an owner without a claim, and after SEAL_GRACE those of every owner, this node included, one
    /// period in a range, SEAL_BURST ranges at a time. what a voter accepted there stays, as in each revocation
    fn revoke_below_seal(&mut self) {
        let Some(end) = self.sealed_start() else {
            return;
        };
        let grace = self.cfg.heartbeat_ms.saturating_mul(SEAL_GRACE);
        let late = self.now.saturating_sub(self.sealed_at) >= grace;
        let ring = self.table.at(self.cursor);
        let owners = ring.owners.iter().copied();
        let owners: Vec<NodeId> = owners.filter(|j| late || self.is_lost(*j)).collect();
        if owners.is_empty() || !self.has_duty() {
            return;
        }
        let period = ring.period();
        let top = self.window_end().min(self.table.ring_end(self.cursor));
        let end = end.min(top);
        for j in owners {
            let mut open = self.open_ranges(j);
            let from = self
                .revoke_end
                .get(&j)
                .copied()
                .unwrap_or(0)
                .max(self.cursor);
            for s in self.owner_slots(j, from, end) {
                if open >= SEAL_BURST {
                    break;
                }
                let to = end.min(s + period);
                let last = self.revocations.range((j, 0)..=(j, s)).next_back();
                let covered = last.is_some_and(|(_, r)| s < r.to);
                if !covered && !self.settled(s) {
                    if self.start_revocation(j, s, to).is_none() {
                        break;
                    }
                    open += 1;
                }
                self.revoke_end.insert(j, to);
            }
        }
    }

    /// own slot at the cursor stuck past suspect_ms (nacked proposal, lost state after a wal-less
    /// restart, a revoker that died midway): settle it with classic paxos at a higher ballot. a proposal of
    /// this life without a nack is not stuck: its votes are on the way, and each of them waits for a sync
    /// or two. it gets as long as the lease allows a peer to be silent, and the time before it was proposed
    /// does not count
    fn revoke_stuck_own(&mut self) {
        let c = self.cursor;
        let me = self.cfg.me;
        let on_the_way = self.pending.get(&c).filter(|p| p.live && !p.nacked);
        let (since, patience) = match on_the_way {
            Some(p) => (self.cursor_moved.max(p.began), self.cfg.lease_ms),
            None => (self.cursor_moved, self.cfg.suspect_ms),
        };
        // below a base of the view the slot is decided: fetch it
        if self.owner(c) != me
            || c < self.top_base()
            || self.now.saturating_sub(since) <= patience
            || !self.max_seen.is_some_and(|m| m >= c)
            || self
                .revocations
                .iter()
                .any(|((o, lo), r)| *o == me && *lo <= c && c < r.to)
        {
            return;
        }
        // learned records are lazy, so a whole-cluster power loss can leave a run of own
        // holes; settle a burst of windows at once rather than one window per suspect_ms
        let end = self.bound.max(c + 1);
        for (from, to) in self.ranges(c, end).take(STUCK_BURST).collect::<Vec<_>>() {
            let busy = self
                .revocations
                .iter()
                .any(|((o, lo), r)| *o == me && *lo < to && from < r.to);
            if !busy && self.owner_slots(me, from, to).any(|s| !self.settled(s)) {
                self.start_revocation(me, from, to);
            }
        }
    }

    /// settle the uncertain own slots at a higher ballot, a window at a time; once all
    /// are decided this node claims and proposes from above them again
    fn settle_uncertain(&mut self) {
        let Some((lo, hi)) = self.uncertain else {
            return;
        };
        let me = self.cfg.me;
        let top = self.top_base();
        let mut settled = true;
        for (from, to) in self.ranges(lo, hi).collect::<Vec<_>>() {
            if self.owner_slots(me, from, to).all(|s| self.settled(s)) {
                continue;
            }
            settled = false;
            // the slots below a base of the view are decided: this node fetches them
            self.start_revocation(me, from.max(top), to);
        }
        if settled {
            self.uncertain = None;
            self.noop_from = self.noop_from.max(hi);
        }
    }

    fn new_ballot(&mut self) -> Ballot {
        self.max_round += 1;
        // the round must stay used after a restart even where we abstain and persist no promise
        if let Some(fence) = self.fence {
            let round = self.max_round;
            self.persist(WalRecord::Joined { fence, round });
        }
        Ballot {
            round: self.max_round,
            node: self.cfg.me,
        }
    }

    /// the one place where a revocation begins. returns the end of the range that starts at lo now, or none
    /// when nothing may start there: no slot in the window, or no majority that could end it (r15). the
    /// range is cut at the window, at the next ring (r9), and at the fence of this node where it abstains
    /// (a12): the owner
    /// claims its slots up to the end of the range, and without a promise of this node only the fence
    /// outlives a crash
    fn start_revocation(&mut self, owner: NodeId, lo: Slot, to: Slot) -> Option<Slot> {
        if let Some(r) = self.revocations.get(&(owner, lo)) {
            return Some(r.to);
        }
        let mut to = to.min(self.window_end()).min(self.table.ring_end(lo));
        if lo >= to || !self.active_majority(lo) {
            return None;
        }
        if let Some(fence) = self.fence
            && owner != self.cfg.me
            && !self.votes(owner, lo, to)
        {
            to = to.min(fence);
        }
        let ballot = self.new_ballot();
        let r = Revocation {
            ballot,
            ring: self.table.at(lo).config.ring,
            to,
            phase: Phase::Prepare,
            got: 0,
            sent_at: self.now,
            times: 0,
            began: self.now,
            // two periods of the repetition
            quiet_limit: quiet_limit(&self.cfg, self.cfg.heartbeat_ms.saturating_mul(4)),
            best: BTreeMap::new(),
            values: Vec::new(),
        };
        self.revocations.insert((owner, lo), r);
        self.revocations_started += 1;
        self.broadcast_prepare(owner, lo);
        Some(to)
    }

    pub fn revocations_started(&self) -> u64 {
        self.revocations_started
    }

    fn revocation_timers(&mut self) {
        let keys: Vec<(NodeId, Slot)> = self.revocations.keys().copied().collect();
        for key @ (owner, lo) in keys {
            let r = &self.revocations[&key];
            let to = r.to;
            if self
                .owner_slots(owner, lo.max(self.cursor), to)
                .all(|s| self.settled(s))
            {
                self.revocations.remove(&key);
                self.range_done = true;
                continue;
            }
            let resend = self.now.saturating_sub(r.sent_at) >= self.cfg.wait(r.times);
            let (phase, got) = (r.phase, r.got);
            match phase {
                // r15: a new ballot needs the majority again. without it the range rests on
                Phase::Backoff { until, .. } if self.now >= until && self.active_majority(lo) => {
                    let ballot = self.new_ballot();
                    let r = self.revocations.get_mut(&key).expect("revocation present");
                    r.ballot = ballot;
                    r.phase = Phase::Prepare;
                    r.got = 0;
                    r.best.clear();
                    r.sent_at = self.now;
                    r.times = 0;
                    r.began = self.now;
                    r.quiet_limit = quiet_limit(&self.cfg, r.quiet_limit.saturating_mul(2));
                    self.broadcast_prepare(owner, lo);
                }
                Phase::Prepare | Phase::Accept if resend => {
                    let r = self.revocations.get_mut(&key).expect("revocation present");
                    r.sent_at = self.now;
                    r.times += 1;
                    let msg = match phase {
                        Phase::Prepare => r.prepare(owner, lo),
                        _ => r.accept(owner, lo),
                    };
                    let me = self.cfg.me;
                    let ring = self.table.at(lo);
                    let voters = ring.voters.iter().copied();
                    let silent = voters.filter(|&p| got & ring.bit(p) == 0);
                    // the accepts of the others are owed to them
                    let silent = silent.filter(|&p| p == me || phase == Phase::Prepare);
                    for p in silent.collect::<Vec<NodeId>>() {
                        self.send(p, msg.clone());
                    }
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! a genesis whose ids are not the positions 0..n of the members: an id taken for an index,
    //! or for the bit of a voter, gives another node or overflows the bitmap

    use super::*;
    use crate::config::First;
    use valkeyraft_proto::{EntryKind, Kind, Mode};

    mod ahead;
    mod changes;
    mod noops;
    mod relay;
    mod revocation;

    const IDS: [NodeId; 3] = [70, 200, 900];

    fn state(ids: &[NodeId], learners: &[NodeId]) -> ConfigState {
        let mut state = ConfigState::genesis(ids.len() as u8);
        for (member, &id) in state.members.iter_mut().zip(ids) {
            member.id = id;
            member.voting = !learners.contains(&id);
        }
        state.next_id = ids.last().map_or(0, |id| id.saturating_add(1));
        state
    }

    fn config(me: NodeId, state: ConfigState) -> CoreConfig {
        let mut cfg = CoreConfig::new(me, 3);
        cfg.base.current = state;
        cfg.pair_first = true;
        cfg
    }

    fn entry(origin: NodeId) -> Entry {
        Entry {
            id: EntryId {
                origin,
                incarnation: 1,
                seq: 1,
            },
            ts_ms: 0,
            seed: 0,
            db: 0,
            kind: EntryKind::Cmd,
            mode: Mode::Quorum,
            keys: Vec::new(),
            cmds: Vec::new(),
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        }
    }

    #[test]
    fn lookups_of_a_table_with_sparse_ids() {
        // node 1 is a member that neither votes nor owns, in front of those that do
        let mut table = state(&[1, 70, 200, 900], &[1]);
        table.members[3].kind = Kind::Arbiter;
        let core = Core::rebuild(config(70, table.clone()), None, []);
        for slot in 0..100 {
            assert_eq!(Some(core.owner(slot)), table.owner(slot));
        }
        assert_eq!(core.table.at(0).majority, 2);
        let bits = [1, 70, 200, 900, 2].map(|id| core.table.at(0).bit(id));
        assert_eq!(bits, [0, 1, 2, 4, 0]);
        assert_eq!(core.own_at_or_after(70, 3), 4);
        assert_eq!(core.owner_slots(200, 0, 7).collect::<Vec<_>>(), [1, 3, 5]);
        for no_owner in [1, 900, 2] {
            assert_eq!(core.owner_slots(no_owner, 0, 100).next(), None);
        }
        assert_eq!(core.revoke_window(0), 1024);
        let mut unset = config(70, table);
        unset.revoke_window = None;
        assert_eq!(Core::rebuild(unset, None, []).revoke_window(0), 2);
    }

    #[test]
    fn a_member_that_does_not_vote_counts_in_no_majority() {
        let table = state(&[1, 70, 200, 900], &[1]);
        let log = [WalRecord::joined(0, 0), WalRecord::Born];
        let mut core = Core::rebuild(config(70, table), None, log);
        let heartbeat = Msg::Heartbeat(beat(0, Some(0)));
        core.on_message(10_000, 1, heartbeat.clone());
        assert!(!core.has_quorum(10_000));
        core.on_message(10_000, 200, heartbeat);
        assert!(core.has_quorum(10_000));
        core.drain();
        core.synced();
        core.propose(10_000, entry(70));
        core.drain();
        core.synced();
        let accepted = Msg::Accepted {
            slot: 0,
            ballot: Ballot::implicit(70),
            skip: Skip::default(),
        };
        core.on_message(10_000, 1, accepted.clone());
        assert_eq!(core.cursor(), 0);
        core.on_message(10_000, 200, accepted);
        assert_eq!(core.cursor(), 1);
    }

    /// the base of a peer, the donors, the able nodes and the ends of ranges go by id
    #[test]
    fn a_base_a_file_and_a_fence_with_sparse_ids() {
        let peer = |cursor, base| {
            let said = Heartbeat {
                cursor,
                base,
                have: (base > 0).then_some(cursor),
                joined: true,
                born: true,
                fence: Some(0),
                ..Heartbeat::default()
            };
            Msg::Heartbeat(without(200, said))
        };
        let mut cfg = config(70, state(&IDS, &[]));
        cfg.revoke_window = Some(3);
        let file = ConfigBase {
            at: 20,
            ..cfg.base.clone()
        };
        // slot 1 of node 200 lies below the fence, so node 70 abstains there
        let mut core = Core::rebuild(cfg, None, [WalRecord::joined(2, 0), WalRecord::Born]);
        core.tick(0);
        core.on_message(601, 900, peer(20, 10));
        core.drain();
        core.tick(660);
        let out = core.drain();
        let need = Output::NeedBase {
            lowest: 1,
            donors: vec![(900, 20)],
        };
        assert!(out.contains(&need), "{out:?}");
        // behind the base of node 900 it has no duty
        let ranges = |out: Vec<Output>| -> Vec<(NodeId, Slot, Slot)> {
            let asked = out.into_iter().filter_map(|out| match out {
                Output::Send {
                    to: 900,
                    msg:
                        Msg::Prepare {
                            owner, from, to, ..
                        },
                    ..
                } => Some((owner, from, to)),
                _ => None,
            });
            asked.collect()
        };
        assert_eq!(ranges(out), []);
        core.install(661, file, Some(0));
        core.tick(720);
        assert_eq!((core.base(), core.cursor()), (20, 20));
        assert_eq!(ranges(core.drain()), [(200, 20, 23)]);

        // the others are a majority without it (r15)
        let mut cfg = config(70, state(&[70, 200, 300, 400, 900], &[]));
        cfg.revoke_window = Some(5);
        let mut core = Core::rebuild(cfg, None, [WalRecord::joined(2, 0), WalRecord::Born]);
        core.tick(0);
        for id in [300, 400, 900] {
            core.on_message(601, id, peer(0, 0));
        }
        core.tick(660);
        assert!(ranges(core.drain()).contains(&(200, 0, 2)));
    }

    pub(super) fn numbered(origin: NodeId, seq: u64) -> Entry {
        let mut entry = entry(origin);
        entry.id.seq = seq;
        entry
    }

    /// a heartbeat of a node that gives votes from its fence on, or that has not joined
    fn beat(cursor: Slot, fence: Option<Slot>) -> Heartbeat {
        Heartbeat {
            cursor,
            joined: fence.is_some(),
            born: fence.is_some(),
            fence,
            ..Heartbeat::default()
        }
    }

    /// a new process without a log and without a table
    const EMPTY: Life = Life {
        uid: 0,
        joined: false,
        born: false,
        first: None,
        lineage: None,
    };

    /// the birth list of a first state. the uid of a node is its id
    fn birth(first: &ConfigState) -> Birth {
        Birth {
            first: First::of(first, None),
            uids: first.voters().map(|m| (m.id, m.id.into())).collect(),
        }
    }

    /// a sender without a list hears whom the core hears
    fn hear(core: &mut Core, now: u64, from: NodeId, mut beat: Heartbeat) {
        core.enter(now);
        if beat.hears.is_empty() {
            let others = core.view.iter().filter(|p| **p != from);
            beat.hears = others.map(|p| (*p, peers::hears::NEUTRAL)).collect();
        }
        core.on_message(now, from, Msg::Heartbeat(beat));
    }

    /// the sender hears all members but this one
    fn without(lost: NodeId, beat: Heartbeat) -> Heartbeat {
        let others = [70, 200, 300, 400, 900].into_iter().filter(|p| *p != lost);
        let hears = others.map(|p| (p, peers::hears::NEUTRAL)).collect();
        Heartbeat { hears, ..beat }
    }

    /// one of IDS with a record that it joined at the fence, and more of its log
    fn member(
        me: NodeId,
        fence: Slot,
        wal: &[WalRecord],
        change: impl FnOnce(&mut CoreConfig),
    ) -> Core {
        let mut cfg = config(me, state(&IDS, &[]));
        change(&mut cfg);
        let joined = [WalRecord::joined(fence, 0), WalRecord::Born];
        let mut core = Core::rebuild(cfg, None, joined.into_iter().chain(wal.iter().cloned()));
        core.tick(0);
        core.drain();
        core
    }

    /// the ballots and ranges of the Prepares
    fn asked(out: &[Output]) -> BTreeSet<(Ballot, NodeId, Slot, Slot)> {
        let ranges = out.iter().filter_map(|out| match out {
            Output::Send {
                msg:
                    Msg::Prepare {
                        ballot,
                        owner,
                        from,
                        to,
                        ..
                    },
                ..
            } => Some((*ballot, *owner, *from, *to)),
            _ => None,
        });
        ranges.collect()
    }

    fn owners_asked(out: &[Output]) -> BTreeSet<NodeId> {
        asked(out).into_iter().map(|(_, owner, ..)| owner).collect()
    }

    /// the entries that got a slot, by their number
    fn placed(out: &[Output]) -> Vec<(u64, Slot)> {
        let slots = out.iter().filter_map(|out| match out {
            Output::Proposed { id, slot } => Some((id.seq, *slot)),
            _ => None,
        });
        slots.collect()
    }

    fn written(out: &[Output]) -> Vec<WalRecord> {
        let records = out.iter().filter_map(|out| match out {
            Output::Persist(record) => Some(record.clone()),
            _ => None,
        });
        records.collect()
    }

    fn last_beat(out: &[Output]) -> Heartbeat {
        let beats = out.iter().filter_map(|out| match out {
            Output::Send {
                msg: Msg::Heartbeat(beat),
                ..
            } => Some(beat.clone()),
            _ => None,
        });
        beats.last().expect("a heartbeat")
    }

    fn claimed_by(core: &mut Core, now: u64, from: NodeId, to: Slot) {
        let beat = Heartbeat {
            skip: Skip::new(0, to),
            ..beat(0, Some(0))
        };
        hear(core, now, from, beat);
    }

    #[test]
    fn a_core_starts_from_each_table_of_data_voters_and_names_the_fault_of_another() {
        let many: Vec<NodeId> = (1..=63).map(|n| n * 1000).collect();
        for ids in [&[70][..], &[70, 200], &IDS, &[1, 2, 5, 70], &many] {
            let core = Core::new(config(ids[0], state(ids, &[])));
            assert_eq!((core.cursor(), core.fence()), (0, None));
        }
        let mut dual = state(&IDS, &[]);
        dual.members[1].kind = Kind::Arbiter;
        for id in IDS {
            Core::new(config(id, dual.clone()));
        }
        let mut restored = config(70, state(&[70, 200], &[]));
        (restored.pair_first, restored.origin) = (false, Some([9; 16]));
        assert_eq!(check_table(&restored), Ok(()));
        let fault = |change: &dyn Fn(&mut CoreConfig)| {
            let mut cfg = config(70, state(&IDS, &[]));
            cfg.pair_first = false;
            change(&mut cfg);
            check_table(&cfg).expect_err("no start")
        };
        let of = |ids: &[NodeId]| {
            let table = state(ids, &[]);
            fault(&move |cfg| cfg.base.current = table.clone())
        };
        let with_arbiters = |ids: &[NodeId], arbiters: &[NodeId]| {
            let mut table = state(ids, &[]);
            for m in &mut table.members {
                m.kind = if arbiters.contains(&m.id) {
                    Kind::Arbiter
                } else {
                    Kind::Data
                };
            }
            fault(&move |cfg| cfg.base.current = table.clone())
        };
        let faults = [
            fault(&|cfg| cfg.base.at = 5),
            fault(&|cfg| cfg.base.current.epoch = 1),
            fault(&|cfg| cfg.base.current.start = 9),
            fault(&|cfg| cfg.base.current.ring = 1),
            fault(&|cfg| cfg.base.current.ring_start = 9),
            fault(&|cfg| cfg.base.pending = Some(cfg.base.current.clone())),
            fault(&|cfg| cfg.lead_override = Some(0)),
            fault(&|cfg| cfg.arbiter_log_bytes = 0),
            fault(&|cfg| cfg.base.current.members.clear()),
            of(&(1..=64).collect::<Vec<_>>()),
            of(&[70, 200]),
            with_arbiters(&[70], &[70]),
            with_arbiters(&[70, 200], &[200]),
            with_arbiters(&IDS, &[200, 900]),
            with_arbiters(&IDS, &IDS),
            with_arbiters(&[70, 200, 900, 901], &[70]),
            fault(&|cfg| cfg.base.current.members[1].voting = false),
            of(&[200, 70, 900]),
            of(&[70, 70, 900]),
            of(&[70, 200, NO_NODE]),
            of(&[71, 200, 900]),
            fault(&|cfg| cfg.base.current.next_id = 900),
        ];
        let named = [
            "not at slot 5 with",
            "epoch 1 from slot 0",
            "epoch 0 from slot 9",
            "ring 1 from slot 0",
            "ring 0 from slot 9",
            "a change of the configuration is pending",
            "a window of 0 slots",
            "no room for the log of an arbiter",
            "0 voters, not 1 to 63",
            "64 voters, not 1 to 63",
            "2 data voters alone",
            "an arbiter beside 0 data voters, not 2",
            "an arbiter beside 1 data voters, not 2",
            "2 arbiters, not 1",
            "3 arbiters, not 1",
            "an arbiter beside 3 data voters, not 2",
            "member 200 does not vote",
            "the ids [200, 70, 900] are not ascending",
            "the ids [70, 70, 900] are not ascending",
            "are not ascending ids of nodes",
            "node 70 is no member of [71, 200, 900]",
            "the next id is 900 beside [70, 200, 900]",
        ];
        for (fault, named) in faults.iter().zip(named) {
            assert!(fault.contains(named), "{fault} / {named}");
        }
    }

    #[test]
    #[should_panic(expected = "the core starts from no such table: 2 data voters alone")]
    fn recover_refuses_two_masters_without_an_arbiter() {
        let mut cfg = config(70, state(&[70, 200], &[]));
        cfg.pair_first = false;
        Core::recover(cfg, None, []);
    }

    /// dual 6.2
    #[test]
    fn votes_of_a_node_start_at_the_higher_of_its_fence_and_its_cursor() {
        let votes = |fence: Option<Slot>, cursor, c| {
            let joined = fence.is_some();
            Standing {
                joined,
                born: joined,
                fence,
                cursor,
                base: 0,
            }
            .has_votes(c)
        };
        assert!(!votes(None, 100, 100));
        // joined and not born, and the other way round
        for joined in [false, true] {
            let half = Standing {
                joined,
                born: !joined,
                fence: Some(0),
                cursor: 100,
                base: 0,
            };
            assert!(!half.has_votes(100));
        }
        // the slot in question is above the cursor of the node: a fence below, at and above it
        assert!(votes(Some(19), 10, 20) && votes(Some(20), 10, 20) && !votes(Some(21), 10, 20));
        // it is below the cursor: what the node has delivered hides nothing
        assert!(votes(Some(19), 20, 10) && votes(Some(20), 20, 10) && !votes(Some(21), 20, 10));
        // the start of a ring: it counts when it is above the cursor
        let ring_start = 16_384;
        assert!(votes(Some(ring_start), 0, ring_start));
        assert!(!votes(Some(ring_start + 1), 0, ring_start));
        assert!(!votes(Some(ring_start), 0, 0));
        assert!(votes(Some(0), 0, 0));
    }

    /// r7
    #[test]
    fn the_lease_counts_the_heartbeats_of_voters_that_have_votes() {
        let mut core = member(70, 0, &[], |_| {});
        assert!(!core.has_quorum(0));
        core.on_message(0, 200, Msg::Fetch { from: 0 });
        assert!(core.view().contains(&200) && !core.has_quorum(0));
        hear(&mut core, 0, 200, beat(0, None));
        assert!(!core.has_quorum(0));
        hear(&mut core, 0, 200, beat(4, Some(5)));
        assert!(!core.has_quorum(0));
        hear(&mut core, 0, 200, beat(5, Some(5)));
        assert!(core.has_quorum(1_500) && !core.has_quorum(1_501));
        assert_eq!([1_500, 1_501].map(|now| core.quorum_votes(now)), [2, 1]);
        // another message is no heartbeat
        core.on_message(1_000, 200, Msg::Fetch { from: 0 });
        assert!(!core.has_quorum(1_501));

        // the node itself is behind its fence, so it takes both others
        let mut core = member(70, 5, &[], |_| {});
        assert_eq!(core.quorum_votes(0), 0);
        hear(&mut core, 0, 200, beat(0, Some(0)));
        assert!(!core.has_quorum(0));
        assert_eq!(core.quorum_votes(0), 1);
        hear(&mut core, 0, 900, beat(0, Some(0)));
        assert!(core.has_quorum(0));
        assert_eq!(core.quorum_votes(0), 2);
    }

    /// r6, r7: a heartbeat that came at 100 is handled at 1_400. it proves that its sender lived at 100
    #[test]
    fn a_message_that_waited_counts_from_its_arrival() {
        let mut core = member(70, 0, &[], |_| {});
        let beat = || Msg::Heartbeat(beat(0, Some(0)));
        core.on_message_at(1_400, 100, 200, beat());
        assert!(core.has_quorum(1_600) && !core.has_quorum(1_601));
        assert!(!core.view().contains(&200));
        // no clock of a caller takes it past the present
        core.on_message_at(1_450, 9_000, 200, beat());
        assert!(core.has_quorum(2_950) && !core.has_quorum(2_951));
        assert!(core.view().contains(&200));
    }

    /// r6: the frames of node 200 wait while this node stands still. that keeps it in the view and proves
    /// nothing for the lease (r7)
    #[test]
    fn a_waiting_message_keeps_its_sender_in_the_view_only() {
        let mut core = member(70, 0, &[], |_| {});
        for id in [200, 900] {
            hear(&mut core, 0, id, beat(0, Some(0)));
        }
        core.heard(200, 1_300);
        core.heard(200, 1_200);
        core.tick(1_800);
        assert!(core.view().contains(&200) && !core.view().contains(&900));
        assert!(!core.has_quorum(1_800));
        core.tick(1_801);
        assert!(!core.view().contains(&200));
    }

    /// the bit of this node says that it accepted the ballot of the owner, so no other ballot of round 0 sets
    /// it, and none gets into the log
    #[test]
    fn only_the_ballot_of_the_owner_is_a_vote_of_round_0() {
        for node in [200, 900] {
            let ballot = Ballot::implicit(node);
            let mut core = member(70, 0, &[], |_| {});
            core.apply_accept(ballot, 200, 1, 2, &[]);
            assert_eq!(core.slots[&1].votes != 0, node == 200);
        }
        for round in [0, 1] {
            let ballot = Ballot { round, node: 900 };
            let (owner, from, to, ring) = (200, 1, 2, 0);
            for msg in [
                Msg::Prepare {
                    ballot,
                    owner,
                    from,
                    to,
                    ring,
                },
                Msg::Accept {
                    ballot,
                    owner,
                    from,
                    to,
                    values: vec![],
                    ring,
                },
            ] {
                let mut core = member(70, 0, &[], |_| {});
                core.on_message(1, 900, msg);
                let out = core.drain();
                let voted = |out: &Output| match out {
                    Output::Persist(rec) => !rec.learned(),
                    _ => false,
                };
                assert_eq!(out.iter().any(voted), round == 1, "{out:?}");
            }
        }
    }

    /// a3: a link closes when it gets more than it can hold. what the peer needs first goes first
    #[test]
    fn a_new_link_carries_the_heartbeat_and_the_votes_before_the_proposals() {
        let mut core = member(70, 0, &[], |_| {});
        hear(&mut core, 1, 200, beat(0, Some(0)));
        for seq in 1..=3 {
            core.propose(1, numbered(70, seq));
        }
        let propose = Msg::Propose {
            slot: 10,
            value: Value::Entry(numbered(200, 1).into()),
            skip_from: 10,
            ring: 0,
        };
        core.on_message(2, 200, propose);
        core.drain();
        core.on_link_up(3, 900);
        let kinds = core.drain().into_iter().filter_map(|out| match out {
            Output::Send { to: 900, msg, .. } => Some(match msg {
                Msg::Heartbeat(_) => "heartbeat",
                Msg::Accepted { slot: 10, .. } => "vote",
                Msg::Propose { .. } => "propose",
                Msg::Accepted { .. } => "owner's vote",
                msg => panic!("{msg:?}"),
            }),
            _ => None,
        });
        let kinds: Vec<&str> = kinds.collect();
        assert_eq!(kinds[..3], ["heartbeat", "vote", "propose"], "{kinds:?}");
        assert_eq!(kinds[2..], ["propose", "owner's vote"].repeat(3));
    }

    /// a3: what of the messages to this peer carries values: its kind and its first slot
    fn values_to(out: &[Output], peer: NodeId) -> Vec<(char, Slot)> {
        let sent = out.iter().filter_map(|out| match out {
            Output::Send { to, msg, .. } if *to == peer && value_bytes_of(msg) > 0 => Some(msg),
            _ => None,
        });
        let slots = sent.map(|msg| match msg {
            Msg::Propose { slot, .. } => ('p', *slot),
            Msg::Accept { from, .. } => ('a', *from),
            Msg::Decide { from, .. } => ('d', *from),
            Msg::Promise { from, .. } => ('r', *from),
            Msg::Entries { entries, noops } => {
                let slots = entries.iter().map(|(s, _)| *s);
                let first = slots.chain(noops.iter().map(|(from, _)| *from)).min();
                ('e', first.expect("a value"))
            }
            msg => panic!("{msg:?}"),
        });
        slots.collect()
    }

    /// links that hold 64 of the entries here: up to nine in the queue go again, up to 33 for the first time
    fn small_links(cfg: &mut CoreConfig) {
        cfg.link_bytes = 64 * VALUE_BYTES;
    }

    /// node 70 with this many open proposals. node 200 answers nothing, and 900 has no link
    fn with_open(count: u64) -> Core {
        let mut core = member(70, 0, &[], small_links);
        hear(&mut core, 1, 200, beat(0, Some(0)));
        for seq in 1..=count {
            core.propose(1, numbered(70, seq));
        }
        core
    }

    #[test]
    fn open_proposals_go_to_a_new_link_as_there_is_room() {
        let mut core = with_open(72);
        core.drain();
        core.on_link_up(2, 900);
        let own = |from: u64, to: u64| (from..to).map(|n| ('p', 3 * n)).collect::<Vec<_>>();
        assert_eq!(values_to(&core.drain(), 900), own(0, 9));
        let mut round = |now, waiting: usize| {
            core.set_queued(900, waiting * VALUE_BYTES);
            core.tick(now);
            values_to(&core.drain(), 900)
        };
        assert_eq!(round(50, 9), []);
        assert_eq!(round(100, 8), own(9, 10));
        // the first ones are due again, but the others have never gone
        assert_eq!(round(150, 0), own(10, 19));
        for (n, now) in (200..=450).step_by(50).enumerate() {
            let from = 19 + 9 * n as u64;
            assert_eq!(round(now, 0)[0], ('p', 3 * from % 216), "{now}");
        }
    }

    /// a3: a repeat gives way to what never went out, and holds up nothing new while it waits
    #[test]
    fn a_value_that_never_went_out_goes_before_a_repeat() {
        let mut core = with_open(34);
        assert_eq!(values_to(&core.drain(), 900).len(), 33);
        core.set_queued(900, 8 * VALUE_BYTES);
        core.tick(150);
        assert_eq!(values_to(&core.drain(), 900), [('p', 99)]);
        core.set_queued(900, 9 * VALUE_BYTES);
        core.tick(200);
        assert_eq!(values_to(&core.drain(), 900), []);
        core.propose(201, numbered(70, 35));
        assert_eq!(values_to(&core.drain(), 900), [('p', 102)]);
    }

    /// a3: the reading of a queue is as old as the last call, and calls can come in any number after it
    #[test]
    fn no_burst_of_calls_goes_beyond_the_limit() {
        let mut core = with_open(0);
        let mut sent = [0, 0];
        for seq in 1..=72 {
            core.set_queued(200, 0);
            core.propose(2, numbered(70, seq));
            let out = core.drain();
            for (sent, peer) in sent.iter_mut().zip([200, 900]) {
                *sent += values_to(&out, peer).len();
            }
        }
        // the one with room got all at once
        assert_eq!(sent, [72, 33]);
        // a value that waits goes before a newer one, also when that one would find room
        core.set_queued(900, 20 * VALUE_BYTES);
        core.propose(2, numbered(70, 73));
        assert_eq!(values_to(&core.drain(), 900), []);
        // a repeat, or the answer to a question, finds no room there either
        core.on_message(3, 200, decided_entries(1));
        core.on_message(3, 900, Msg::Fetch { from: 1 });
        assert_eq!(values_to(&core.drain(), 900), []);
        core.set_queued(900, 0);
        core.on_message(3, 900, Msg::Fetch { from: 1 });
        assert_eq!(values_to(&core.drain(), 900), [('e', 1)]);
    }

    /// slots of node 200 with entries, decided
    fn decided_entries(count: u64) -> Msg {
        let slots = (0..count).map(|n| 3 * n + 1);
        Msg::Entries {
            entries: slots
                .map(|s| (s, Value::Entry(numbered(200, s).into())))
                .collect(),
            noops: Vec::new(),
        }
    }

    /// a3: more first copies than the link takes, and a peer that asks for more answers than it takes. the
    /// lowest slot still gets its place again, and once nothing new comes, each open slot does
    #[test]
    fn a_stream_of_other_values_does_not_hold_up_the_lowest_slot() {
        let mut core = with_open(1);
        core.on_message(1, 200, decided_entries(20));
        core.drain();
        let (mut queue, mut copies) = (0usize, vec![1u64]);
        // the queue at that time, one answer that has the turn, and the rounds
        let bound = core.cfg.lease_ms * PATIENCE + (33 + 9) * 10 + 2 * core.cfg.heartbeat_ms;
        let (stream, end) = (14_000, 30_000);
        let (mut first, mut last) = (0, BTreeMap::from([(('p', 0), 1)]));
        for now in (10..end).step_by(10) {
            // one entry leaves the queue in 10 ms
            queue = queue.saturating_sub(1);
            core.set_queued(900, queue * VALUE_BYTES);
            for id in [200, 900] {
                hear(&mut core, now, id, beat(0, Some(0)));
            }
            if now < stream {
                core.on_message(now, 900, Msg::Fetch { from: 1 });
                core.propose(now, numbered(70, now));
            }
            core.tick(now);
            // the ranges of a stuck slot are not the point here
            core.revocations.clear();
            let out = core.drain();
            let sent = out.iter().map(|out| match out {
                Output::Send { to: 900, msg, .. } => value_bytes_of(msg) / VALUE_BYTES,
                _ => 0,
            });
            queue += sent.sum::<usize>();
            assert!(queue <= 33, "{queue} at {now}");
            for (kind, slot) in values_to(&out, 900) {
                if (kind, slot) == ('p', 0) {
                    copies.push(now);
                }
                if last.insert((kind, slot), now).is_none() && kind == 'p' {
                    // the ones that wait go before newer ones
                    assert!(first <= slot, "{slot} after {first} at {now}");
                    first = slot;
                }
            }
        }
        copies.push(end);
        let longest = copies.windows(2).map(|two| two[1] - two[0]).max();
        assert!(longest <= Some(bound), "{copies:?}, bound {bound}");
        let late = core
            .pending
            .keys()
            .find(|s| last.get(&('p', **s)) < Some(&stream));
        assert_eq!(late, None);
    }

    /// a3: one question at a time, and it comes again although nothing moves the cursor
    #[test]
    fn a_fetch_without_an_answer_goes_again_after_longer_and_longer_waits() {
        let mut core = member(70, 0, &[], |_| {});
        let questions = |core: &mut Core, from: u64, to: u64| {
            let mut asked = Vec::new();
            for now in (from..to).step_by(50) {
                hear(core, now, 200, beat(9, Some(0)));
                core.tick(now);
                asked.extend(core.drain().into_iter().filter_map(|out| match out {
                    Output::Send {
                        msg: Msg::Fetch { from },
                        ..
                    } => Some((now, from)),
                    _ => None,
                }));
            }
            asked
        };
        let asked = questions(&mut core, 50, 5_000);
        let times = [50, 150, 350, 750, 1_550, 3_050, 4_550];
        assert_eq!(asked, times.map(|at| (at, 0)));
        // the slot at the cursor is decided meanwhile. the old answer can still come
        let entries = |slots: std::ops::Range<Slot>| Msg::Entries {
            entries: slots.map(|slot| (slot, Value::Noop)).collect(),
            noops: Vec::new(),
        };
        core.on_message(5_000, 900, entries(0..1));
        assert_eq!(questions(&mut core, 5_000, 6_000), []);
        // the answer
        core.on_message(6_000, 200, entries(0..4));
        // it was cut, so the next question follows at once
        let asked = questions(&mut core, 6_000, 6_150);
        assert_eq!(asked, [(6_000, 4), (6_100, 4)]);
        // a new link has none of the old questions
        core.on_link_up(6_150, 200);
        assert_eq!(questions(&mut core, 6_150, 6_250), [(6_150, 4)]);
    }

    /// node 70 knows slots 1 to 58 of node 200 as decided and slot 61 as accepted. it has `first` and then more
    /// open proposals, from slot 63 on. nine entries wait on the link to 900
    fn with_an_old_decision(first: u64) -> Core {
        let mut core = with_open(0);
        core.on_message(1, 200, decided_entries(20));
        core.on_message(1, 900, noops(2..3));
        let accept = Msg::Propose {
            slot: 61,
            value: Value::Entry(numbered(200, 61).into()),
            skip_from: 61,
            ring: 0,
        };
        core.on_message(1, 200, accept);
        for seq in 1..=first {
            core.propose(1, numbered(70, seq));
        }
        core.drain();
        core.set_queued(900, 9 * VALUE_BYTES);
        core
    }

    fn noops(slots: std::ops::Range<Slot>) -> Msg {
        Msg::Entries {
            entries: slots.map(|slot| (slot, Value::Noop)).collect(),
            noops: Vec::new(),
        }
    }

    #[test]
    fn a_catching_up_voter_can_deliver_an_entry_beyond_two_unsynced_windows() {
        let mut core = member(70, 0, &[], |_| {});
        let lead = core.lead();
        // the peer already decided the prefix while this voter was away.
        let high = 5 * lead;
        hear(
            &mut core,
            60,
            200,
            Heartbeat {
                max_seen: Some(high),
                ..beat(high + 1, Some(0))
            },
        );
        let durable = written(&core.drain());
        assert!(durable.contains(&WalRecord::NextOwnSlot(high + 1)));
        let survivor = member(70, 0, &durable, |_| {});
        let last = survivor.recovery_slots().last().unwrap().0;
        // two removals after the forced slots, each with a ring start one lead later.
        let first_new = last + 1 + 2 * lead;
        core.synced();
        let slot = high - (high + 2) % 3;
        assert!(slot >= first_new && slot % 3 == 1);
        let value = |s| {
            if s % 3 == 1 {
                Value::Entry(numbered(200, s).into())
            } else {
                Value::Noop
            }
        };
        for from in (0..slot).step_by(FETCH_BATCH) {
            let slots = from..(from + FETCH_BATCH as u64).min(slot);
            core.on_message(61, 200, explicit(slots.map(|s| (s, value(s))).collect()));
            let out = core.drain();
            assert!(written(&out).iter().all(WalRecord::learned));
            core.synced();
        }
        core.on_message(61, 200, explicit(vec![(slot, value(slot))]));
        let out = core.drain();
        assert!(written(&out).iter().all(WalRecord::learned));
        assert!(out.iter().any(
            |o| matches!(o, Output::Deliver { slot: s, value: Value::Entry(_), .. } if *s == slot)
        ));
    }

    /// a3: a question that finds no room holds the turn, so the first round with room answers it
    #[test]
    fn nothing_with_values_goes_past_a_question_that_waits() {
        let mut core = with_an_old_decision(1);
        core.on_message(10, 900, Msg::Fetch { from: 1 });
        let others = |core: &mut Core, now: u64| {
            // a promise with a value
            let prepare = Msg::Prepare {
                ballot: Ballot {
                    round: 1,
                    node: 900,
                },
                owner: 200,
                from: 61,
                to: 62,
                ring: 0,
            };
            core.on_message(now, 900, prepare);
            // the answer to a proposal for a slot that is decided
            let propose = Msg::Propose {
                slot: 2,
                value: Value::Entry(numbered(900, 1).into()),
                skip_from: 2,
                ring: 0,
            };
            core.on_message(now, 900, propose);
            core.propose(now, numbered(70, now));
            values_to(&core.drain(), 900)
        };
        for round in 0..20 {
            let now = 10 + 50 * round;
            // there is room between two rounds, and none in them
            core.set_queued(900, 8 * VALUE_BYTES);
            assert_eq!(others(&mut core, now), [], "{now}");
            core.set_queued(900, 9 * VALUE_BYTES);
            core.tick(now + 40);
            assert_eq!(values_to(&core.drain(), 900), [], "{now}");
            // it asks once more now and then, and that is no younger question
            if round % 4 == 3 {
                core.set_queued(900, 9 * VALUE_BYTES);
                core.on_message(now + 45, 900, Msg::Fetch { from: 1 });
            }
        }
        assert_eq!(core.peers[&900].owed[&(1, What::Answer)], Owed::new(10));
        core.set_queued(900, 8 * VALUE_BYTES);
        core.tick(1_100);
        assert_eq!(values_to(&core.drain(), 900), [('e', 1)]);
        // it is answered once
        core.set_queued(900, 0);
        core.tick(1_150);
        let sent = values_to(&core.drain(), 900);
        assert!(!sent.is_empty() && sent.iter().all(|(kind, _)| *kind == 'p'));
        core.set_queued(900, 0);
        assert_eq!(others(&mut core, 1_151)[0], ('r', 61));
    }

    /// a3: the newest question counts. one without an answer holds nothing up, and one below a new base gets
    /// that base, which needs no room
    #[test]
    fn a_question_that_has_no_values_to_wait_for_leaves_the_turn() {
        let mut core = with_an_old_decision(1);
        core.on_message(10, 900, Msg::Fetch { from: 1 });
        core.on_message(11, 900, Msg::Fetch { from: 70 });
        core.set_queued(900, 8 * VALUE_BYTES);
        let propose = Msg::Propose {
            slot: 2,
            value: Value::Entry(numbered(900, 1).into()),
            skip_from: 2,
            ring: 0,
        };
        core.on_message(12, 900, propose);
        assert_eq!(values_to(&core.drain(), 900), [('e', 2)]);
        core.set_queued(900, 0);
        core.tick(50);
        assert_eq!(
            values_to(&core.drain(), 900),
            [],
            "the first question is over"
        );

        // the lowest slot has the turn, and the base goes past it
        core.set_queued(900, 9 * VALUE_BYTES);
        let later = 1 + core.cfg.lease_ms * PATIENCE;
        core.tick(later);
        core.on_message(later, 900, Msg::Fetch { from: 1 });
        let base = ConfigBase {
            at: 8,
            ..core.cfg.base.clone()
        };
        core.install(later, base, Some(0));
        core.drain();
        for (now, answers) in [(50, 1), (100, 0)] {
            core.tick(later + now);
            assert_eq!(core.peers[&900].waits, Waits::Lowest);
            let out = core.drain();
            let base = |out: &&Output| {
                matches!(
                    out,
                    Output::Send {
                        to: 900,
                        msg: Msg::Compacted { base: 8 },
                        ..
                    }
                )
            };
            assert_eq!(out.iter().filter(base).count(), answers, "{now}");
        }
    }

    /// for one slot of node 200. node 900 asks with a ballot of its own
    fn prepare(round: u32, slot: Slot) -> Msg {
        Msg::Prepare {
            ballot: Ballot { round, node: 900 },
            owner: 200,
            from: slot,
            to: slot + 1,
            ring: 0,
        }
    }

    /// what goes to node 900 in six rounds, when one entry leaves its queue between two of them. it asks for
    /// decided values without end, and for promises when it has to
    fn turns(asks: bool, revokes: bool) -> Vec<(char, Slot)> {
        let mut core = with_an_old_decision(3);
        let propose = Msg::Propose {
            slot: 64,
            value: Value::Entry(numbered(200, 64).into()),
            skip_from: 64,
            ring: 0,
        };
        core.on_message(1, 200, propose);
        core.set_queued(900, 9 * VALUE_BYTES);
        let later = 1 + core.cfg.lease_ms * PATIENCE;
        hear(&mut core, later, 200, beat(0, Some(0)));
        hear(&mut core, later, 900, beat(61, Some(0)));
        core.tick(later);
        let mut sent = Vec::new();
        for n in 1..=6 {
            let now = later + 50 * n;
            core.set_queued(900, 9 * VALUE_BYTES);
            if asks {
                core.on_message(now - 50, 900, Msg::Fetch { from: 1 });
            }
            if revokes {
                // the second one is for the same owner, and does not hold up the others
                core.on_message(now - 50, 900, prepare(n as u32, 61));
                core.on_message(now - 50, 900, prepare(n as u32, 64));
            }
            core.drain();
            core.set_queued(900, 8 * VALUE_BYTES);
            core.propose(now, numbered(70, 10 + n));
            if asks && revokes && n > 1 {
                // also when it is asked again
                core.on_message(now, 900, Msg::Fetch { from: 1 });
            }
            assert_eq!(
                values_to(&core.drain(), 900),
                [],
                "past the turn of another"
            );
            core.tick(now);
            let values = values_to(&core.drain(), 900);
            for (kind, slot) in &values {
                if *kind == 'p' {
                    // its vote decides the slot, and the next one is the lowest
                    let vote = Msg::Accepted {
                        slot: *slot,
                        ballot: Ballot::implicit(70),
                        skip: Skip::default(),
                    };
                    core.on_message(now, 900, vote);
                }
            }
            sent.extend(values);
        }
        sent
    }

    /// a3: the lowest slot that waited before goes first, and only that one. then a question and a promise that
    /// the peer stands at take turns with it, and each waits for two others at most
    #[test]
    fn a_question_a_promise_and_the_lowest_slot_take_turns() {
        let p = |n: Slot| ('p', 60 + 3 * n);
        let (e, r) = (('e', 1), ('r', 61));
        assert_eq!(turns(true, false), [p(1), e, p(2), e, p(3), e]);
        assert_eq!(turns(false, true), [p(1), r, p(2), r, p(3), r]);
        assert_eq!(turns(true, true), [p(1), e, r, p(2), e, r]);
    }

    /// a3: a prepare that waits is one that comes late. what node 900 gets for it then: a promise or a nack with
    /// its round, or the base
    #[test]
    fn a_prepare_that_waits_gets_the_answer_of_its_last_round() {
        type Change = fn(&mut Core);
        let run = |change: Change| {
            let mut core = with_an_old_decision(0);
            hear(&mut core, 10, 900, beat(61, Some(0)));
            core.on_message(10, 900, prepare(2, 61));
            assert_eq!(core.peers[&900].prepares.len(), 1);
            change(&mut core);
            core.drain();
            core.set_queued(900, 0);
            core.tick(core.now + 50);
            let out = core.drain();
            let answers = out.iter().filter_map(|out| match out {
                Output::Send { to: 900, msg, .. } => match msg {
                    Msg::Promise { ballot, .. } => Some(('r', u64::from(ballot.round))),
                    Msg::Nack { ballot, .. } => Some(('n', u64::from(ballot.round))),
                    Msg::Compacted { base } => Some(('b', *base)),
                    _ => None,
                },
                _ => None,
            });
            let answers: Vec<_> = answers.collect();
            let promised = |r: &&WalRecord| matches!(r, WalRecord::Promise { .. });
            let records = written(&out).iter().filter(promised).count();
            assert_eq!(
                records,
                answers.iter().filter(|(kind, _)| *kind == 'r').count()
            );
            assert!(core.peers[&900].prepares.is_empty());
            answers
        };
        assert_eq!(run(|_| {}), [('r', 2)]);
        assert_eq!(
            run(|core| core.on_message(11, 900, prepare(3, 61))),
            [('r', 3)]
        );
        assert_eq!(
            run(|core| core.on_message(11, 900, prepare(1, 61))),
            [('r', 2)]
        );
        // another node has a higher promise
        let higher = |core: &mut Core| {
            let Msg::Prepare {
                owner,
                from,
                to,
                ring,
                ..
            } = prepare(0, 61)
            else {
                unreachable!()
            };
            let ballot = Ballot {
                round: 5,
                node: 200,
            };
            let prepare = Msg::Prepare {
                ballot,
                owner,
                from,
                to,
                ring,
            };
            core.on_message(11, 200, prepare);
        };
        assert_eq!(run(higher), [('n', 2)]);
        // it was answered, as the queue was empty for a moment
        let answered = |core: &mut Core| {
            core.peers.get_mut(&900).expect("a member").waits = Waits::Nothing;
            core.set_queued(900, 0);
            core.on_message(11, 900, prepare(2, 61));
        };
        assert_eq!(run(answered), []);
        // the slot is decided here, or at the peer
        assert_eq!(run(|core| core.on_message(11, 200, noops(61..62))), []);
        assert_eq!(run(|core| hear(core, 11, 900, beat(62, Some(0)))), []);
        // the log is cut above the range, or in it
        fn cut(core: &mut Core) {
            let base = ConfigBase {
                at: 64,
                ..core.cfg.base.clone()
            };
            core.install(11, base, Some(0));
        }
        assert_eq!(run(cut), []);
        let inside = |core: &mut Core| {
            let kept = core
                .peers
                .get_mut(&900)
                .expect("a member")
                .prepares
                .get_mut(&61);
            kept.expect("it waits").to = 68;
            cut(core);
        };
        assert_eq!(run(inside), [('b', 64)]);
        // a new link, and a new life of the peer
        assert_eq!(run(|core| core.on_link_up(11, 900)), []);
        assert_eq!(run(|core| hear(core, 11, 900, beat(0, Some(0)))), []);
    }

    /// a3: a prepare that waits goes with the link, and with the life that sent it: at the next hello, and at one
    /// that is refused. it holds no turn after that, and leaves no promise that refuses the next life
    #[test]
    fn a_prepare_that_waits_goes_with_the_life_of_its_sender() {
        let life = |uid, first| Life {
            uid,
            joined: true,
            born: true,
            first,
            lineage: None,
        };
        let other = First {
            digest: 1,
            ..First::of(&state(&IDS, &[]), None)
        };
        type End = (fn(&mut Core, Life), Life);
        let ends: [End; 3] = [
            (|core, _| core.on_link_down(900), life(7, None)),
            (
                |core, next| core.on_hello(11, 900, next).expect("the same wal"),
                life(7, None),
            ),
            (
                |core, next| assert!(core.on_hello(11, 900, next).is_err()),
                life(8, Some(other)),
            ),
        ];
        for (end, next) in ends {
            let mut core = with_an_old_decision(0);
            core.on_hello(10, 900, life(0, None)).expect("no refusal");
            hear(&mut core, 10, 900, beat(61, Some(0)));
            core.set_queued(900, 9 * VALUE_BYTES);
            core.on_message(10, 900, prepare(5, 61));
            assert!(core.peers[&900].waits == Waits::Promise);
            core.drain();
            end(&mut core, next);
            let other = &core.peers[&900];
            assert!(other.prepares.is_empty() && other.waits == Waits::Nothing);
            core.set_queued(900, 0);
            core.tick(60);
            let out = core.drain();
            let promise = |r: &WalRecord| matches!(r, WalRecord::Promise { ballot, .. } if ballot.node == 900);
            assert!(!written(&out).iter().any(promise), "{next:?}");
            assert_eq!(values_to(&out, 900), []);
        }
    }

    /// a3: node 900 goes on with a majority of others, and this node hears its prepares late, twice and in any
    /// order, with a value in every range. what waits here fits in one window of node 900 all the same, also
    /// between two rounds, and the promise at its cursor has its turn
    #[test]
    fn prepares_of_many_windows_do_not_pile_up() {
        const LEAD: Slot = 10;
        let mut core = member(70, 0, &[], |cfg| {
            small_links(cfg);
            cfg.lead_override = Some(LEAD);
        });
        let slots = || (1..=61).step_by(3);
        for slot in slots() {
            let propose = Msg::Propose {
                slot,
                value: Value::Entry(numbered(200, slot).into()),
                skip_from: slot,
                ring: 0,
            };
            core.on_message(1, 200, propose);
        }
        core.set_queued(900, 64 * VALUE_BYTES);
        let kept = |core: &Core| -> Vec<(Slot, Slot)> {
            assert!(core.prepares_in_their_windows());
            let kept = core.peers[&900].prepares.iter();
            kept.map(|(place, kept)| (*place, kept.from)).collect()
        };
        let ask = |core: &mut Core, round: Slot, from: Slot, to: Slot| {
            let ballot = Ballot {
                round: round as u32,
                node: 900,
            };
            let prepare = Msg::Prepare {
                ballot,
                owner: 200,
                from,
                to,
                ring: 0,
            };
            core.on_message(1, 900, prepare);
        };
        // its heartbeats and decisions are late: it stands far above slot 0 when its prepares come, and each one
        // after the accept of the same ballot
        for slot in slots() {
            let accept = Msg::Accept {
                ballot: Ballot {
                    round: slot as u32,
                    node: 900,
                },
                owner: 200,
                from: slot,
                to: slot + 1,
                values: vec![(slot, Value::Entry(numbered(200, slot).into()))],
                ring: 0,
            };
            core.on_message(1, 900, accept);
            assert!(!core.settled(slot));
            assert_eq!(core.slots[&slot].promised.round, slot as u32);
            ask(&mut core, slot, slot, slot + 1);
        }
        assert_eq!(kept(&core), [(1, 1), (4, 4), (7, 7)]);
        // the heartbeats come, and copies of all prepares after each. no round is between them
        for cursor in (0..=35).step_by(5) {
            hear(&mut core, 1, 900, beat(cursor, Some(0)));
            assert!(kept(&core).len() <= 4);
            slots().for_each(|slot| ask(&mut core, slot, slot, slot + 1));
            let window = slots().filter(|slot| (cursor..cursor + LEAD).contains(slot));
            assert_eq!(
                kept(&core),
                window.map(|slot| (slot, slot)).collect::<Vec<_>>()
            );
        }
        // long ranges, each with another start: for one place the highest ballot stays, also when the cursor
        // brings two of them together
        slots().for_each(|slot| ask(&mut core, 200 - slot, slot, 62));
        assert_eq!(kept(&core), [(37, 1), (40, 40), (43, 43)]);
        hear(&mut core, 1, 900, beat(40, Some(0)));
        assert_eq!(kept(&core), [(40, 1), (43, 43)]);
        ask(&mut core, 300, 43, 62);
        hear(&mut core, 1, 900, beat(43, Some(0)));
        assert_eq!(kept(&core), [(43, 43)]);
        core.drain();
        core.set_queued(900, 8 * VALUE_BYTES);
        core.propose(1, numbered(70, 1));
        assert_eq!(
            values_to(&core.drain(), 900),
            [],
            "past the turn of a promise"
        );
        core.tick(51);
        assert_eq!(values_to(&core.drain(), 900)[0], ('r', 43));
    }

    /// a3: a promise of three quarters of the link needs a queue that is nearly empty. an eighth is not enough,
    /// and it does not lose its turn on the way. the arguments and the keys count too
    #[test]
    fn a_large_promise_keeps_its_turn_until_the_queue_is_nearly_empty() {
        let mut core = member(200, 0, &[], small_links);
        let mut large = numbered(900, 1);
        large.cmds = vec![vec![vec![0; 16 * VALUE_BYTES].into(); 2]];
        large.keys = vec![vec![0; 14 * VALUE_BYTES].into()];
        let propose = Msg::Propose {
            slot: 2,
            value: Value::Entry(large.into()),
            skip_from: 2,
            ring: 0,
        };
        core.on_message(1, 900, propose);
        hear(&mut core, 1, 70, beat(2, Some(0)));
        let prepare = Msg::Prepare {
            ballot: Ballot { round: 1, node: 70 },
            owner: 900,
            from: 2,
            to: 3,
            ring: 0,
        };
        let mut sent = Vec::new();
        for (n, queued) in [64, 8, 2, 2, 1].into_iter().enumerate() {
            let now = 50 * (n as u64 + 1);
            core.set_queued(70, queued * VALUE_BYTES);
            if n == 0 {
                core.on_message(now, 70, prepare.clone());
            }
            core.propose(now, numbered(200, now));
            core.tick(now);
            sent.push(values_to(&core.drain(), 70));
        }
        assert_eq!(sent, [vec![], vec![], vec![], vec![], vec![('r', 2)]]);
    }

    /// a3: the promise for the slot at the cursor of the peer goes first, then the others for this owner. those
    /// for other owners take the room that is left
    #[test]
    fn a_promise_goes_by_the_place_where_the_peer_stands() {
        let run = |cursor| {
            let mut core = five(70, small_links);
            for (from, slot) in [(200, 1), (300, 2), (200, 6)] {
                let propose = Msg::Propose {
                    slot,
                    value: Value::Entry(numbered(from, slot).into()),
                    skip_from: slot,
                    ring: 0,
                };
                core.on_message(200, from, propose);
            }
            let decided = Msg::Entries {
                entries: vec![(3, Value::Entry(numbered(400, 3).into()))],
                noops: Vec::new(),
            };
            core.on_message(200, 400, decided);
            hear(&mut core, 200, 900, beat(cursor, Some(0)));
            core.set_queued(900, 64 * VALUE_BYTES);
            core.propose(200, numbered(70, 1));
            for (owner, from) in [(200, 1), (300, 2), (200, 6)] {
                let prepare = Msg::Prepare {
                    ballot: Ballot {
                        round: 1,
                        node: 900,
                    },
                    owner,
                    from,
                    to: from + 5,
                    ring: 0,
                };
                core.on_message(200, 900, prepare);
            }
            core.drain();
            // a question comes, and there is room
            core.set_queued(900, 0);
            core.on_message(200, 900, Msg::Fetch { from: 3 });
            let at_once = values_to(&core.drain(), 900);
            core.set_queued(900, 0);
            core.tick(250);
            (at_once, values_to(&core.drain(), 900))
        };
        let (e, own) = (('e', 3), ('p', 10));
        let [r1, r2, r6] = [1, 2, 6].map(|slot| ('r', slot));
        assert_eq!(run(0), (vec![e], vec![own, r1, r2, r6]));
        assert_eq!(run(1), (vec![], vec![r1, r6, e, own, r2]));
        // it has passed the only slot of range 1
        assert_eq!(run(2), (vec![], vec![r2, e, own, r6]));
    }

    /// the peer of a question and the slot of each one that went out
    fn questions(out: &[Output]) -> Vec<(NodeId, Slot)> {
        let sent = out.iter().filter_map(|out| match out {
            Output::Send {
                to,
                msg: Msg::Fetch { from },
                ..
            } => Some((*to, *from)),
            _ => None,
        });
        sent.collect()
    }

    /// a3: only the answer to the open question starts the next one
    #[test]
    fn late_and_unrelated_values_start_no_second_chain_of_questions() {
        const BATCH: Slot = FETCH_BATCH as Slot;
        let mut core = member(70, 0, &[], |_| {});
        let say = |core: &mut Core, now, from, cursor| {
            hear(core, now, from, beat(cursor, Some(0)));
            core.tick(now);
            questions(&core.drain())
        };
        let get = |core: &mut Core, from, slots| {
            core.on_message(core.now, from, noops(slots));
            questions(&core.drain())
        };
        assert_eq!(say(&mut core, 50, 200, 3 * BATCH), [(200, 0)]);
        assert_eq!(say(&mut core, 150, 200, 3 * BATCH), [(200, 0)]);
        // the peer had an answer for a proposal in its queue. it is learned, and it is not what was asked for
        assert_eq!(get(&mut core, 200, 50..51), []);
        assert!(core.settled(50));
        // the first answer was late, and there is a second one
        assert_eq!(get(&mut core, 200, 0..BATCH), [(200, BATCH)]);
        assert_eq!(get(&mut core, 200, 0..BATCH), []);
        // another peer is further ahead now, and the old one answers beside it
        assert_eq!(say(&mut core, 200, 900, 4 * BATCH), []);
        assert_eq!(say(&mut core, 250, 900, 4 * BATCH), [(900, BATCH)]);
        assert_eq!(get(&mut core, 200, BATCH..2 * BATCH), []);
        assert_eq!(core.cursor(), 2 * BATCH);
        assert_eq!(get(&mut core, 900, BATCH..2 * BATCH), [(900, 2 * BATCH)]);

        // a peer that knows slots above its cursor, with gaps
        let mut core = member(70, 0, &[], |_| {});
        assert_eq!(say(&mut core, 50, 200, 1), [(200, 0)]);
        let mut entries = vec![(0, Value::Noop)];
        entries.extend((2..=BATCH).map(|slot| (slot, Value::Noop)));
        let answer = Msg::Entries {
            entries,
            noops: Vec::new(),
        };
        core.on_message(50, 200, answer);
        assert_eq!(questions(&core.drain()), [(200, BATCH + 1)]);
        let next = 2 * BATCH + 3;
        assert_eq!(get(&mut core, 200, BATCH + 3..next), [(200, next)]);
    }

    /// a3: a prepare whose values find no room is a lost message: no promise, no record. it comes again. only its
    /// round counts as seen, so that the next ballot of this node is higher
    #[test]
    fn a_prepare_without_room_for_its_answer_changes_nothing() {
        let mut core = member(200, 0, &[], small_links);
        let propose = Msg::Propose {
            slot: 2,
            value: Value::Entry(numbered(900, 1).into()),
            skip_from: 2,
            ring: 0,
        };
        core.on_message(1, 900, propose);
        core.drain();
        let prepare = |from, to| Msg::Prepare {
            ballot: Ballot { round: 1, node: 70 },
            owner: 900,
            from,
            to,
            ring: 0,
        };
        core.set_queued(70, 9 * VALUE_BYTES);
        let bounds = |core: &Core| (core.bound, core.revoked_to.clone(), core.slots[&2].promised);
        let before = bounds(&core);
        core.on_message(2, 70, prepare(0, 3));
        assert_eq!(core.drain(), []);
        assert_eq!(bounds(&core), before);
        core.tick(50);
        let out = core.drain();
        assert_eq!(core.max_round, 1);
        assert_eq!((written(&out), values_to(&out, 70)), (vec![], vec![]));
        assert_eq!(bounds(&core), before);
        // one without values is answered all the same
        core.on_message(51, 70, prepare(3, 6));
        assert_eq!(written(&core.drain()).len(), 1);
        // it is answered once, in the first round with room, and it needs no second prepare
        for (now, answers) in [(100, 1), (150, 0)] {
            core.set_queued(70, 8 * VALUE_BYTES);
            core.tick(now);
            let out = core.drain();
            let sent = values_to(&out, 70);
            assert_eq!((written(&out).len(), sent.len()), (answers, answers));
            assert!(sent.iter().all(|sent| *sent == ('r', 0)));
        }
        assert_eq!(core.slots[&2].promised, Ballot { round: 1, node: 70 });
    }

    /// node 70 revokes slot 4 of node 900 and has the promises of 200 and 300 with an entry for it
    fn with_a_promised_range() -> (Core, Ballot) {
        let mut core = five(70, small_links);
        core.max_seen = Some(4);
        core.tick(700);
        let asked = asked(&core.drain());
        let (ballot, _, from, to) = *asked.first().expect("a range");
        core.set_queued(400, 64 * VALUE_BYTES);
        for id in [200, 300] {
            let promise = Msg::Promise {
                ballot,
                owner: 900,
                from,
                to,
                accepted: vec![(
                    4,
                    Ballot::implicit(900),
                    Value::Entry(numbered(900, 1).into()),
                )],
                decided: Vec::new(),
                noops: Vec::new(),
            };
            core.on_message(700, id, promise);
        }
        (core, ballot)
    }

    #[test]
    fn the_accept_of_a_range_waits_for_room_and_goes_again_less_and_less_often() {
        let (mut core, ballot) = with_a_promised_range();
        let out = core.drain();
        assert_eq!(
            [200, 300].map(|id| values_to(&out, id)),
            [[('a', 0)], [('a', 0)]]
        );
        assert_eq!(values_to(&out, 400), []);
        let mut copies = BTreeMap::<NodeId, Vec<u64>>::new();
        for now in (750..5_000).step_by(50) {
            for id in [200, 300, 400] {
                hear(&mut core, now, id, beat(0, Some(0)));
                core.set_queued(id, 0);
            }
            core.tick(now);
            let out = core.drain();
            for id in [200, 300, 400] {
                let sent = values_to(&out, id);
                copies
                    .entry(id)
                    .or_default()
                    .extend(sent.iter().map(|_| now));
            }
        }
        let own = core.revocations[&(900, 0)].ballot;
        assert_eq!(own, ballot);
        // the first one at 700
        assert_eq!(copies[&200], [800, 1_000, 1_400, 2_200, 3_700]);
        assert_eq!(copies[&400], [750, 850, 1_050, 1_450, 2_250, 3_750]);
    }

    /// a3: what has no values needs no room, also when it goes again, and a value that waits does not hide it. nor
    /// does it hide the lowest slot with a value
    #[test]
    fn an_accept_without_values_goes_again_past_a_full_queue() {
        for with_a_value in [false, true] {
            let mut core = five(70, small_links);
            core.max_seen = Some(4);
            core.tick(700);
            let (ballot, _, from, to) = *asked(&core.drain()).first().expect("a range");
            for id in [200, 300, 400] {
                core.set_queued(id, 64 * VALUE_BYTES);
            }
            if with_a_value {
                core.propose(700, numbered(70, 1));
            }
            for id in [200, 300] {
                let promise = Msg::Promise {
                    ballot,
                    owner: 900,
                    from,
                    to,
                    accepted: Vec::new(),
                    decided: Vec::new(),
                    noops: Vec::new(),
                };
                core.on_message(700, id, promise);
            }
            let accepts = |out: &[Output]| {
                let to = out.iter().filter(|out| {
                    matches!(
                        out,
                        Output::Send {
                            to: 400,
                            msg: Msg::Accept { from: 0, .. },
                            ..
                        }
                    )
                });
                to.count()
            };
            assert_eq!(accepts(&core.drain()), 1);
            let mut copies = Vec::new();
            let mut step = |core: &mut Core, now, queued: usize| {
                for id in [200, 300, 400] {
                    hear(core, now, id, beat(0, Some(0)));
                }
                core.set_queued(400, queued * VALUE_BYTES);
                core.tick(now);
                let out = core.drain();
                copies.extend(vec![now; accepts(&out)]);
                values_to(&out, 400)
            };
            for now in (750..3_000).step_by(50) {
                assert_eq!(step(&mut core, now, 64), []);
            }
            if with_a_value {
                let slot = *core.pending.keys().next().expect("an open value");
                assert_eq!(step(&mut core, 3_000, 0), [('p', slot)]);
                let old = 3_000 + core.cfg.lease_ms * PATIENCE;
                for now in (3_050..=old).step_by(50) {
                    assert_eq!(step(&mut core, now, 64), []);
                }
                core.propose(old, numbered(70, 2));
                assert_eq!(step(&mut core, old + 50, 8), [('p', slot)]);
            }
            assert_eq!(copies[..4], [800, 1_000, 1_400, 2_200]);
        }
    }

    /// a3: a peer that starts anew without a new link gets the range again, and its queue is as full as before
    #[test]
    fn a_peer_that_starts_anew_is_owed_the_same_ranges() {
        let (mut core, _) = with_a_promised_range();
        core.drain();
        for (now, cursor) in [(710, 1), (720, 0)] {
            hear(&mut core, now, 200, beat(cursor, Some(0)));
            hear(&mut core, now, 400, beat(cursor, Some(0)));
        }
        core.tick(800);
        let out = core.drain();
        assert_eq!(values_to(&out, 200), [('a', 0)]);
        assert_eq!(values_to(&out, 400), []);
    }

    /// a3: a peer with a full queue gets no values of a decision. it fetches them
    #[test]
    fn a_decision_with_values_passes_a_full_queue_by() {
        let (mut core, ballot) = with_a_promised_range();
        core.synced();
        core.drain();
        let accepted = Msg::AcceptedRange {
            ballot,
            owner: 900,
            from: 0,
            to: 5,
        };
        for id in [200, 300] {
            core.on_message(701, id, accepted.clone());
        }
        let out = core.drain();
        assert_eq!(
            [200, 300].map(|id| values_to(&out, id)),
            [[('d', 0)], [('d', 0)]]
        );
        assert_eq!(values_to(&out, 400), []);
    }

    /// a3: the budget of the link leaves room for what has no values, and nothing holds that back
    #[test]
    fn a_full_queue_still_gets_what_has_no_values() {
        let mut core = member(200, 0, &[], small_links);
        let propose = |slot, seq| Msg::Propose {
            slot,
            value: Value::Entry(numbered(900, seq).into()),
            skip_from: slot,
            ring: 0,
        };
        let prepare = |round, node| Msg::Prepare {
            ballot: Ballot { round, node },
            owner: 900,
            from: 2,
            to: 3,
            ring: 0,
        };
        core.on_message(1, 900, prepare(5, 900));
        core.drain();
        for id in [70, 900] {
            core.set_queued(id, 64 * VALUE_BYTES);
        }
        core.on_message(2, 900, propose(5, 1));
        core.on_message(2, 900, propose(2, 2));
        core.on_message(2, 70, prepare(4, 70));
        for now in [50, 100] {
            hear(&mut core, now, 900, beat(9, Some(0)));
            core.tick(now);
        }
        let kinds = core.drain().into_iter().filter_map(|out| match out {
            Output::Send { msg, .. } => Some(match msg {
                Msg::Accepted { slot: 5, .. } => "vote",
                Msg::Nack { .. } => "nack",
                Msg::Heartbeat(_) => "heartbeat",
                Msg::Fetch { .. } => "fetch",
                msg => panic!("{msg:?}"),
            }),
            _ => None,
        });
        let kinds: BTreeSet<&str> = kinds.collect();
        assert_eq!(kinds, ["fetch", "heartbeat", "nack", "vote"].into());
    }

    /// a3: one message can stand on top of a limit, whatever its size, and no second one
    #[test]
    fn a_value_above_the_limits_goes_alone() {
        let mut core = member(70, 0, &[], small_links);
        hear(&mut core, 1, 200, beat(0, Some(0)));
        for seq in 1..=2 {
            let mut large = numbered(70, seq);
            large.cmds = vec![vec![vec![0; 40 * VALUE_BYTES].into()]];
            core.propose(1, large);
        }
        assert_eq!(values_to(&core.drain(), 200), [('p', 0)]);
        core.tick(50);
        assert_eq!(values_to(&core.drain(), 200), []);
        core.set_queued(200, 0);
        core.tick(100);
        assert_eq!(values_to(&core.drain(), 200), [('p', 3)]);
        // one that is above three quarters of the link on its own goes too, but not on top of others
        core.set_queued(200, 2 * VALUE_BYTES);
        let mut huge = numbered(70, 3);
        huge.cmds = vec![vec![vec![0; 60 * VALUE_BYTES].into()]];
        core.propose(101, huge);
        assert_eq!(values_to(&core.drain(), 200), []);
        core.set_queued(200, VALUE_BYTES);
        core.tick(150);
        assert_eq!(values_to(&core.drain(), 200), [('p', 6)]);
    }

    /// a3: a peer that asks again and again gets no more than there is room for
    #[test]
    fn answers_with_values_find_room_or_do_not_go() {
        let mut core = member(200, 0, &[], small_links);
        let entry = |seq| Value::Entry(numbered(900, seq).into());
        let decided = Msg::Entries {
            entries: vec![(2, entry(1))],
            noops: Vec::new(),
        };
        core.on_message(1, 70, decided);
        core.drain();
        for _ in 0..20 {
            // it proposes a slot that is decided, and another one wants something else there
            let propose = Msg::Propose {
                slot: 2,
                value: entry(1),
                skip_from: 2,
                ring: 0,
            };
            core.on_message(2, 900, propose);
            let accept = Msg::Accept {
                ballot: Ballot { round: 1, node: 70 },
                owner: 900,
                from: 0,
                to: 3,
                values: Vec::new(),
                ring: 0,
            };
            core.on_message(2, 70, accept);
        }
        let out = core.drain();
        assert_eq!([70, 900].map(|id| values_to(&out, id).len()), [9, 9]);
        let nacks = out.iter().filter(|out| {
            matches!(
                out,
                Output::Send {
                    msg: Msg::Nack { .. },
                    ..
                }
            )
        });
        assert_eq!(nacks.count(), 20);
    }

    /// a3: the first entry of an answer goes whatever its size, else nobody would ever get it
    #[test]
    fn an_answer_is_cut_and_has_at_least_one_entry() {
        let mut core = member(200, 0, &[], small_links);
        let mut large = numbered(900, 1);
        large.cmds = vec![vec![vec![0; 40 * VALUE_BYTES].into()]];
        // slot 1 is an own one without a value, and slot 2 is open: the large value goes above a gap too
        let decided = Msg::Entries {
            entries: vec![
                (0, Value::Noop),
                (3, Value::Entry(large.into())),
                (5, Value::Noop),
            ],
            noops: Vec::new(),
        };
        core.on_message(1, 900, decided);
        core.drain();
        for (from, answer) in [(0, vec![0, 1]), (2, vec![3]), (3, vec![3]), (5, vec![5])] {
            core.set_queued(70, 0);
            core.on_message(2, 70, Msg::Fetch { from });
            let out = core.drain();
            let slots = out.iter().find_map(|out| match out {
                Output::Send {
                    msg: Msg::Entries { entries, noops },
                    ..
                } => {
                    let values = entries.iter().map(|(s, _)| *s);
                    let runs = noops.iter().flat_map(|(from, to)| *from..*to);
                    Some(values.chain(runs).collect::<BTreeSet<_>>())
                }
                _ => None,
            });
            assert_eq!(slots, Some(answer.into_iter().collect()), "{from}");
        }
    }

    /// a3: what was lost with the old link goes to the new one soon, however long the last wait was
    #[test]
    fn a_new_link_starts_the_waits_of_a_ballot_again() {
        let mut core = five(70, |_| {});
        core.max_seen = Some(4);
        let mut copies = Vec::new();
        for now in (700..3_000).step_by(50) {
            for id in [200, 300, 400] {
                hear(&mut core, now, id, beat(0, Some(0)));
            }
            if now == 2_400 {
                core.on_link_up(now, 400);
            }
            core.tick(now);
            if !asked(&core.drain()).is_empty() {
                copies.push(now);
            }
        }
        assert_eq!(copies, [700, 800, 1_000, 1_400, 2_200, 2_400, 2_600]);
    }

    /// a3: one that has voted may have missed the vote of the owner, but it has the value
    #[test]
    fn a_new_link_carries_no_value_that_the_peer_has_voted_for() {
        let mut core = five(70, |_| {});
        core.propose(201, numbered(70, 1));
        let out = core.drain();
        let slot = placed(&out)[0].1;
        let vote = Msg::Accepted {
            slot,
            ballot: Ballot::implicit(70),
            skip: Skip::new(0, 0),
        };
        core.on_message(202, 200, vote);
        core.drain();
        for (id, value) in [(200, false), (300, true)] {
            core.on_link_up(203, id);
            let out = core.drain();
            assert_eq!(!values_to(&out, id).is_empty(), value);
            assert!(out.iter().any(|out| matches!(
                out,
                Output::Send { to, msg: Msg::Accepted { slot: s, .. }, .. } if (*to, *s) == (id, slot)
            )));
        }
    }

    #[test]
    fn a_reset_of_a_link_refuses_no_write() {
        let mut core = member(70, 0, &[], |_| {});
        for id in [200, 900] {
            hear(&mut core, 100, id, beat(0, Some(0)));
        }
        for id in [200, 900] {
            core.on_link_up(200, id);
        }
        core.propose(201, numbered(70, 1));
        assert_eq!(placed(&core.drain()), [(1, 0)]);
        assert!(core.has_quorum(1_600) && !core.has_quorum(1_601));
    }

    #[test]
    fn the_first_heartbeat_of_a_new_link_takes_the_place_of_the_old_one() {
        let mut core = member(70, 0, &[], |_| {});
        hear(&mut core, 100, 200, beat(0, Some(0)));
        core.on_link_up(200, 200);
        assert!(core.has_quorum(200));
        core.on_message(201, 200, Msg::Fetch { from: 0 });
        assert!(core.has_quorum(201));
        // it says that it gives no votes
        hear(&mut core, 202, 200, beat(0, None));
        assert!(!core.has_quorum(202));
    }

    /// node 900 is silent, and node 200 has votes by the word of its last link
    #[test]
    fn no_revocation_starts_on_a_heartbeat_of_an_old_link() {
        let mut core = member(70, 0, &[], |_| {});
        let said = || Heartbeat {
            max_seen: Some(10),
            ..beat(0, Some(0))
        };
        hear(&mut core, 480, 200, said());
        core.on_link_up(490, 200);
        core.on_message(491, 200, Msg::Fetch { from: 0 });
        for now in (500..900).step_by(50) {
            core.tick(now);
        }
        assert_eq!(core.view(), &[70, 200].into());
        let out = core.drain();
        assert_eq!(asked(&out), BTreeSet::new());
        // and nothing else moved: a refused start leaves no bound of a range behind
        assert!(core.revoke_end.values().all(|end| *end == 0));
        assert!(
            !written(&out)
                .iter()
                .any(|r| matches!(r, WalRecord::Joined { .. }))
        );
        hear(&mut core, 901, 200, said());
        assert_eq!(owners_asked(&core.drain()), [900].into());
    }

    /// r15: with a majority for the start, but not for the ballot after a Nack
    #[test]
    fn a_new_ballot_needs_the_active_majority_and_a_repeat_does_not() {
        let mut core = member(70, 0, &[], |_| {});
        hear(&mut core, 600, 200, beat(0, Some(0)));
        core.tick(600);
        let first = asked(&core.drain());
        let (ballot, owner, from, to) = *first.first().expect("a range of node 900");
        assert_eq!((owner, from), (900, 0));
        core.on_link_up(610, 200);
        // still on its way, so the same Prepare goes out again
        core.tick(700);
        assert_eq!(asked(&core.drain()), first);
        let promised = Ballot {
            round: ballot.round + 1,
            node: 200,
        };
        let nack = Msg::Nack {
            ballot,
            promised,
            owner,
            from,
            to,
            revoked_to: 0,
        };
        core.on_message(710, 200, nack);
        for now in (750..1_100).step_by(50) {
            core.tick(now);
        }
        assert_eq!(asked(&core.drain()), BTreeSet::new());
        hear(&mut core, 1_100, 200, beat(0, Some(0)));
        core.tick(1_150);
        let again = asked(&core.drain());
        let (next, ..) = *again.first().expect("a new ballot");
        assert!(next > promised);
        assert_eq!(again, [(next, owner, from, to)].into());
    }

    /// a5: the voter with the highest id comes third, so it rests for three periods and not for 45 s
    #[test]
    fn the_rest_after_a_nack_goes_by_the_place_in_the_ring() {
        // own reserved slots, which each node settles itself
        let mut core = member(900, 0, &[WalRecord::Reserved(9)], |_| {});
        let mut ballots = BTreeSet::new();
        for now in (50..1_000).step_by(50) {
            hear(&mut core, now, 70, beat(0, Some(0)));
            core.tick(now);
            for (ballot, owner, from, to) in asked(&core.drain()) {
                if !ballots.insert(ballot) {
                    continue;
                }
                let promised = Ballot {
                    round: ballot.round + 1,
                    node: 70,
                };
                let nack = Msg::Nack {
                    ballot,
                    promised,
                    owner,
                    from,
                    to,
                    revoked_to: 0,
                };
                core.on_message(now, 70, nack);
            }
        }
        assert!(ballots.len() >= 3, "{ballots:?}");
    }

    /// r8: slots 0, 3 and 6 of node 70 lie in a window of 7
    #[test]
    fn entries_above_the_window_wait_in_the_order_of_their_arrival() {
        let mut core = member(70, 0, &[], |cfg| cfg.lead_override = Some(7));
        hear(&mut core, 1, 200, beat(0, Some(0)));
        for seq in 1..=6 {
            core.propose(1, numbered(70, seq));
        }
        assert_eq!(placed(&core.drain()), [(1, 0), (2, 3), (3, 6)]);
        core.synced();
        // slot 3 becomes a noop, so its entry waits too, and it came before the others
        let noop = Msg::Decide {
            owner: 70,
            from: 3,
            to: 4,
            values: Vec::new(),
        };
        core.on_message(2, 200, noop);
        assert_eq!(placed(&core.drain()), []);
        claimed_by(&mut core, 3, 200, 100);
        claimed_by(&mut core, 3, 900, 100);
        assert_eq!((core.cursor(), placed(&core.drain())), (0, Vec::new()));
        let accepted = |slot| Msg::Accepted {
            slot,
            ballot: Ballot::implicit(70),
            skip: Skip::default(),
        };
        core.on_message(4, 200, accepted(0));
        // the window ends at 13
        assert_eq!(core.cursor(), 6);
        assert_eq!(placed(&core.drain()), [(2, 9), (4, 12)]);
        core.synced();
        // a new entry does not pass those that wait
        core.propose(5, numbered(70, 7));
        assert_eq!(placed(&core.drain()), []);
        // a claim is expanded below the window of its moment only, so it takes the next one of each peer
        for id in [200, 900] {
            claimed_by(&mut core, 6, id, 100);
        }
        core.on_message(6, 200, accepted(6));
        assert_eq!((core.cursor(), placed(&core.drain())), (9, vec![(5, 15)]));
        for id in [200, 900] {
            claimed_by(&mut core, 7, id, 100);
        }
        core.on_message(7, 200, accepted(9));
        assert_eq!((core.cursor(), placed(&core.drain())), (12, vec![(6, 18)]));
    }

    /// r7 and r8: each new own slot is taken with the lease, also when nothing but the lease moves
    #[test]
    fn no_entry_takes_a_slot_without_the_lease() {
        let start = |lead| {
            let mut core = member(70, 0, &[], |cfg| cfg.lead_override = Some(lead));
            hear(&mut core, 1, 200, beat(0, Some(0)));
            core.propose(1, numbered(70, 1));
            core.propose(1, numbered(70, 2));
            core
        };
        let noop = Msg::Decide {
            owner: 70,
            from: 0,
            to: 1,
            values: Vec::new(),
        };
        let accepted = Msg::Accepted {
            slot: 0,
            ballot: Ballot::implicit(70),
            skip: Skip::default(),
        };
        // the second entry waits for the window, or the first one after its noop
        for (lead, end, slot) in [(3, accepted, (2, 3)), (1_000, noop, (1, 6))] {
            let mut core = start(lead);
            core.drain();
            for id in [200, 900] {
                claimed_by(&mut core, 2, id, 100);
            }
            // node 200 has not joined
            hear(&mut core, 2, 200, beat(0, None));
            hear(&mut core, 2, 900, beat(0, None));
            core.synced();
            core.on_message(3, 200, end);
            assert!(core.cursor() > 0);
            assert_eq!(placed(&core.drain()), []);
            assert_eq!(core.waiting.len(), 1);
            let before = core.cursor();
            hear(&mut core, 4, 200, beat(0, Some(0)));
            assert_eq!(core.cursor(), before);
            assert_eq!(placed(&core.drain()), [slot]);
        }
        // a new command is refused as before
        let mut core = member(70, 0, &[], |_| {});
        core.propose(1, numbered(70, 1));
        let refused = Output::ProposeRejected {
            id: numbered(70, 1).id,
            reason: RejectReason::Fenced,
        };
        assert!(core.drain().contains(&refused));
    }

    /// r11 and r13: a bound is the slot above what the node saw, and no own slot
    #[test]
    fn a_bound_is_a_slot_above_what_the_node_saw() {
        let mut core = member(200, 0, &[], |_| {});
        let said = Heartbeat {
            max_seen: Some(10),
            ..beat(0, Some(0))
        };
        hear(&mut core, 60, 70, said);
        let out = core.drain();
        assert_eq!(last_beat(&out).skip, Skip::new(0, 11));
        assert_eq!(written(&out).first(), Some(&WalRecord::NextOwnSlot(11)));
    }

    /// r8: a control waits in the same line as the entries, and none waits that came without the lease
    #[test]
    fn a_control_waits_in_line_with_the_entries() {
        let mut core = member(70, 0, &[], |cfg| cfg.lead_override = Some(7));
        let control = || (7, bytes::Bytes::from_static(b"on"));
        let (kind, body) = control();
        core.propose_control(0, kind, body);
        assert!(core.waiting.is_empty() && core.pending.is_empty());
        hear(&mut core, 1, 200, beat(0, Some(0)));
        for seq in 1..=3 {
            core.propose(1, numbered(70, seq));
        }
        let (kind, body) = control();
        core.propose_control(1, kind, body);
        core.propose(1, numbered(70, 4));
        assert_eq!(placed(&core.drain()), [(1, 0), (2, 3), (3, 6)]);
        assert_eq!((core.pending.len(), core.waiting.len()), (3, 2));
        for id in [200, 900] {
            claimed_by(&mut core, 2, id, 100);
        }
        for slot in [0, 3] {
            let accepted = Msg::Accepted {
                slot,
                ballot: Ballot::implicit(70),
                skip: Skip::default(),
            };
            core.on_message(2, 200, accepted);
        }
        let (kind, body) = control();
        assert_eq!(core.pending[&9].value, Value::Control { kind, body });
        assert_eq!(placed(&core.drain()), [(4, 12)]);
    }

    /// r8 and r11: an owner claims far above, and each node takes as noop what lies in its window
    #[test]
    fn a_claim_is_expanded_below_the_window_only() {
        let wal = [WalRecord::NextOwnSlot(100)];
        let mut core = member(70, 0, &wal, |cfg| cfg.lead_override = Some(8));
        let known = |core: &Core| {
            core.decided
                .range(core.cursor..)
                .map(|(slot, _)| *slot)
                .collect::<Vec<_>>()
        };
        assert_eq!((core.cursor(), known(&core)), (1, vec![3, 6]));
        claimed_by(&mut core, 1, 200, 100);
        // the cursor stands at 2, and the own claim follows it
        assert_eq!((core.cursor(), known(&core)), (2, vec![3, 4, 6, 7, 9]));
        assert_eq!(core.skipped_to, 10);
        let noops = |out: &[Output]| {
            let ranges = written(out).into_iter().filter_map(|r| match r {
                WalRecord::Noops { owner, to, .. } => Some((owner, to)),
                _ => None,
            });
            ranges.collect::<Vec<_>>()
        };
        assert!(noops(&core.drain()).iter().all(|(_, to)| *to <= 10));
        // what a peer knows as decided is a fact at any slot
        let far = Msg::Decide {
            owner: 200,
            from: 40,
            to: 43,
            values: vec![(40, Value::Noop)],
        };
        core.on_message(2, 200, far);
        assert_eq!(known(&core), [3, 4, 6, 7, 9, 40]);

        // it votes at any slot. a majority of round 0 decides below the window only
        let propose = Msg::Propose {
            slot: 41,
            value: Value::Entry(numbered(900, 1).into()),
            skip_from: 41,
            ring: 0,
        };
        let vote = |skip| Msg::Accepted {
            slot: 41,
            ballot: Ballot::implicit(900),
            skip,
        };
        core.on_message(3, 900, propose.clone());
        for id in [200, 900] {
            core.on_message(3, id, vote(Skip::default()));
        }
        let out = core.drain();
        let voted = |r: &WalRecord| matches!(r, WalRecord::Accept { from: 41, .. });
        assert!(written(&out).iter().any(voted));
        assert_eq!(known(&core), [3, 4, 6, 7, 9, 40]);
        // a node that gives no vote there keeps nothing of it
        let mut joining = Core::rebuild(core.cfg.clone(), None, []);
        joining.on_message(3, 900, propose);
        assert!(joining.slots.is_empty() && joining.max_seen() == Some(41));
    }

    /// r11: the log holds the bound of a claim and not each slot below it. they lie in three windows, and an
    /// own proposal stands above them
    #[test]
    fn recovery_fills_the_own_claim_through_each_window() {
        let noops = |owner| WalRecord::Noops {
            owner,
            from: 0,
            to: 21,
        };
        let accept = WalRecord::Accept {
            ballot: Ballot::implicit(70),
            owner: 70,
            from: 21,
            to: 22,
            values: vec![(21, Value::Entry(numbered(70, 1).into()))],
        };
        let wal = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            noops(200),
            noops(900),
            WalRecord::NextOwnSlot(21),
            accept,
        ];
        let mut cfg = config(70, state(&IDS, &[]));
        cfg.lead_override = Some(8);
        let core = Core::rebuild(cfg, None, wal);
        assert_eq!((core.cursor(), core.bound, core.noop_from), (21, 22, 22));
    }

    /// r8: the proposal of node 70 has no vote yet. without a nack the votes can be on the way, each behind a
    /// sync of its own
    #[test]
    fn an_owner_waits_longer_for_a_proposal_without_a_nack() {
        let revokes_at = |proposed: u64, nacked: bool| {
            let mut core = member(70, 0, &[], |_| {});
            hear(&mut core, proposed, 200, beat(0, Some(0)));
            core.propose(proposed, numbered(70, 1));
            let nack = Msg::Nack {
                ballot: Ballot { round: 0, node: 70 },
                promised: Ballot {
                    round: 1,
                    node: 900,
                },
                owner: 70,
                from: 0,
                to: 1,
                revoked_to: 1,
            };
            if nacked {
                core.on_message(proposed, 200, nack);
            }
            (proposed + 50..9_000).step_by(50).find(|&now| {
                for id in [200, 900] {
                    hear(&mut core, now, id, beat(0, Some(0)));
                }
                core.tick(now);
                asked(&core.drain())
                    .iter()
                    .any(|(_, owner, ..)| *owner == 70)
            })
        };
        let at = [(0, true), (0, false), (5_000, false)].map(|(at, nacked)| revokes_at(at, nacked));
        // a ring that was idle for 5 s gives the first proposal the same time
        assert_eq!(at, [Some(550), Some(1_550), Some(6_550)]);
    }

    /// r8: node 70 is stuck at its own slot 0, and it has seen a slot far above
    #[test]
    fn a_stuck_owner_revokes_below_the_window_only() {
        let mut core = member(70, 0, &[], |cfg| cfg.lead_override = Some(8));
        hear(&mut core, 1, 200, beat(0, Some(0)));
        core.propose(1, numbered(70, 1));
        let mut ranges = BTreeSet::new();
        for now in (50..2_000).step_by(50) {
            let said = Heartbeat {
                max_seen: Some(99),
                ..beat(0, Some(0))
            };
            for id in [200, 900] {
                hear(&mut core, now, id, said.clone());
            }
            core.tick(now);
            ranges.extend(asked(&core.drain()));
        }
        assert_eq!(core.bound, 100);
        let ends: BTreeSet<_> = ranges
            .iter()
            .map(|(_, id, from, to)| (*id, *from, *to))
            .collect();
        assert_eq!(ends, [(70, 0, 8)].into());
    }

    /// r13
    #[test]
    fn a_reservation_ends_at_the_window() {
        for lead in [1, 4, 100, 16_384] {
            let mut core = member(70, 0, &[], |cfg| cfg.lead_override = Some(lead));
            hear(&mut core, 1, 200, beat(0, Some(0)));
            let mut reserved = Vec::new();
            for seq in 1..=200 {
                core.propose(1, numbered(70, seq));
                reserved.extend(written(&core.drain()).into_iter().filter_map(|r| match r {
                    WalRecord::Reserved(end) => Some(end),
                    _ => None,
                }));
                core.synced();
            }
            assert_eq!(reserved[0], lead.min(192));
            assert!(reserved.iter().all(|end| *end <= lead), "{reserved:?}");
            assert!(reserved.is_sorted_by(|a, b| a < b), "{reserved:?}");
        }
    }

    /// c5: an early Propose of a previous life used an own slot. it is settled as an entry, or as a
    /// noop. the power then fails at each write in turn, and no later life claims the slot of the entry
    #[test]
    fn no_claim_covers_a_slot_that_was_settled_as_an_entry() {
        let settled = |slot, value: Value| {
            let mut wal = vec![
                WalRecord::joined(0, 0),
                WalRecord::Born,
                WalRecord::Reserved(12),
            ];
            let start = wal.len();
            let mut core = Core::rebuild(config(70, state(&IDS, &[])), None, wal.clone());
            assert_eq!(core.uncertain, Some((0, 12)));
            let end = Msg::Decide {
                owner: 70,
                from: 0,
                to: 12,
                values: vec![(slot, value)],
            };
            core.on_message(1, 200, end);
            for now in (50..400).step_by(50) {
                let said = Heartbeat {
                    max_seen: Some(20),
                    ..beat(0, Some(0))
                };
                hear(&mut core, now, 200, said);
                core.tick(now);
                wal.extend(written(&core.drain()));
                core.synced();
            }
            let covered = (start..=wal.len()).map(|end| {
                let life = Core::rebuild(config(70, state(&IDS, &[])), None, wal[..end].to_vec());
                let mut life = life;
                let claim = life.claim();
                (claim.from..claim.to).contains(&slot)
            });
            let covered: Vec<bool> = covered.collect();
            assert!(wal.contains(&WalRecord::NextOwnSlot(21)), "{wal:?}");
            covered
        };
        for slot in [0, 3, 6, 9] {
            let control = Value::Control {
                kind: 7,
                body: bytes::Bytes::new(),
            };
            for value in [Value::Entry(numbered(70, 1).into()), control] {
                let covered = settled(slot, value);
                assert!(!covered.contains(&true), "slot {slot}: {covered:?}");
            }
            // a noop may be claimed, once the record of the bound is durable
            let noop = settled(slot, Value::Noop);
            assert_eq!((noop[0], noop.last()), (false, Some(&true)), "slot {slot}");
        }
    }

    /// five voters: 70, 200, 300 and 400 have votes, and 900 is the owner without a claim
    fn five(me: NodeId, change: impl FnOnce(&mut CoreConfig)) -> Core {
        let mut cfg = config(me, state(&[70, 200, 300, 400, 900], &[]));
        cfg.lead_override = Some(100);
        cfg.revoke_window = Some(5);
        change(&mut cfg);
        let mut core = Core::rebuild(cfg, None, [WalRecord::joined(0, 0), WalRecord::Born]);
        core.tick(0);
        for id in [70, 200, 300, 400] {
            hear(&mut core, 200, id, without(900, beat(0, Some(0))));
        }
        core.drain();
        core
    }

    /// r15: three voters with votes were heard at 200, so with suspect_ms 500 they are in the view of 700
    /// and not in that of 701. no call starts a ballot at 701, and no tick has to come before it
    #[test]
    fn each_call_judges_by_the_view_of_its_own_time() {
        type Call = fn(&mut Core, u64);
        let calls: [(&str, Call); 6] = [
            ("propose", |core, now| core.propose(now, numbered(70, 9))),
            ("propose_control", |core, now| {
                core.propose_control(now, 7, bytes::Bytes::new())
            }),
            ("on_link_up", |core, now| core.on_link_up(now, 900)),
            ("install", |core, now| {
                let base = core.table.base_at(1);
                core.install(now, base, Some(0));
            }),
            ("on_message", |core, now| {
                core.on_message(now, 200, Msg::Fetch { from: 0 })
            }),
            ("tick", |core, now| core.tick(now)),
        ];
        for (name, call) in calls {
            let asks = |now| {
                let mut core = five(70, |_| {});
                // node 900 leaves the view between two heartbeats while nothing is open, so nobody revokes.
                // then slot 9 is open
                core.next_hb = 1_000;
                core.tick(650);
                core.max_seen = Some(9);
                assert_eq!(owners_asked(&core.drain()), [].into(), "{name}");
                call(&mut core, now);
                owners_asked(&core.drain())
            };
            // the same call starts one while it may
            assert_eq!((asks(700), asks(701)), ([900].into(), [].into()), "{name}");
        }
    }

    /// r15: the two cases of a slot without a claim
    #[test]
    fn an_owner_without_a_claim_loses_its_slots_and_another_one_does_not() {
        // what node 900 says -> the ranges of its slots after one heartbeat round
        let ranges = |said: Option<Heartbeat>, change: fn(&mut CoreConfig)| {
            let mut core = five(70, change);
            if let Some(said) = said {
                hear(&mut core, 600, 900, said);
            }
            for id in [200, 300, 400] {
                let said = Heartbeat {
                    max_seen: Some(2),
                    ..beat(0, Some(0))
                };
                hear(&mut core, 600, id, said);
            }
            core.tick(650);
            let ranges = asked(&core.drain()).into_iter();
            ranges
                .map(|(_, owner, from, to)| {
                    assert_eq!(owner, 900);
                    (from, to)
                })
                .collect::<Vec<_>>()
        };
        let keep = |_: &mut CoreConfig| {};
        // it claims its own slot 0 first. a: outside the view, up to the window above the highest slot that is known
        assert_eq!(ranges(None, keep), [(1, 6), (6, 8)]);
        // b: in the view and not born, whether it has joined or not
        for joined in [false, true] {
            let said = Heartbeat {
                joined,
                ..beat(0, None)
            };
            assert_eq!(ranges(Some(said), keep), [(0, 5), (5, 8)]);
        }
        // a born owner claims its slots itself
        assert_eq!(ranges(Some(beat(0, Some(0))), keep), []);
    }

    /// r15: the lowest id does not hold the duty when it cannot do it
    #[test]
    fn the_duty_goes_to_the_lowest_voter_that_is_joined_near_and_able() {
        // what nodes 70 and 200 say -> whether node 300 revokes the slots of node 900
        let starts = |first: Heartbeat, second: Heartbeat| {
            let mut core = five(300, |_| {});
            core.on_message(1, 400, entries(120));
            core.drain();
            hear(&mut core, 600, 70, first);
            hear(&mut core, 600, 200, second);
            hear(&mut core, 600, 400, beat(120, Some(0)));
            core.tick(650);
            owners_asked(&core.drain()).contains(&900)
        };
        let up = |cursor| beat(cursor, Some(0));
        assert!(!starts(up(120), up(120)));
        assert!(!starts(up(21), up(120)));
        // a window behind, or not joined
        assert!(!starts(up(20), up(120)));
        assert!(starts(up(20), up(20)));
        assert!(starts(beat(120, None), up(20)));
        // below a base of the view
        let cut = Heartbeat {
            base: 110,
            ..up(120)
        };
        assert!(!starts(up(100), cut.clone()));
        assert!(!starts(cut.clone(), up(100)));

        // for itself it takes the highest cursor of the view
        let own = |cursor| {
            let mut core = five(70, |_| {});
            for id in [200, 300, 400] {
                hear(&mut core, 600, id, up(cursor));
            }
            core.tick(650);
            owners_asked(&core.drain())
        };
        assert_eq!((own(99), own(100)), ([900].into(), [].into()));

        // a new link takes the duty from nobody: what the peer said on the last one counts until it speaks
        let mut core = five(200, |_| {});
        core.on_message(1, 400, entries(120));
        for id in [70, 300, 400] {
            hear(&mut core, 600, id, up(120));
        }
        core.on_link_up(610, 70);
        core.drain();
        core.tick(650);
        assert_eq!(owners_asked(&core.drain()), [].into());
    }

    fn entries(to: Slot) -> Msg {
        Msg::Entries {
            entries: (0..to).map(|slot| (slot, Value::Noop)).collect(),
            noops: Vec::new(),
        }
    }

    /// r10: node 1 is a member without a vote. it leads no view, and a value that it accepted is no value
    /// to choose
    #[test]
    fn a_member_that_does_not_vote_leads_nothing_and_answers_nothing() {
        let table = || state(&[1, 70, 200, 900], &[1]);
        let start = |me| {
            let mut core = Core::rebuild(
                config(me, table()),
                None,
                [WalRecord::joined(0, 0), WalRecord::Born],
            );
            core.tick(0);
            core.drain();
            core
        };
        let mut learner = start(1);
        for id in [70, 200] {
            hear(&mut learner, 600, id, beat(0, Some(0)));
        }
        learner.tick(650);
        let mut core = start(70);
        for id in [1, 200] {
            hear(&mut core, 600, id, beat(0, Some(0)));
        }
        core.tick(650);
        assert_eq!(learner.view().first(), Some(&1));
        assert_eq!(asked(&learner.drain()), BTreeSet::new());

        let out = core.drain();
        let (ballot, owner, from, to) = *asked(&out).first().expect("node 70 leads");
        core.synced();
        for out in out {
            if let Output::Send { to: 1, msg, .. } = out {
                learner.on_message(650, 70, msg);
            }
        }
        let said = learner.drain();
        let voted =
            |r: &WalRecord| matches!(r, WalRecord::Promise { .. } | WalRecord::Accept { .. });
        assert!(!written(&said).iter().any(voted), "{said:?}");
        let old = Ballot {
            round: 0,
            node: 900,
        };
        let promise = |accepted| Msg::Promise {
            ballot,
            owner,
            from,
            to,
            accepted,
            decided: Vec::new(),
            noops: Vec::new(),
        };
        let value = Value::Entry(numbered(900, 1).into());
        core.on_message(651, 1, promise(vec![(2, old, value.clone())]));
        let accepts = |out: Vec<Output>| {
            let values = out.into_iter().filter_map(|out| match out {
                Output::Send {
                    to: 200,
                    msg: Msg::Accept { values, .. },
                    ..
                } => Some(values),
                _ => None,
            });
            values.collect::<Vec<_>>()
        };
        assert!(accepts(core.drain()).is_empty());
        core.on_message(652, 200, promise(Vec::new()));
        assert_eq!(accepts(core.drain()), [Vec::new()]);
    }

    /// cores over links that lose nothing but what goes to or from a stopped node, and what a schedule
    /// takes away
    struct Net {
        now: u64,
        cores: BTreeMap<NodeId, Core>,
        wals: BTreeMap<NodeId, Vec<WalRecord>>,
        delivered: BTreeMap<NodeId, Vec<Value>>,
        stopped: BTreeSet<NodeId>,
        lost: fn(NodeId, NodeId, &Msg) -> bool,
        notes: BTreeMap<NodeId, Vec<PeerRecord>>,
    }

    impl Net {
        fn new() -> Net {
            Net::of(&state(&IDS, &[]), |_| {})
        }

        fn of(table: &ConfigState, change: fn(&mut CoreConfig)) -> Net {
            let ids = || table.members.iter().map(|m| m.id);
            let core = |id| {
                let mut cfg = config(id, table.clone());
                cfg.uid = id.into();
                change(&mut cfg);
                (id, Core::rebuild(cfg, None, []))
            };
            let mut net = Net {
                now: 0,
                cores: ids().map(core).collect(),
                wals: ids().map(|id| (id, Vec::new())).collect(),
                delivered: ids().map(|id| (id, Vec::new())).collect(),
                stopped: BTreeSet::new(),
                lost: |_, _, _| false,
                notes: BTreeMap::new(),
            };
            for id in ids() {
                net.link(id);
            }
            net
        }

        /// a new link between the node and each other one
        fn link(&mut self, id: NodeId) {
            let peers: Vec<NodeId> = self.cores.keys().copied().filter(|p| *p != id).collect();
            for peer in peers {
                for (at, other) in [(id, peer), (peer, id)] {
                    let life = self.cores[&other].life();
                    let core = self.cores.get_mut(&at).expect("member");
                    core.on_hello(self.now, other, life).expect("one life");
                }
            }
        }

        /// starts the node again with these records, behind new links
        fn restart(&mut self, id: NodeId, wal: Vec<WalRecord>) {
            let cfg = self.cores[&id].cfg.clone();
            let mut core = Core::rebuild(cfg, None, wal.iter().cloned());
            core.restore_birth(self.notes.entry(id).or_default().iter().cloned());
            self.cores.insert(id, core);
            self.wals.insert(id, wal);
            self.delivered.entry(id).or_default().clear();
            self.stopped.remove(&id);
            self.link(id);
        }

        fn run(&mut self, ms: u64) {
            for _ in 0..ms / 10 {
                self.now += 10;
                for (id, core) in &mut self.cores {
                    if !self.stopped.contains(id) {
                        core.tick(self.now);
                    }
                }
                self.exchange();
            }
        }

        /// drains and hands over messages until none is left
        fn exchange(&mut self) {
            loop {
                let mut sent = Vec::new();
                // a new history opens each link again, and what is under way is lost
                let mut opens = BTreeSet::new();
                for (&id, core) in &mut self.cores {
                    if self.stopped.contains(&id) {
                        continue;
                    }
                    for out in core.drain() {
                        match out {
                            Output::Persist(rec) => self.wals.entry(id).or_default().push(rec),
                            Output::Remember(rec) => self.notes.entry(id).or_default().push(rec),
                            Output::Send { to, msg, .. } => sent.push((id, to, msg)),
                            Output::Deliver { value, .. } => {
                                self.delivered.entry(id).or_default().push(value)
                            }
                            Output::Lineage(_) => drop(opens.insert(id)),
                            Output::Refused { peer, refusal } => {
                                panic!("{id} refuses {peer}: {refusal}")
                            }
                            Output::TwoValues { peer, slot } => {
                                panic!("{peer} proposed two values for slot {slot}")
                            }
                            _ => {}
                        }
                    }
                    core.synced();
                }
                if sent.is_empty() && opens.is_empty() {
                    return;
                }
                for &id in &opens {
                    self.link(id);
                }
                for (from, to, msg) in sent {
                    let cut = opens.contains(&from) || opens.contains(&to);
                    if cut || (self.lost)(from, to, &msg) {
                        continue;
                    }
                    // a new node goes by an old table at first, and that can name a process that is gone
                    let Some(core) = self.cores.get_mut(&to) else {
                        continue;
                    };
                    if !self.stopped.contains(&to) {
                        core.on_message(self.now, from, msg);
                    }
                }
            }
        }

        fn propose(&mut self, at: NodeId) {
            let core = self.cores.get_mut(&at).expect("member");
            core.propose(self.now, entry(at));
            self.run(500);
        }

        /// the origin of each delivered entry with its slot, the same on every running node
        fn entries(&self) -> Vec<(usize, NodeId)> {
            let mut logs = self.delivered.iter();
            let mut running = logs.by_ref().filter(|(id, _)| !self.stopped.contains(id));
            let (_, first) = running.next().expect("a running node");
            assert!(running.all(|(_, log)| log == first));
            first
                .iter()
                .enumerate()
                .filter_map(|(slot, value)| match value {
                    Value::Entry(e) => Some((slot, e.id.origin)),
                    _ => None,
                })
                .collect()
        }
    }

    #[test]
    fn a_cluster_of_sparse_ids_joins_delivers_revokes_and_recovers() {
        let mut net = Net::new();
        net.run(500);
        assert!(net.cores.values().all(|c| c.fence() == Some(0)));
        for id in IDS {
            net.propose(id);
        }
        let owned = |entries: Vec<(usize, NodeId)>| {
            for &(slot, origin) in &entries {
                assert_eq!(origin, IDS[slot % 3]);
            }
            entries.len()
        };
        assert_eq!(owned(net.entries()), 3);

        net.stopped.insert(900);
        net.run(2000);
        net.propose(200);
        net.propose(70);
        assert_eq!(owned(net.entries()), 5);
        assert_eq!(net.cores[&70].view(), &BTreeSet::from([70, 200]));
        // the slots of the stopped node were revoked
        let revoked = |rec: &WalRecord| matches!(rec, WalRecord::Promise { owner: 900, .. });
        assert!(net.wals[&70].iter().any(revoked));

        // the node comes back from its wal and delivers again from slot 0
        let records = net.wals[&900].clone();
        net.restart(900, records);
        net.run(2000);
        net.propose(900);
        assert_eq!(owned(net.entries()), 6);

        let applied = net.cores[&200].cursor() - 1;
        net.cores
            .get_mut(&200)
            .expect("member")
            .on_local_applied(applied);
        net.run(100);
        assert_eq!(net.cores[&70].peer_applied(200), Some(applied));
        assert_eq!(net.cores[&70].peer_applied(3), None);
    }

    /// a process with an empty directory opens its links again and again. its hello is refused and keeps the id
    /// in no view, so the slots of the lost log are revoked
    #[test]
    fn a_node_that_only_says_hello_holds_nobody_up() {
        let five = [70, 200, 300, 400, 900];
        for (ids, empty, dead) in [
            (&IDS[..], 70, None),
            (&IDS, 900, None),
            (&five, 70, Some(300)),
            (&five, 900, Some(300)),
        ] {
            let mut net = Net::of(&state(ids, &[]), |_| {});
            net.run(500);
            for &id in ids {
                net.propose(id);
            }
            net.stopped.extend(dead);
            net.stopped.insert(empty);
            let running = |id: &NodeId| !net.stopped.contains(id);
            let live: Vec<NodeId> = ids.iter().copied().filter(running).collect();
            let pause = net.cores[&live[0]].cfg.suspect_ms / 2;
            for round in 0..20 {
                for at in &live {
                    let hello = Life {
                        uid: 5_000 + round,
                        ..EMPTY
                    };
                    let core = net.cores.get_mut(at).expect("member");
                    core.on_link_down(empty);
                    let refused = core.on_hello(net.now, empty, hello);
                    assert!(matches!(refused, Err(Refusal::LostLog { .. })));
                }
                let at = live[round as usize % live.len()];
                let seq = 2 + round;
                let core = net.cores.get_mut(&at).expect("member");
                core.propose(net.now, numbered(at, seq));
                net.run(pause);
            }
            net.run(pause);
            let entries = net.entries().len();
            assert_eq!(entries, ids.len() + 20, "{ids:?} {empty} {dead:?}");
        }
    }

    /// the reservation of a previous life ends at the window. what node 70 has to propose finds no own slot
    /// below it, and nothing else moves in the ring
    #[test]
    fn an_entry_above_an_idle_window_moves_the_window() {
        let mut net = Net::of(&state(&IDS, &[]), |cfg| cfg.lead_override = Some(4));
        net.run(500);
        net.stopped.insert(70);
        let mut wal = net.wals[&70].clone();
        wal.push(WalRecord::Reserved(4));
        net.restart(70, wal);
        net.run(1_000);
        assert_eq!(net.entries(), []);
        assert_eq!(net.cores[&70].uncertain, None);
        assert!(net.cores[&70].free_slot().is_none());
        net.propose(70);
        assert_eq!(net.entries().len(), 1);
    }

    /// one voter is a majority by itself
    #[test]
    fn a_ring_of_one_voter_chooses_its_entries() {
        let mut net = Net::of(&state(&[70], &[]), |_| {});
        // without a log it never joins: nobody else can know what it decided
        net.run(100);
        assert!(net.cores[&70].joining());
        assert_eq!(net.cores[&70].join_wait(), Some(&peers::Wait::OnlyVoter));
        net.restart(70, vec![WalRecord::joined(0, 0), WalRecord::Born]);
        net.run(100);
        net.propose(70);
        net.propose(70);
        assert_eq!(net.entries(), [(0, 70), (1, 70)]);
        let wal = net.wals[&70].clone();
        net.restart(70, wal);
        net.run(100);
        // and its reservation is settled
        assert_eq!(
            (net.cores[&70].cursor(), net.cores[&70].uncertain),
            (64, None)
        );
        net.propose(70);
        assert_eq!(net.entries().len(), 3);
        let core = net.cores.get_mut(&70).unwrap();
        core.propose(net.now, numbered(70, 99));
        let output = core.drain();
        assert!(output.iter().any(|o| matches!(o, Output::Deliver {
            value: Value::Entry(e), early: false, ..
        } if e.id.seq == 99)));
        assert!(
            !output
                .iter()
                .any(|o| matches!(o, Output::Deliver { early: true, .. }))
        );
    }
}
