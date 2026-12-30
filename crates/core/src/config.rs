//! the configuration of a cluster and the verdict on a change of it.
//! pure functions of the decided log, so every node gets the same result.

use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use valkeyraft_proto::{ConfigChange, Kind, Lineage, NO_NODE, NodeId, Op, Slot};

/// slots from the decision of a ring change to its first slot
pub const LEAD: u64 = 16_384;
/// a vote is a bit of a u64
pub const MAX_VOTERS: usize = 63;
pub const MAX_MEMBERS: usize = 64;
pub const MAX_ADDR_LEN: usize = 255;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub id: NodeId,
    pub kind: Kind,
    /// false: a learner
    pub voting: bool,
    /// of its wal, at the promotion; none for a member of the first state, whose uid stands in the `Birth`
    pub uid: Option<u64>,
    /// a hint where to dial, and no part of the digest
    pub addr: String,
}

/// the configuration from slot `start` on
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigState {
    /// one more for each valid change; 0 is the genesis
    pub epoch: u32,
    pub start: Slot,
    /// the epoch of the last change of the voters or owners
    pub ring: u32,
    /// first slot of that ring, the origin of the owner map
    pub ring_start: Slot,
    /// `LEAD`, equal in every state of a cluster
    pub lead: u64,
    /// every id below it was used
    pub next_id: NodeId,
    /// ascending ids
    pub members: Vec<Member>,
}

/// what a node needs to start its log at a slot
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigBase {
    pub at: Slot,
    /// of slot `at`
    pub current: ConfigState,
    /// a decided ring change that starts above `at`
    pub pending: Option<ConfigState>,
}

/// the first state of a cluster without the wals of its voters. every node of one first start has the same
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct First {
    pub epoch: u32,
    pub start: Slot,
    pub digest: u64,
    /// of a restore or of the offline recovery; none for a genesis
    pub origin: Option<Lineage>,
}

/// the birth list: the wal of each voter of the first state. a wal has one in its life
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Birth {
    pub first: First,
    /// in ascending order of the ids
    pub uids: Vec<(NodeId, u64)>,
}

/// an offline decision to keep this wal and start a new history at its cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    pub old: Lineage,
    /// exclusive: each slot below this one belongs to the old history
    pub next: Slot,
    pub uid: u64,
    /// hash of the old lineage, the operator's recovery id and fresh random bytes
    pub origin: Lineage,
}

impl Recovery {
    /// the identity comes from the last decided configuration. its promotion uid is
    /// part of the ring digest, but the first identity excludes uids (r5).
    pub fn birth(
        &self,
        old: Option<Lineage>,
        me: NodeId,
        uid: u64,
        cursor: Slot,
        newest: &ConfigState,
    ) -> Result<Birth, &'static str> {
        if Some(self.old) != old {
            return Err("recovery names another old lineage");
        }
        if self.uid != uid {
            return Err("recovery names another wal uid");
        }
        if self.next != cursor || self.next == Slot::MAX {
            return Err("recovery boundary differs from the decided cursor");
        }
        let [member] = newest.members.as_slice() else {
            return Err("recovery requires one member");
        };
        if newest.start > cursor
            || newest.role(me) != Role::Member
            || member.uid.is_some_and(|named| named != uid)
        {
            return Err("recovery requires the surviving wal as the sole active data voter");
        }
        let mut first = newest.clone();
        first.members[0].uid = None;
        let first = First {
            start: self.next,
            ..First::of(&first, Some(self.origin))
        };
        Ok(Birth {
            first,
            uids: vec![(me, uid)],
        })
    }
}

/// the answer to `Msg::BaseReq`
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Base {
    /// the base of the log of the sender
    pub log: ConfigBase,
    /// the configuration at the cursor of the sender
    pub now: ConfigBase,
    pub birth: Option<Birth>,
    pub lineage: Option<Lineage>,
}

/// why a decided change has no effect
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Void {
    /// made for another epoch, or decided while a ring change is pending
    Superseded,
    /// does not fit the configuration
    Invalid,
    /// no verdict: its slot was decided as a noop, which only the node that proposed it can tell. it
    /// is not proposed again
    Revoked,
    /// no verdict: it was still without a slot when the node that had taken it over was removed, so it
    /// is in no log
    Removed,
}

/// too few voters of the ring that a change makes could take part in it now
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoMajority {
    pub alive: usize,
    pub voters: usize,
    pub needed: usize,
}

/// what a configuration says about a node
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// votes, owns slots and has a backend
    Member,
    Learner,
    /// votes without a backend and owns no slot
    Arbiter,
    ArbiterLearner,
    /// a member of an earlier configuration. it still votes on the slots of its rings
    Removed,
    /// its id was never used
    Candidate,
}

impl ConfigState {
    /// `nodes` data voters with the ids 0..nodes, which own the slots by s % nodes. without a node it stands
    /// for no table: no change makes a state without members
    pub fn genesis(nodes: u8) -> Self {
        Self::first(0..nodes.into())
    }

    /// data voters with these ascending ids. the owner of a slot is the one at place s % n of the list
    pub fn first(ids: impl IntoIterator<Item = NodeId>) -> Self {
        let member = |id| Member {
            id,
            kind: Kind::Data,
            voting: true,
            uid: None,
            addr: String::new(),
        };
        let members: Vec<_> = ids.into_iter().map(member).collect();
        ConfigState {
            epoch: 0,
            start: 0,
            ring: 0,
            ring_start: 0,
            lead: LEAD,
            next_id: members.last().map_or(0, |last| last.id + 1),
            members,
        }
    }

    pub fn voters(&self) -> impl Iterator<Item = &Member> {
        self.members.iter().filter(|m| m.voting)
    }

    pub fn role(&self, id: NodeId) -> Role {
        match self.members.iter().find(|m| m.id == id) {
            Some(m) => match (m.kind, m.voting) {
                (Kind::Data, true) => Role::Member,
                (Kind::Data, false) => Role::Learner,
                (Kind::Arbiter, true) => Role::Arbiter,
                (Kind::Arbiter, false) => Role::ArbiterLearner,
            },
            None if id < self.next_id => Role::Removed,
            None => Role::Candidate,
        }
    }

    /// a learner this many slots behind is not promoted, and a voter counts for no new ring
    pub fn promote_lag(&self) -> u64 {
        self.lead / 2
    }

    pub fn majority(&self) -> usize {
        self.voters().count() / 2 + 1
    }

    /// the voters with data: each owns one slot of a period
    pub fn owners(&self) -> impl Iterator<Item = &Member> {
        self.voters().filter(|m| m.kind == Kind::Data)
    }

    pub fn period(&self) -> u64 {
        self.owners().count().max(1) as u64
    }

    /// none below the ring, and in a ring without owners
    pub fn owner(&self, slot: Slot) -> Option<NodeId> {
        let at = slot.checked_sub(self.ring_start)? % self.period();
        self.owners().nth(at as usize).map(|m| m.id)
    }

    /// where the change that made this state was decided; none for the genesis
    pub fn decided_at(&self) -> Option<Slot> {
        let ahead = if self.ring == self.epoch {
            self.lead
        } else {
            1
        };
        self.start.checked_sub(ahead).filter(|_| self.epoch != 0)
    }

    /// 64-bit FNV-1a over every field but the addresses, integers in little endian. it finds a wrong
    /// file and a defect, and stops no attacker
    pub fn digest(&self) -> u64 {
        let mut bytes = Vec::new();
        bytes.extend(self.epoch.to_le_bytes());
        bytes.extend(self.start.to_le_bytes());
        bytes.extend(self.ring.to_le_bytes());
        bytes.extend(self.ring_start.to_le_bytes());
        bytes.extend(self.lead.to_le_bytes());
        bytes.extend(self.next_id.to_le_bytes());
        for m in &self.members {
            bytes.extend(m.id.to_le_bytes());
            bytes.push(match m.kind {
                Kind::Data => 0,
                Kind::Arbiter => 1,
            });
            bytes.push(m.voting.into());
            bytes.push(m.uid.is_some().into());
            bytes.extend(m.uid.unwrap_or(0).to_le_bytes());
        }
        fnv1a(&bytes)
    }

    /// the verdict on a change that is decided at `slot`, when `self` is the newest state of the
    /// table, a pending one included: the state that it makes, or why it has no effect
    pub fn change(&self, slot: Slot, change: &ConfigChange) -> Result<ConfigState, Void> {
        if change.expects != self.epoch || slot < self.start {
            return Err(Void::Superseded);
        }
        let mut next = self.clone();
        // the voters or owners change
        let ring = match &change.op {
            Op::Add { id, addr, kind } => {
                let arbiter = |m: &Member| m.kind == Kind::Arbiter;
                if *id < self.next_id
                    || *id == NO_NODE
                    || addr.len() > MAX_ADDR_LEN
                    || (*kind == Kind::Arbiter && self.members.iter().any(arbiter))
                    || self.members.len() >= MAX_MEMBERS
                {
                    return Err(Void::Invalid);
                }
                next.next_id = id + 1;
                next.members.push(Member {
                    id: *id,
                    kind: *kind,
                    voting: false,
                    uid: None,
                    addr: addr.clone(),
                });
                false
            }
            Op::Promote { id, uid } => {
                let voters = self.voters().count();
                let member = next.member(*id)?;
                if member.voting || voters >= MAX_VOTERS {
                    return Err(Void::Invalid);
                }
                member.voting = true;
                member.uid = Some(*uid);
                true
            }
            Op::Remove { id } => {
                let voting = next.member(*id)?.voting;
                next.members.retain(|m| m.id != *id);
                if next.owners().next().is_none() {
                    return Err(Void::Invalid);
                }
                voting
            }
            Op::SetAddr { id, addr } => {
                if addr.len() > MAX_ADDR_LEN {
                    return Err(Void::Invalid);
                }
                next.member(*id)?.addr.clone_from(addr);
                false
            }
        };
        // a sum that does not fit is void on every node alike
        next.epoch = self.epoch.checked_add(1).ok_or(Void::Invalid)?;
        let ahead = if ring { self.lead } else { 1 };
        next.start = slot.checked_add(ahead).ok_or(Void::Invalid)?;
        if ring {
            next.ring = next.epoch;
            next.ring_start = next.start;
        }
        Ok(next)
    }

    fn member(&mut self, id: NodeId) -> Result<&mut Member, Void> {
        let mut members = self.members.iter_mut();
        members.find(|m| m.id == id).ok_or(Void::Invalid)
    }
}

/// why no first state comes of a backup and a list of voters
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoRestore {
    /// no voter of the backup
    NotVoter(NodeId),
    /// nobody on the list has data
    NoOwner,
    /// the backup has the last epoch
    Epochs,
}

impl fmt::Display for NoRestore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NoRestore::NotVoter(id) => write!(f, "node {id} is no voter of the backup"),
            NoRestore::NoOwner => write!(f, "no voter on the list has data"),
            NoRestore::Epochs => write!(f, "the backup has the last epoch"),
        }
    }
}

impl ConfigState {
    /// the first state of the history that begins at `next` with a backup. `self` is
    /// the newest state of the backup, a pending one included. the voters on the list stay, with their kinds and
    /// addresses. nothing else does: no learner, no pending change, and no uid, because the birth names the new
    /// wals. so each node gets the same state from one backup and one list. two runs differ in `First::origin`
    pub fn restored(&self, next: Slot, voters: &[NodeId]) -> Result<ConfigState, NoRestore> {
        let voter = |id: &&NodeId| self.voters().any(|m| m.id == **id);
        if let Some(id) = voters.iter().find(|id| !voter(id)) {
            return Err(NoRestore::NotVoter(*id));
        }
        let epoch = self.epoch.checked_add(1).ok_or(NoRestore::Epochs)?;
        let members = self.members.iter().filter(|m| voters.contains(&m.id));
        let state = ConfigState {
            epoch,
            start: next,
            ring: epoch,
            ring_start: next,
            lead: self.lead,
            next_id: self.next_id,
            members: members
                .cloned()
                .map(|m| Member { uid: None, ..m })
                .collect(),
        };
        if state.owners().next().is_none() {
            return Err(NoRestore::NoOwner);
        }
        Ok(state)
    }
}

impl First {
    pub fn of(state: &ConfigState, origin: Option<Lineage>) -> Self {
        First {
            epoch: state.epoch,
            start: state.start,
            digest: state.digest(),
            origin,
        }
    }
}

impl Birth {
    pub fn uid(&self, id: NodeId) -> Option<u64> {
        let at = self.uids.binary_search_by_key(&id, |(id, _)| *id).ok()?;
        Some(self.uids[at].1)
    }

    /// the history that begins with this list. a node computes it and takes it from no other voter
    pub fn lineage(&self, cluster: &str) -> Lineage {
        let mut hash = Sha256::new();
        hash.update("valkeyraft lineage");
        hash.update((cluster.len() as u64).to_le_bytes());
        hash.update(cluster);
        hash.update(self.first.epoch.to_le_bytes());
        hash.update(self.first.start.to_le_bytes());
        hash.update(self.first.digest.to_le_bytes());
        hash.update([self.first.origin.is_some().into()]);
        hash.update(self.first.origin.unwrap_or_default());
        for (id, uid) in &self.uids {
            hash.update(id.to_le_bytes());
            hash.update(uid.to_le_bytes());
        }
        let mut lineage = Lineage::default();
        lineage.copy_from_slice(&hash.finalize()[..size_of::<Lineage>()]);
        lineage
    }
}

/// the one wal whose votes and reports count for a voter: by the birth list, or by the newest state that has
/// the id as a voter. none for every other id, and for a voter of the first state while there is no list
pub fn named_uid<'a>(
    states: impl IntoIterator<Item = &'a ConfigState>,
    birth: Option<&Birth>,
    id: NodeId,
) -> Option<u64> {
    birth.and_then(|birth| birth.uid(id)).or_else(|| {
        let voters = states.into_iter().flat_map(ConfigState::voters);
        let named = voters.filter(|m| m.id == id).last();
        named.and_then(|m| m.uid)
    })
}

impl ConfigBase {
    /// slot 0 with `ConfigState::genesis`
    pub fn genesis(nodes: u8) -> Self {
        ConfigBase {
            at: 0,
            current: ConfigState::genesis(nodes),
            pending: None,
        }
    }

    /// what the next change is judged by
    pub fn newest(&self) -> &ConfigState {
        self.pending.as_ref().unwrap_or(&self.current)
    }

    /// the one in force and the pending one
    pub(crate) fn states(&self) -> impl Iterator<Item = &ConfigState> {
        [&self.current].into_iter().chain(&self.pending)
    }

    /// whether it gives each slot an owner, by one state after the other. a log is read with this check, so no
    /// table that fails it may get into one
    pub fn check(&self) -> Result<(), &'static str> {
        let next = self.pending.as_ref();
        if next.is_some_and(|next| next.start <= self.current.start) {
            return Err("configurations out of order");
        }
        match self.states().all(|state| state.owners().next().is_some()) {
            true => Ok(()),
            false => Err("a configuration that gives its slots no owner"),
        }
    }
}

/// whether a majority of the ring of `next` can take part in it, as the origin of the change sees it at
/// its cursor. `promoted` is the learner that the change names, which passed a check of its own. `word` gives
/// the cursor of a voter that is born and active.
///
/// an arbiter far behind in bytes may have to be excluded, and a voter heard only through
/// another voter may still count. the caller makes both decisions in `word`
pub fn alive_after(
    next: &ConfigState,
    promoted: Option<NodeId>,
    cursor: Slot,
    word: impl Fn(NodeId) -> Option<Slot>,
) -> Result<(), NoMajority> {
    let alive = |id| {
        promoted == Some(id)
            || word(id).is_some_and(|at| cursor.saturating_sub(at) < next.promote_lag())
    };
    let count = NoMajority {
        alive: next.voters().filter(|m| alive(m.id)).count(),
        voters: next.voters().count(),
        needed: next.majority(),
    };
    if count.alive < count.needed {
        return Err(count);
    }
    Ok(())
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests;
