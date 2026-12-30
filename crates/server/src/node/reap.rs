//! the node actor's side of the background reap (decisions B8): whose turn it is, the Reap entries
//! under way and what they reaped.

use std::collections::{BTreeMap, VecDeque};

use bytes::Bytes;
use valkeyraft_proto::{EntryId, NodeId, Slot};
use valkeyraft_resp::{parse_int, split_array};

use super::{LATENCY_SAMPLES, Node};
use crate::api::AppliedReplies;

const NOT_REAPING: &[u8] = b"-ERR this node does not reap now\r\n";
const UNDER_WAY: &[u8] = b"-ERR a reap of this database is under way\r\n";

/// Reap entries of this process. one leaves `under_way` when it is applied here or refused, or when the store
/// starts above its slot, not when its waiter is answered: after a lost quorum the core still proposes the
/// entry again
#[derive(Default)]
pub(super) struct Reaps {
    /// the database of each, and the last slot that it got
    under_way: BTreeMap<EntryId, (u8, Option<Slot>)>,
    pub(super) keys: u64,
    /// passes of this node's reaper that failed in a row
    pub(super) failed_passes: u32,
    /// t_eff at apply minus the key's deadline, ms, of the last keys reaped
    pub(super) latencies: VecDeque<u64>,
    clock_blocked: bool,
}

impl Reaps {
    pub(super) fn proposed(&mut self, id: EntryId, db: u8) {
        self.under_way.insert(id, (db, None));
    }

    pub(super) fn placed(&mut self, id: EntryId, slot: Slot) {
        if let Some((_, last)) = self.under_way.get_mut(&id) {
            *last = Some(slot);
        }
    }

    /// the store starts at this slot, so nothing reports the apply of an entry below it, and the core has dropped
    /// one that an install passed. one whose slot was decided as something else can wait for its next slot in the
    /// core: then its database is free too early, which costs a second entry and no key (decisions B8)
    pub(super) fn passed(&mut self, start: Slot) {
        self.under_way
            .retain(|_, (_, slot)| slot.is_none_or(|slot| slot >= start));
    }

    pub(super) fn refused(&mut self, id: EntryId) {
        self.under_way.remove(&id);
    }

    pub(super) fn awaits_report(&self, id: EntryId) -> bool {
        self.under_way.contains_key(&id)
    }

    /// counts the deadlines the apply of this process's Reap entry reported. an entry of an earlier
    /// process replayed at startup is not counted, nor one whose reply a rebuild lost
    pub(super) fn applied(&mut self, id: EntryId, replies: Option<&AppliedReplies>, t_eff: u64) {
        if self.under_way.remove(&id).is_none() {
            return;
        }
        let Some(AppliedReplies::Backend(replies)) = replies else {
            return;
        };
        for deadline in replies.iter().flat_map(deadlines) {
            self.keys += 1;
            if self.latencies.len() == LATENCY_SAMPLES {
                self.latencies.pop_front();
            }
            self.latencies.push_back(t_eff.saturating_sub(deadline));
        }
    }
}

/// the integers of a Reap entry's reply, an array the applier has checked
fn deadlines(reply: &Bytes) -> Vec<u64> {
    split_array(reply)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|d| u64::try_from(parse_int(d)?).ok())
        .collect()
}

impl Node {
    /// one node of the data view reaps: the lowest id of those that do not give way, or the lowest of all when each one
    /// does. it stops while it does not admit data commands and new entries, or is told to stop.
    /// two nodes can take themselves for that one until the next heartbeat, as with two views. that costs a second scan
    /// and no key: decisions B8, turn, "the guard makes the second entry a no-op"
    pub(super) fn reaps_now(&self) -> bool {
        self.admission().is_none()
            && self.core.log_full().is_none()
            && !self.status.drain.begun()
            && self.reaper() == Some(self.config.node_id)
    }

    fn reaper(&self) -> Option<NodeId> {
        let view = self.core.data_view();
        view.min_by_key(|&id| (self.gives_way(id), id))
    }

    pub(super) fn reap_turn(&mut self) -> bool {
        if !self.reaps_now() {
            return false;
        }
        let refusal = self.clock_refusal(self.status.wall_ms());
        if let Some(side) = refusal
            && !self.reaps.clock_blocked
        {
            crate::log::limited!(
                warn,
                None,
                event = "clock",
                ?side,
                "clock admission stopped background reap"
            );
        }
        self.reaps.clock_blocked = refusal.is_some();
        refusal.is_none()
    }

    /// why a Reap entry for `db` is not proposed now
    pub(super) fn reap_refusal(&self, db: u8) -> Option<Bytes> {
        if !self.reaps_now() {
            Some(Bytes::from_static(NOT_REAPING))
        } else if self.reaps.under_way.values().any(|&(other, _)| other == db) {
            Some(Bytes::from_static(UNDER_WAY))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests;
