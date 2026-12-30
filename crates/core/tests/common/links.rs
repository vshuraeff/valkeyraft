//! the peer links of the server as the core sees them (a3): a queue that holds so many bytes of values, in
//! front of a wire that needs its time for them. a link that gets more closes with all that waits in it

use std::collections::BTreeMap;

use valkeyraft_core::{Msg, value_bytes_of};
use valkeyraft_proto::{EntryId, NodeId, Value};

/// as the transport of the server opens a closed link again
const RETRY_MS: u64 = 25;

/// what an entry of the simulator weighs
pub fn unit() -> usize {
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    value_bytes_of(&Msg::Propose {
        slot: 0,
        value: Value::Entry(super::entry(id).into()),
        skip_from: 0,
        ring: 0,
    })
}

/// a pair of nodes, the lower id first
type Pair = (NodeId, NodeId);

fn pair(a: NodeId, b: NodeId) -> Pair {
    (a.min(b), a.max(b))
}

#[derive(Default)]
pub struct Links {
    /// bytes of values that the queue of one direction holds. without it nothing waits and nothing closes.
    /// with it no message may come twice
    pub budget: Option<usize>,
    /// how long an entry is on the wire, by link. the others need no time
    pub ms_per_entry: BTreeMap<Pair, u64>,
    /// by direction: the bytes that wait, and when the last of them is through
    waiting: BTreeMap<(NodeId, NodeId), (usize, u64)>,
    /// when a closed link comes up again
    closed: BTreeMap<Pair, u64>,
    pub closings: u64,
    /// the longest time that a heartbeat waited behind values
    pub heartbeat_wait: u64,
}

pub enum Fate {
    /// it is through the wire at this time
    Through(u64),
    /// there is no link
    Lost,
    /// it was too much, and the link closes
    Closes,
}

impl Links {
    pub fn send(&mut self, now: u64, from: NodeId, to: NodeId, msg: &Msg) -> Fate {
        let Some(budget) = self.budget else {
            return Fate::Through(now);
        };
        if self.closed.contains_key(&pair(from, to)) {
            return Fate::Lost;
        }
        let bytes = value_bytes_of(msg);
        let (waiting, free) = self.waiting.entry((from, to)).or_default();
        if *waiting + bytes > budget {
            self.closed.insert(pair(from, to), now + RETRY_MS);
            self.closings += 1;
            return Fate::Closes;
        }
        *waiting += bytes;
        let ms = self.ms_per_entry.get(&pair(from, to)).copied();
        *free = now.max(*free) + ms.unwrap_or(0) * bytes as u64 / unit() as u64;
        if matches!(msg, Msg::Heartbeat(_)) {
            self.heartbeat_wait = self.heartbeat_wait.max(*free - now);
        }
        Fate::Through(*free)
    }

    pub fn arrived(&mut self, from: NodeId, to: NodeId, msg: &Msg) {
        if let Some((waiting, _)) = self.waiting.get_mut(&(from, to)) {
            *waiting -= value_bytes_of(msg);
        }
    }

    /// what the node `from` reads of its queue
    pub fn queued(&self, from: NodeId, to: NodeId) -> usize {
        self.waiting.get(&(from, to)).map_or(0, |(bytes, _)| *bytes)
    }

    /// what was on its way is lost, in both directions
    pub fn empty(&mut self, a: NodeId, b: NodeId) {
        self.waiting.remove(&(a, b));
        self.waiting.remove(&(b, a));
    }

    pub fn idle(&self) -> bool {
        self.waiting.values().all(|(bytes, _)| *bytes == 0)
    }

    pub fn opened(&mut self, a: NodeId, b: NodeId) {
        self.closed.remove(&pair(a, b));
    }

    /// the closed links that come up now
    pub fn due(&self, now: u64) -> Vec<Pair> {
        let due = self.closed.iter().filter(|(_, at)| **at <= now);
        due.map(|(pair, _)| *pair).collect()
    }
}
