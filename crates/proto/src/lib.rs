//! shared types of valkeyraft: node ids, slots, entries, modes.
//! see docs/decisions.md for the contract.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub mod script;

/// node id, 0..n-1 (mvp: n = 3, static membership)
pub type NodeId = u16;

/// never the id of a node: the target of a hello that names none
pub const NO_NODE: NodeId = NodeId::MAX;

/// position in the cluster-wide total order; slot s is owned by node s % n
pub type Slot = u64;

/// which history a node belongs to
pub type Lineage = [u8; 16];

/// durability mode of a write, chosen per client connection
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum Mode {
    /// ordered like every write; constant-reply commands are acked after the local durable log append
    Async,
    /// reply after the slot is chosen by a majority and applied locally
    #[default]
    Quorum,
    /// quorum plus every node of the current view applied the slot
    Full,
}

impl Mode {
    pub fn parse(s: &[u8]) -> Option<Mode> {
        match s.to_ascii_lowercase().as_slice() {
            b"async" => Some(Mode::Async),
            b"quorum" => Some(Mode::Quorum),
            b"full" => Some(Mode::Full),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Async => "async",
            Mode::Quorum => "quorum",
            Mode::Full => "full",
        }
    }
}

/// unique id of an entry: origin node, origin process incarnation (boot time ms), per-incarnation counter
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EntryId {
    pub origin: NodeId,
    pub incarnation: u64,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntryKind {
    /// one normalised client command (may expand to several backend commands)
    Cmd,
    /// a client MULTI/EXEC block
    Txn,
    /// no backend effect; used by RING SYNC (causal-read barrier)
    Barrier,
    /// background expiry reclamation of the listed keys
    Reap,
}

/// one ordered write. cmds are argv vectors already normalised at the origin (deterministic everywhere).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub id: EntryId,
    /// origin wall clock at proposal, ms since unix epoch; drives log-time expiry (t_eff)
    pub ts_ms: u64,
    /// origin-chosen seed for deterministic pseudo-random helpers (spop)
    pub seed: u64,
    /// client-selected database, 0..=15
    pub db: u8,
    pub kind: EntryKind,
    pub mode: Mode,
    /// declared keys touched by cmds (used for reaping)
    pub keys: Vec<Bytes>,
    /// backend commands to run inside the apply transaction, in order
    pub cmds: Vec<Vec<Bytes>>,
    /// command boundaries inside a transaction, in increasing `at` order (decisions A10)
    pub boundaries: Vec<Boundary>,
    /// WATCH read set of a transaction: one record per watched key (decisions B1). empty outside WATCH
    pub watch: Vec<Watch>,
    /// what the entry writes besides `keys` in `db`: cross-database keys, whole databases, all databases (decisions B1). WATCH certification counts these
    pub touches: Vec<Touch>,
}

/// the start of a client command after the first of a transaction: its declared keys are
/// reaped right before cmds[at], so it observes the expiry of the commands before it
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Boundary {
    pub at: u32,
    pub keys: Vec<Bytes>,
}

/// one watched key: the transaction aborts when an entry at a slot >= `from` touches it, or when `deadline` lies in (seen_ms, t_eff of the transaction] (decisions B1)
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watch {
    pub db: u8,
    pub key: Bytes,
    /// first slot whose writes conflict: the origin's applied watermark + 1 when WATCH ran (0 when nothing was applied)
    pub from: Slot,
    /// instant of the observation: the larger of the t_eff of slot from - 1 (0 when from is 0) and the origin's wall clock at WATCH
    pub seen_ms: u64,
    /// the key's deadline (PEXPIRETIME, ms) as read at WATCH on a flagged read connection after from was taken: -1 no deadline, -2 no key
    pub deadline: i64,
}

/// a write outside the entry's declared keys in its db (decisions B1)
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Touch {
    /// one key of another database (MOVE, COPY ... DB n)
    Key { db: u8, key: Bytes },
    /// every key of one database (FLUSHDB, SWAPDB)
    Db(u8),
    /// every key of every client database (FLUSHALL)
    All,
}

/// what a member of the cluster holds
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    /// a backend with the data
    Data,
    /// the log only
    Arbiter,
}

/// unique id of a change of the configuration, as `EntryId` is of an entry
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeId {
    pub origin: NodeId,
    pub incarnation: u64,
    pub seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    /// adds a member without a vote
    Add {
        id: NodeId,
        addr: String,
        kind: Kind,
    },
    /// gives it a vote; uid is that of its wal
    Promote {
        id: NodeId,
        uid: u64,
    },
    Remove {
        id: NodeId,
    },
    SetAddr {
        id: NodeId,
        addr: String,
    },
}

/// one ordered change of the configuration
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigChange {
    pub id: ChangeId,
    /// the epoch that it changes; it is void on any other
    pub expects: u32,
    pub op: Op,
}

/// `Value::Control` of this kind sets the level of the cluster; the body is the level, a postcard u16
pub const CONTROL_LEVEL: u16 = 1;

/// value decided for a slot
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Value {
    Noop,
    Entry(SharedEntry),
    /// a proposed membership or address change
    Config(ConfigChange),
    /// an item for the nodes and not for the backend, which a build can store without knowing its
    /// kind. reserved for future use
    Control {
        kind: u16,
        body: Bytes,
    },
}

/// copies of a proposal share its arguments. changing one copy preserves the other values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SharedEntry(std::sync::Arc<Entry>);

impl SharedEntry {
    pub fn downgrade(&self) -> std::sync::Weak<Entry> {
        std::sync::Arc::downgrade(&self.0)
    }
}

impl From<Entry> for SharedEntry {
    fn from(entry: Entry) -> Self {
        Self(std::sync::Arc::new(entry))
    }
}

impl std::ops::Deref for SharedEntry {
    type Target = Entry;

    fn deref(&self) -> &Entry {
        &self.0
    }
}

impl std::ops::DerefMut for SharedEntry {
    fn deref_mut(&mut self) -> &mut Entry {
        std::sync::Arc::make_mut(&mut self.0)
    }
}

/// reserved backend database for valkeyraft state
pub const STATE_DB: u8 = 16;
/// number of client-visible databases (0..=15)
pub const CLIENT_DBS: u8 = 16;
/// applied marker in state db, either pending or a verified slot and effective time (see decisions A9)
pub const MARKER_KEY: &str = "__vr:applied";
/// verified copy of the published marker in the state db (decisions A9)
pub const VERIFIED_KEY: &str = "__vr:verified";
/// temporary apply receipts in the state database
pub const APPLY_RECEIPTS_KEY: &str = "__vr:apply-evidence";
/// first bytes of the guarded preamble of a client script (after its shebang line, if any)
pub const SCRIPT_GUARD: &str = "--[[valkeyraft:guard]]";
/// error codes at a command position of an apply transaction that mean the transaction committed
/// partially (A9); every other error reply there is deterministic and an ordinary reply. the script
/// preamble rewrites a script's own error with one of these codes to ERR, so at a script position
/// they are backend faults too (decisions B3)
pub const INFRA_ERRORS: [&[u8]; 11] = [
    b"OOM",
    b"LOADING",
    b"MISCONF",
    b"BUSY",
    b"NOSCRIPT",
    b"READONLY",
    b"MASTERDOWN",
    b"CLUSTERDOWN",
    b"NOAUTH",
    b"NOPERM",
    b"EXECABORT",
];
/// list in the state db: the backend argv (RESP-encoded) of every ordered ACL SETUSER and ACL DELUSER,
/// in log order, failed ones included (decisions B6)
pub const ACL_LOG_KEY: &str = "__vr:acl:log";
/// hash in the state db of client script bodies by digest
pub const SCRIPT_REGISTRY_KEY: &str = "__vr:scripts";
/// backend ACL name prefix of client users: the client user `u` is `vr:u` (decisions B6)
pub const ACL_USER_PREFIX: &[u8] = b"vr:";

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> Entry {
        Entry {
            id: EntryId {
                origin: 1,
                incarnation: 9,
                seq: 4,
            },
            ts_ms: 1_700_000_000_000,
            seed: 7,
            db: 3,
            kind: EntryKind::Txn,
            mode: Mode::Quorum,
            keys: vec![Bytes::from_static(b"a")],
            cmds: vec![vec![Bytes::from_static(b"SET"), Bytes::from_static(b"a")]],
            boundaries: vec![Boundary {
                at: 1,
                keys: vec![Bytes::from_static(b"b")],
            }],
            watch: Vec::new(),
            touches: Vec::new(),
        }
    }

    #[test]
    fn entry_with_phase2_fields_round_trips() {
        let mut e = entry();
        e.watch = vec![
            Watch {
                db: 0,
                key: Bytes::from_static(b"w"),
                from: 0,
                seen_ms: 0,
                deadline: -2,
            },
            Watch {
                db: 3,
                key: Bytes::from_static(b"x"),
                from: 42,
                seen_ms: 1_699_999_999_999,
                deadline: 1_700_000_000_500,
            },
        ];
        e.touches = vec![
            Touch::Key {
                db: 5,
                key: Bytes::from_static(b"m"),
            },
            Touch::Db(2),
            Touch::All,
        ];
        let v = Value::Entry(e.into());
        let bytes = postcard::to_allocvec(&v).unwrap();
        let Value::Entry(entry) = &v else {
            unreachable!()
        };
        // The wire and WAL encode the tag followed directly by the entry fields.
        let mut previous = vec![1];
        previous.extend(postcard::to_allocvec(&**entry).unwrap());
        assert_eq!(bytes, previous);
        assert_eq!(postcard::from_bytes::<Value>(&bytes).unwrap(), v);
    }

    #[test]
    fn empty_phase2_fields_round_trip() {
        for v in [Value::Noop, Value::Entry(entry().into())] {
            let bytes = postcard::to_allocvec(&v).unwrap();
            assert_eq!(postcard::from_bytes::<Value>(&bytes).unwrap(), v);
        }
    }
}
