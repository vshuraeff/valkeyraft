//! what the actor and the store say about the node, for the admin listener. they only
//! write atomics here and a reader only reads them, so no reader can hold the node up, and no writer a
//! reader. a value is the last one that its writer knew: the ages show how old it is.
//!
//! what decides whether the node is ready is one set, `Turn`, of which a reader gets one turn and never
//! parts of two, and what a turn shows of each peer comes with it. the other values are facts of their own
//! and can come from different moments. one answer takes one `Look`, with one verdict.
//!
//! nothing in here is a key, a value, a name of a user or an address. the one thing taken from a backend is
//! the names of the function libraries of somebody else, by which an operator finds out whose data they are

use std::collections::BTreeSet;
use std::sync::{
    Arc, Mutex, MutexGuard, OnceLock, PoisonError,
    atomic::{
        AtomicBool, AtomicU8, AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
};
use std::time::{Duration, Instant, SystemTime};

use serde_json::json;
use valkeyraft_backend::{Error as BackendError, ReapMode, ReapStats};
use valkeyraft_core::NoTable;
use valkeyraft_core::config::{Birth, First};
use valkeyraft_core::peers::{PeerRecord, Wait, Why};
use valkeyraft_proto::{Lineage, NodeId, Slot};

use crate::clock::Sample;
use crate::config::Config;
use crate::drain::Drain;
use crate::failpoints::WallClock;
use crate::metrics::{Counter, Histogram, Process};
use crate::rollout::{self, Beat, Facts, Link};
use crate::transfer::Donor;
use crate::transport::REFUSED;

mod bases;
mod fetches;
mod order;
use bases::Bases;
pub(crate) use bases::{BaseStats, File, Known, NoCut};
pub(crate) use fetches::FetchStep;
use fetches::Fetches;

/// a node whose actor finished no turn for this long is not alive
const DEAD_TURN: Duration = Duration::from_secs(60);
/// a delivered slot that waits longer for its apply shows a backend that hangs
const HUNG_APPLY: Duration = Duration::from_secs(30);
/// how often the log repeats why the node is not ready
const REPEAT: Duration = Duration::from_secs(30);
/// slots that are delivered within this time share one entry of `Queue`
const SAME_TIME: Duration = Duration::from_millis(100);
/// entries of the ACL log that cost each open of the backend about a second (decisions C15)
const LONG_ACL_LOG: u64 = 100_000;
/// the build of a peer is text of that peer: so many characters at most, and only printable ASCII
const BUILD_LIMIT: usize = 64;

/// why a node is not ready: the first one that applies counts
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Reason {
    Starting,
    Stalled,
    Draining,
    LostLog,
    RolledBack,
    Removed,
    Leaving,
    PeerRefused,
    BackendDown,
    NotAdded,
    /// it needs slots that every other node has cut off, and none has a base file for it yet
    LogCut,
    Joining,
    NoQuorum,
    TooFewWitnesses,
    ForeignData,
    NoBaseFile,
    NoBaseTEff,
    BackendKept,
    Rebuilding,
    Learner,
    /// the data of the backend are newer than the logs of the nodes that it hears, and its own log stands still
    BackendAhead,
    CatchingUp,
    BackendHung,
    SignIn,
    /// `Core::behind`
    Behind,
}

impl Reason {
    pub(crate) const ALL: [Reason; 25] = [
        Self::Starting,
        Self::Stalled,
        Self::Draining,
        Self::LostLog,
        Self::RolledBack,
        Self::Removed,
        Self::Leaving,
        Self::PeerRefused,
        Self::BackendDown,
        Self::NotAdded,
        Self::LogCut,
        Self::Joining,
        Self::NoQuorum,
        Self::TooFewWitnesses,
        Self::ForeignData,
        Self::NoBaseFile,
        Self::NoBaseTEff,
        Self::BackendKept,
        Self::Rebuilding,
        Self::Learner,
        Self::BackendAhead,
        Self::CatchingUp,
        Self::BackendHung,
        Self::SignIn,
        Self::Behind,
    ];

    /// 0 for none
    fn code(reason: Option<Reason>) -> u8 {
        reason.map_or(0, |reason| reason as u8 + 1)
    }

    fn of(code: u8) -> Option<Reason> {
        Some(Self::ALL[usize::from(code).checked_sub(1)?])
    }

    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Stalled => "stalled",
            Self::Draining => "draining",
            Self::LostLog => "lost_log",
            Self::RolledBack => "rolled_back",
            Self::Removed => "removed",
            Self::Leaving => "leaving",
            Self::PeerRefused => "peer_refused",
            Self::BackendDown => "backend_down",
            Self::NotAdded => "not_added",
            Self::LogCut => "log_cut",
            Self::Joining => "joining",
            Self::NoQuorum => "no_quorum",
            Self::TooFewWitnesses => "too_few_witnesses",
            Self::ForeignData => "foreign_data",
            Self::NoBaseFile => "no_base_file",
            Self::NoBaseTEff => "no_base_t_eff",
            Self::BackendKept => "backend_kept",
            Self::Rebuilding => "rebuilding",
            Self::Learner => "learner",
            Self::BackendAhead => "backend_ahead",
            Self::CatchingUp => "catching_up",
            Self::BackendHung => "backend_hung",
            Self::SignIn => "sign_in",
            Self::Behind => "behind",
        }
    }
}

/// how far the store is with its backend
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Backend {
    /// no open has ended since the start or since the last one was lost
    #[default]
    Opening,
    Connect,
    Timeout,
    Config,
    Loading,
    Other,
    /// kept as it is (decisions A9): the log ends below its marker
    KeptAhead,
    /// kept as it is: the log holds something else at its marker
    KeptOther,
    /// kept as it is (decisions C9): the log cannot say what belongs at its marker
    KeptUnproved,
    /// the marker is in the log, but the time below the base is unknown
    NoBaseTEff,
    /// kept as it is, or empty (decisions C9): the log begins above slot 0, and no base file has the rest
    NoBaseFile,
    /// kept as it is (decisions C9): nothing proves that this node put its data there
    Foreign,
    Open,
}

impl Backend {
    const ALL: [Backend; 13] = [
        Self::Opening,
        Self::Connect,
        Self::Timeout,
        Self::Config,
        Self::Loading,
        Self::Other,
        Self::KeptAhead,
        Self::KeptOther,
        Self::KeptUnproved,
        Self::NoBaseTEff,
        Self::NoBaseFile,
        Self::Foreign,
        Self::Open,
    ];

    fn failed(error: &BackendError) -> Self {
        match error {
            BackendError::Io(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                Self::Timeout
            }
            BackendError::Io(_) | BackendError::Closed => Self::Connect,
            BackendError::Config(_) => Self::Config,
            BackendError::Loading => Self::Loading,
            _ => Self::Other,
        }
    }

    pub(crate) fn kept(self) -> bool {
        self.at_marker() || matches!(self, Self::NoBaseFile | Self::Foreign)
    }

    /// kept for what the log says at its marker
    fn at_marker(self) -> bool {
        matches!(
            self,
            Self::KeptAhead | Self::KeptOther | Self::KeptUnproved | Self::NoBaseTEff
        )
    }

    /// the class of what went wrong. the error itself can repeat a reply, so only the log has it
    fn error_class(self) -> Option<&'static str> {
        match self {
            Self::Connect => Some("connect"),
            Self::Timeout => Some("timeout"),
            Self::Config => Some("config"),
            Self::Loading => Some("loading"),
            Self::Other => Some("other"),
            _ => None,
        }
    }

    fn word(self) -> &'static str {
        match self {
            Self::Opening => "opening",
            Self::Open => "open",
            _ if self.kept() => "kept",
            _ => "down",
        }
    }
}

/// a marker from here on is shown as this one, in words: the state of the backend shares its word
const MARKER_LIMIT: Slot = Slot::MAX >> 8;

/// the state of the backend and, while it is kept, its marker, or how many keys somebody else has there. they
/// fit in one value, so a reader never has the marker of another state
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) backend: Backend,
    pub(crate) marker: Slot,
}

impl Held {
    pub(crate) const OPEN: Self = Self {
        backend: Backend::Open,
        marker: 0,
    };

    fn to_word(self) -> u64 {
        self.marker.min(MARKER_LIMIT) << 8 | self.backend as u64
    }

    fn of(word: u64) -> Self {
        Self {
            backend: Backend::ALL[(word & 0xff) as usize],
            marker: word >> 8,
        }
    }
}

/// where this node stands in the cluster by its own log
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stand {
    /// it has no table
    NotAdded,
    /// nor can it get one: the logs of the others begin above slot 0
    LogCut,
    /// the table at its cursor names it as no voter, or not yet
    Learner,
    /// that table names it as a data voter. no other one serves clients
    Voter,
    Leaving,
    Removed,
}

/// what decides which clients the node admits, as the actor reads it for its own answers
#[derive(Clone, Copy)]
pub(crate) struct Admission {
    pub(crate) stand: Stand,
    /// data commands get no LOADING: the node was ready once and its backend is online
    pub(crate) ready_once: bool,
    pub(crate) backend_online: bool,
    pub(crate) quorum: bool,
    pub(crate) sign_in: bool,
    /// its log holds `Joined` and `Born`, and it has a startup target
    pub(crate) born: bool,
    pub(crate) target_fixed: bool,
    /// a peer is ahead, the logs of all begin above this one, and nobody has a base file
    pub(crate) lacks_a_donor: bool,
    /// `Core::behind`
    pub(crate) behind: bool,
    /// `Node::backend_ahead`
    pub(crate) backend_ahead: bool,
    /// whether a link is refused, and whether the nodes without a refused link are enough for a quorum
    pub(crate) link_refused: bool,
    pub(crate) others_suffice: bool,
}

impl Admission {
    /// none when the node admits data commands and sign-ins
    pub(crate) fn refused(self, backend: Backend) -> Option<Reason> {
        let offline = !self.backend_online;
        let joins = !self.born && self.stand != Stand::Learner;
        if self.stand == Stand::Removed {
            Some(Reason::Removed)
        } else if self.stand == Stand::Leaving {
            Some(Reason::Leaving)
        } else if self.stand == Stand::Voter
            && self.ready_once
            && self.backend_online
            && self.quorum
            && self.sign_in
            && !self.behind
        {
            None
        } else if self.link_refused && (joins || !self.quorum && !self.others_suffice) {
            Some(Reason::PeerRefused)
        } else if offline && backend != Backend::Open && !backend.kept() {
            Some(Reason::BackendDown)
        } else if self.stand == Stand::NotAdded {
            Some(Reason::NotAdded)
        } else if self.stand == Stand::LogCut {
            Some(Reason::LogCut)
        } else if joins {
            Some(Reason::Joining)
        } else if !self.quorum {
            Some(Reason::NoQuorum)
        } else if !self.ready_once && !self.target_fixed {
            Some(Reason::TooFewWitnesses)
        } else if offline && backend == Backend::Foreign {
            Some(Reason::ForeignData)
        } else if offline && backend == Backend::NoBaseFile {
            Some(Reason::NoBaseFile)
        } else if offline && backend == Backend::NoBaseTEff {
            Some(Reason::NoBaseTEff)
        } else if offline && backend.kept() {
            Some(Reason::BackendKept)
        } else if offline {
            Some(Reason::Rebuilding)
        } else if self.lacks_a_donor {
            Some(Reason::LogCut)
        } else if self.stand == Stand::Learner {
            Some(Reason::Learner)
        } else if !self.ready_once && self.backend_ahead {
            Some(Reason::BackendAhead)
        } else if !self.ready_once {
            Some(Reason::CatchingUp)
        } else if self.behind {
            Some(Reason::Behind)
        } else {
            Some(Reason::SignIn)
        }
    }
}

/// the log that an arbiter keeps in memory, as the actor saw it last
pub(crate) struct ArbiterLog {
    pub(crate) limit: u64,
    /// none before the first count
    pub(crate) retained: MaybeSlot,
    /// it holds the writes of the masters back
    pub(crate) hold: AtomicBool,
    /// since when it needs slots that the others have cut off
    pub(crate) behind: Moment,
    pub(crate) first_slot: AtomicU64,
}

impl ArbiterLog {
    fn of(limit_mb: u64) -> Self {
        Self {
            limit: limit_mb << 20,
            retained: MaybeSlot::default(),
            hold: AtomicBool::default(),
            behind: Moment::default(),
            first_slot: AtomicU64::default(),
        }
    }
}

/// what a node sees of an arbiter and of the links between the others, as the actor saw it last
#[derive(Default)]
pub(crate) struct Brake {
    /// since when it takes no new entry, because the log of the arbiter is full
    pub(crate) since: Moment,
    /// commands of clients that ended so
    pub(crate) refused: Counter,
    /// slots of the own log that the arbiter does not have yet. none without one that is heard
    pub(crate) lag: MaybeSlot,
    /// changes of the table of now that it has not delivered. none like `lag`
    pub(crate) lag_epochs: MaybeSlot,
    /// the data voters that this node does not hear and another voter does, and since when there is one
    pub(crate) apart: Mutex<Vec<NodeId>>,
    pub(crate) apart_since: Moment,
}

impl Brake {
    pub(crate) fn held(&self, look: &Look) -> Option<Duration> {
        look.since(self.since.0.load(Relaxed))
    }

    pub(crate) fn apart_for(&self, look: &Look) -> Option<Duration> {
        look.since(self.apart_since.0.load(Relaxed))
    }

    /// for /status and RING INFO, by the names of the metrics
    pub(crate) fn shown(&self, look: &Look) -> [(&'static str, serde_json::Value); 7] {
        let held = self.held(look);
        let apart = self.apart.lock().unwrap();
        let ids: Vec<_> = apart.iter().map(NodeId::to_string).collect();
        [
            ("write_hold", json!(held.map(|_| "arbiter_log_full"))),
            (
                "write_hold_seconds",
                json!(held.map(|age| age.as_secs_f64())),
            ),
            ("write_hold_refused_total", json!(self.refused.get())),
            ("quorum_arbiter_lag_slots", json!(self.lag.get())),
            ("quorum_arbiter_lag_epochs", json!(self.lag_epochs.get())),
            (
                "quorum_apart",
                json!((!ids.is_empty()).then(|| ids.join(","))),
            ),
            (
                "quorum_apart_seconds",
                json!(self.apart_for(look).map(|age| age.as_secs_f64())),
            ),
        ]
    }
}

/// the ages of one moment, for the two questions of a probe
#[derive(Clone, Copy)]
struct Health {
    /// none: no turn was finished, the node starts
    turn_age: Option<Duration>,
    /// a stop has begun
    draining: bool,
    /// what the actor said last
    refused: Option<Reason>,
    /// of the oldest slot that is delivered and not applied
    oldest: Option<Duration>,
    lease: Duration,
}

impl Health {
    /// a restart would repair nothing of what makes a node unready, so only a dead actor counts
    fn alive(self) -> bool {
        self.turn_age.is_none_or(|age| age < DEAD_TURN)
    }

    fn not_ready(self) -> Option<Reason> {
        let Some(turn_age) = self.turn_age else {
            return Some(Reason::Starting);
        };
        if turn_age >= self.lease {
            return Some(Reason::Stalled);
        }
        if self.draining {
            return Some(Reason::Draining);
        }
        match self.refused {
            None | Some(Reason::SignIn | Reason::Learner | Reason::Behind)
                if self.oldest.is_some_and(|age| age > HUNG_APPLY) =>
            {
                Some(Reason::BackendHung)
            }
            refused => refused,
        }
    }
}

/// a moment that one side writes and the other one reads, in microseconds since the start; 0 for none
#[derive(Default)]
pub(crate) struct Moment(AtomicU64);

impl Moment {
    /// it stays the one at which this began, and is none when this does not hold. true: that is news
    pub(crate) fn follow(&self, holds: bool, status: &Status) -> bool {
        let news = (self.0.load(Relaxed) != 0) != holds;
        if news {
            self.0.store(if holds { status.now() } else { 0 }, Relaxed);
        }
        news
    }
}

/// a slot or none
#[derive(Default)]
pub(crate) struct MaybeSlot(AtomicU64);

impl MaybeSlot {
    pub(crate) fn set(&self, slot: Option<Slot>) {
        self.0.store(slot_word(slot), Relaxed);
    }

    pub(crate) fn get(&self) -> Option<Slot> {
        slot_of(self.0.load(Relaxed))
    }
}

fn slot_word(slot: Option<Slot>) -> u64 {
    slot.map_or(0, |slot| slot.saturating_add(1))
}

fn slot_of(word: u64) -> Option<Slot> {
    word.checked_sub(1)
}

/// the first flag is the lowest bit
fn bits(flags: &[bool]) -> u64 {
    let all = flags.iter().rev();
    all.fold(0, |all, &flag| all << 1 | u64::from(flag))
}

/// what the actor says of the votes behind it
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Lease {
    /// what refuses a client with `no_quorum`
    pub(crate) held: bool,
    /// `Core::quorum_margin`
    pub(crate) margin: i64,
    pub(crate) missing: u64,
}

/// where the table and the core put a node
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Place {
    /// it votes in the ring at the cursor, and in the one that is decided and starts above it
    pub(crate) votes: [bool; 2],
    pub(crate) in_view: bool,
    /// it votes there as an arbiter
    pub(crate) arbiter: bool,
    /// `Core::unproved`
    pub(crate) unproved: bool,
}

impl Place {
    fn flags(self) -> [bool; 5] {
        let [now, next] = self.votes;
        [now, next, self.in_view, self.arbiter, self.unproved]
    }

    fn of([now, next, in_view, arbiter, unproved]: [bool; 5]) -> Self {
        Self {
            votes: [now, next],
            in_view,
            arbiter,
            unproved,
        }
    }
}

/// what the log of this node says about it. all but `votes` changes at the join and the birth only
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) uid: u64,
    pub(crate) lineage: Option<Lineage>,
    pub(crate) born: bool,
    pub(crate) votes: u64,
}

/// what the actor knew at the end of one turn: whether clients are refused, and what stands beside that in
/// an answer. the actor alone writes it. the state of the backend is a word of the store, which the actor
/// takes once for a turn, judges by and puts here, so it fits the reason. the progress of a rebuild is not
/// in here: it decides no reason, and it must go on while the actor stands still. what is a replay is here
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Turn {
    /// its end, 0 for none: the node starts. `Status::look_at` sets it
    pub(crate) at: u64,
    /// why a client is refused. `stalled` and `backend_hung` are never here, they follow from the ages, nor
    /// is `draining`
    pub(crate) refused: Option<Reason>,
    pub(crate) held: Held,
    pub(crate) backend_online: bool,
    /// when the oldest slot that waits for its apply was delivered, 0 for none
    pub(crate) oldest: u64,
    pub(crate) cursor: Slot,
    pub(crate) cursor_moved: u64,
    /// `Core::lag`
    pub(crate) lag: Slot,
    pub(crate) applied: Option<Slot>,
    /// time of the log at `applied`, in unix ms, 0 before the first entry
    pub(crate) t_eff: u64,
    /// `Queue::replay_end`
    pub(crate) replay_end: Slot,
    /// below it everything has to be applied, the marker of the backend included
    pub(crate) target: Option<Slot>,
    /// the marker of the backend that runs, while the log has not reached it
    pub(crate) ahead: Option<Slot>,
    pub(crate) fence: Option<Slot>,
    pub(crate) witness: Option<Slot>,
    /// voters of the newest ring that count for the lease. `lease` goes by each open ring
    pub(crate) quorum_votes: u64,
    pub(crate) lease: Lease,
    pub(crate) identity: Identity,
    /// of this node. that of a peer is in `Said`
    pub(crate) place: Place,
    /// `Core::only_log`
    pub(crate) only_log: bool,
}

const WORDS: usize = 27;

impl Turn {
    fn words(self) -> [u64; WORDS] {
        let id = self.identity;
        let lineage = id.lineage.map_or(0, u128::from_be_bytes);
        [
            self.at,
            Reason::code(self.refused).into(),
            self.held.to_word(),
            self.backend_online.into(),
            self.oldest,
            self.cursor,
            self.cursor_moved,
            self.lag,
            slot_word(self.applied),
            self.t_eff,
            self.replay_end,
            slot_word(self.target),
            slot_word(self.ahead),
            slot_word(self.fence),
            slot_word(self.witness),
            self.quorum_votes,
            self.lease.held.into(),
            self.lease.margin as u64,
            self.lease.missing,
            id.uid,
            id.lineage.is_some().into(),
            (lineage >> 64) as u64,
            lineage as u64,
            id.born.into(),
            id.votes,
            bits(&self.place.flags()),
            self.only_log.into(),
        ]
    }

    fn of(words: [u64; WORDS]) -> Self {
        let [
            at,
            refused,
            held,
            online,
            oldest,
            cursor,
            cursor_moved,
            lag,
            applied,
            t_eff,
            replay_end,
            target,
            ahead,
            fence,
            witness,
            quorum_votes,
            lease_held,
            margin,
            missing,
            uid,
            has_lineage,
            lineage_high,
            lineage_low,
            born,
            votes,
            place,
            only_log,
        ] = words;
        let lineage = u128::from(lineage_high) << 64 | u128::from(lineage_low);
        Self {
            at,
            refused: Reason::of(refused as u8),
            held: Held::of(held),
            backend_online: online != 0,
            oldest,
            cursor,
            cursor_moved,
            lag,
            applied: slot_of(applied),
            t_eff,
            replay_end,
            target: slot_of(target),
            ahead: slot_of(ahead),
            fence: slot_of(fence),
            witness: slot_of(witness),
            quorum_votes,
            lease: Lease {
                held: lease_held != 0,
                margin: margin as i64,
                missing,
            },
            identity: Identity {
                uid,
                lineage: (has_lineage != 0).then(|| lineage.to_be_bytes()),
                born: born != 0,
                votes,
            },
            place: Place::of([0, 1, 2, 3, 4].map(|at| place >> at & 1 != 0)),
            only_log: only_log != 0,
        }
    }

    /// slots that are delivered and not applied
    pub(crate) fn queue(&self) -> u64 {
        self.cursor
            .saturating_sub(self.applied.map_or(0, |slot| slot + 1))
    }
}

/// the last turn, or other words that make sense only together. `count` is the number of turns and its
/// lowest bit names the slot of the last one. the one writer fills the other slot and then counts, so a
/// writer that stops anywhere leaves the last turn whole. a reader begins again only when the count moved
/// while it read, so it waits for no writer.
///
/// Release and Acquire on each word: a reader that got a word of a later turn also sees the count that was
/// written before that word, and does not take what it read
struct Turns<const N: usize = WORDS> {
    count: AtomicU64,
    slots: [[AtomicU64; N]; 2],
}

impl<const N: usize> Default for Turns<N> {
    fn default() -> Self {
        Self {
            count: AtomicU64::default(),
            slots: [(); 2].map(|()| [(); N].map(|()| AtomicU64::default())),
        }
    }
}

impl<const N: usize> Turns<N> {
    /// the slot that the next `write` fills
    fn next(&self) -> usize {
        (self.count.load(Relaxed) + 1) as usize & 1
    }

    /// `step` comes after each store. the tests stop the writer there
    fn write(&self, words: [u64; N], mut step: impl FnMut()) {
        for (word, value) in self.slots[self.next()].iter().zip(words) {
            word.store(value, Release);
            step();
        }
        self.count.store(self.count.load(Relaxed) + 1, Release);
        step();
    }

    /// `step` comes before each load of a word
    fn read(&self, step: impl FnMut()) -> [u64; N] {
        self.read_beside(step, |_| ()).0
    }

    /// also what stands beside the words of a turn, in the slot of the same number. the writer stores it
    /// there with Release before it writes that turn
    fn read_beside<T>(
        &self,
        mut step: impl FnMut(),
        mut beside: impl FnMut(usize) -> T,
    ) -> ([u64; N], T) {
        loop {
            let count = self.count.load(Acquire);
            let slot = count as usize & 1;
            let words = self.slots[slot].each_ref().map(|word| {
                step();
                word.load(Acquire)
            });
            let more = beside(slot);
            if self.count.load(Acquire) == count {
                return (words, more);
            }
        }
    }
}

/// the last turn as one answer or one line of the log sees it: one verdict, and every age from one moment
pub(crate) struct Look {
    now: u64,
    pub(crate) turn: Turn,
    /// none when clients may come: /readyz
    pub(crate) reason: Option<Reason>,
    /// whether a restart would not help: /livez
    pub(crate) alive: bool,
}

impl Look {
    /// before the first turn the values of the actor say nothing
    pub(crate) fn starting(&self) -> bool {
        self.turn.at == 0
    }

    pub(crate) fn uptime(&self) -> Duration {
        Duration::from_micros(self.now)
    }

    pub(crate) fn turn_age(&self) -> Option<Duration> {
        self.since(self.turn.at)
    }

    pub(crate) fn apply_oldest(&self) -> Option<Duration> {
        self.since(self.turn.oldest)
    }

    /// up to this look and not to the time of writing: it grows while the writer stands still
    fn since(&self, at: u64) -> Option<Duration> {
        (at != 0).then(|| self.age(at))
    }

    fn age(&self, at: u64) -> Duration {
        Duration::from_micros(self.now.saturating_sub(at))
    }
}

/// `BUILD_LIMIT` bytes of a build, then zeros
type Build = [AtomicU64; BUILD_LIMIT / 8];

/// what a turn shows of one peer
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Said {
    /// this node works with it. an answer leaves every other one out
    pub(crate) listed: bool,
    pub(crate) place: Place,
    pub(crate) link_up: bool,
    /// why there is no link, with a word of `REFUSED`, never beside a link. it is in here because a refusal
    /// decides a reason, which is never shown without its peer
    pub(crate) refused: Option<&'static str>,
    /// none without a heartbeat on the link that is open now
    pub(crate) beat: Option<Beat>,
    /// the wal that the records of this node name for the id
    pub(crate) named: Option<u64>,
    /// that wal has said that it joined, and whether it is born: `PeerRecord::Said`
    pub(crate) said: Option<bool>,
    /// the wal at the other end of the open link, and whether it says that it joined and is born
    pub(crate) wal: Option<(u64, bool, bool)>,
}

const SAID: usize = 4;

impl Said {
    fn words(self) -> [u64; SAID] {
        let beat = self.beat.unwrap_or_default();
        let (uid, joined, born) = self.wal.unwrap_or_default();
        let [votes, votes_next, in_view, arbiter, unproved] = self.place.flags();
        // a word that is not in the list is the last one, `other`
        let known = |word| REFUSED.iter().position(|known| *known == word);
        let refused = (self.refused).map_or(0, |word| known(word).unwrap_or(REFUSED.len() - 1) + 1);
        let flags = [
            self.beat.is_some(),
            beat.ready,
            beat.hears_all,
            beat.joined,
            beat.born,
            self.named.is_some(),
            self.said.is_some(),
            self.said == Some(true),
            self.wal.is_some(),
            joined,
            born,
            self.listed,
            self.link_up,
            votes,
            votes_next,
            in_view,
            arbiter,
            unproved,
        ];
        let flags = bits(&flags) | (refused as u64) << 32;
        [flags, beat.at, self.named.unwrap_or(0), uid]
    }

    /// from one of the two `Peer::said`
    fn shown(words: &[AtomicU64; SAID]) -> Self {
        Self::of(words.each_ref().map(|word| word.load(Acquire)))
    }

    fn of([flags, at, named, uid]: [u64; SAID]) -> Self {
        let flag = |place: u32| flags >> place & 1 != 0;
        let beat = Beat {
            at,
            ready: flag(1),
            hears_all: flag(2),
            joined: flag(3),
            born: flag(4),
            // RING MEMBERS alone shows the rest, and it asks the actor
            ..Beat::default()
        };
        let refused = ((flags >> 32) as usize).checked_sub(1);
        Self {
            listed: flag(11),
            link_up: flag(12),
            place: Place::of([13, 14, 15, 16, 17].map(flag)),
            refused: refused.map(|at| REFUSED[at]),
            beat: flag(0).then_some(beat),
            named: flag(5).then_some(named),
            said: flag(6).then_some(flag(7)),
            wal: flag(8).then_some((uid, flag(9), flag(10))),
        }
    }
}

/// what the actor heard of one other node
pub(crate) struct Peer {
    pub(crate) id: NodeId,
    /// of the last hello, and the one of each of the two turns
    hello: Build,
    builds: [Build; 2],
    /// the words of `Said`, as the build
    says: [AtomicU64; SAID],
    said: [[AtomicU64; SAID]; 2],
    heard: Moment,
    pub(crate) applied: MaybeSlot,
    pub(crate) queued: Counter,
    /// the last heartbeat: the cursor as `slot_word`, when it moved, whether the peer is a witness
    beat: Turns<3>,
    clock: Turns<2>,
    next: Peers,
}

/// every node that this one has worked with since its start. an id is used once, so none of them ever leaves,
/// and a reader waits for nobody
type Peers = OnceLock<Box<Peer>>;

impl Peer {
    fn new(id: NodeId) -> Self {
        Self {
            id,
            hello: Build::default(),
            builds: Default::default(),
            says: Default::default(),
            said: Default::default(),
            heard: Moment::default(),
            applied: MaybeSlot::default(),
            queued: Counter::default(),
            beat: Turns::default(),
            clock: Turns::default(),
            next: Peers::new(),
        }
    }

    pub(crate) fn clock_sample(&self) -> Option<Sample> {
        let [wall_ms, received_ms] = self.clock.read(|| ());
        (wall_ms != 0).then_some(Sample {
            wall_ms,
            received_ms,
        })
    }
}

/// one peer in an answer
pub(crate) struct Shown<'a> {
    pub(crate) peer: &'a Peer,
    pub(crate) said: Said,
    build: Option<String>,
    /// how long ago it was heard
    pub(crate) contact: Option<Duration>,
}

/// the voters of the newest ring
pub(crate) struct Voters {
    pub(crate) nodes: usize,
    /// this node and those whose frames came within the lease
    pub(crate) heard: usize,
    /// `Turn::quorum_votes`. a node that does not vote says nothing of a quorum
    pub(crate) votes: Option<u64>,
    /// the same of each open ring: a node that leaves votes until the new ring begins
    pub(crate) lease: Option<Lease>,
}

impl Voters {
    pub(crate) fn majority(&self) -> usize {
        self.nodes / 2 + 1
    }
}

/// what keeps a node from its birth
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NotBorn {
    Wait(Wait),
    /// it has no table yet
    Table(NoTable),
    /// and when it asked last, no member of its view offered a file that could bring it
    NoFile(NoTable),
    /// the list of a peer names another wal for the id of this node. nobody is born there, so nothing is lost
    Bound {
        node: NodeId,
        named: u64,
        uid: u64,
    },
}

impl std::fmt::Display for NotBorn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Wait(wait @ Wait::NotJoined(_)) => write!(f, "joined and not born: {wait}"),
            Self::Wait(wait) => write!(f, "not joined: {wait}"),
            Self::Table(why) => write!(f, "without a table of members: {why}"),
            Self::NoFile(why) => write!(
                f,
                "without a table of members: {why}, and no member has offered a suitable file yet"
            ),
            Self::Bound { node, named, uid } => write!(
                f,
                "node {node}: the first start is bound to uid {named:016x} for this id, and this directory has \
                 uid {uid:016x}. Put the latest directory of this node back, never a copy: a copy has the same uid. Do not \
                 start the cluster with empty directories, because the others can have answered writes without \
                 this node."
            ),
        }
    }
}

/// the detail of `backend_ahead`
fn backend_ahead(turn: &Turn) -> String {
    let shown = |slot: Option<Slot>| slot.map_or("none".into(), |slot| slot.to_string());
    format!(
        "the marker of the backend is slot {}, and the nodes that this one asked at its start had reported no write \
         there. it waits until all slots below {} are applied, and its log stands at slot {}. restart neither the \
         backend nor a node: the backend can hold the only copy of the latest writes",
        shown(turn.ahead),
        shown(turn.target),
        turn.cursor
    )
}

/// what the operator of a log that has ended reads, in the log and in /status
pub(crate) fn ended(node: NodeId, uid: u64, record: &PeerRecord) -> String {
    let way = format!("Replace the node: RING ADD of a new id, RING REMOVE {node}, RING PROMOTE.");
    match record {
        PeerRecord::Lost { peer, named } => {
            let by = if *peer == node {
                "The own table".into()
            } else {
                format!("Node {peer}")
            };
            format!(
                "node {node}: this id has lost its log. {by} names uid {named:016x} for it and this directory has \
                 uid {uid:016x}. This process serves nothing and stays stopped. {way} If the latest \
                 directory of this node still exists, stop this process and start with that one. A copy has the \
                 same uid, so do not guess which one is the latest."
            )
        }
        PeerRecord::RolledBack { peer, why } => format!(
            "node {node}: this directory is an older copy of its log. Node {peer}: {why}. This process serves \
             nothing and stays stopped. Stop it, move wal_dir aside, do not delete it, and never start this id \
             again. {way}"
        ),
        other => unreachable!("no end of a log: {other:?}"),
    }
}

/// what the removal of this node cost
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Removal {
    /// writes with a +OK that are in no log
    pub(crate) lost: u64,
    /// those that can be in one, when this node cannot learn it any more
    pub(crate) open: u64,
}

/// how a take ended that had begun
#[derive(Clone, Copy)]
pub(crate) enum TakeEnd {
    Kept,
    Failed,
    GivenUp,
}

/// the takes of base files by this process (decisions C8)
#[derive(Default)]
pub(crate) struct Takes {
    pub(crate) hold: Histogram,
    /// in the order of `TakeEnd`
    pub(crate) ended: [Counter; 3],
    /// those that ran longer than their size explains
    pub(crate) late: Counter,
    /// bytes that the newest take is expected to have
    pub(crate) size: AtomicU64,
    last: Mutex<Option<LastTake>>,
    backup: Mutex<Option<LastBackup>>,
}

/// the last backup that ended (C14): the slot and the bytes of its file, none for one that failed
#[derive(Clone, Copy)]
pub(crate) struct LastBackup {
    pub(crate) at: SystemTime,
    pub(crate) file: Option<(Slot, u64)>,
}

/// the last file that got its name
#[derive(Clone, Copy)]
pub(crate) struct LastTake {
    pub(crate) at: SystemTime,
    pub(crate) took: Duration,
    pub(crate) bytes: u64,
}

impl Takes {
    pub(crate) fn ends(&self, end: TakeEnd) {
        self.ended[end as usize].add(1);
    }

    pub(crate) fn kept(&self, took: Duration, bytes: u64) {
        let at = SystemTime::now();
        *self.last.lock().expect("no panic") = Some(LastTake { at, took, bytes });
        self.ends(TakeEnd::Kept);
    }

    pub(crate) fn last(&self) -> Option<LastTake> {
        *self.last.lock().expect("no panic")
    }

    pub(crate) fn backup_ends(&self, file: Option<(Slot, u64)>) {
        let at = SystemTime::now();
        *self.backup.lock().expect("no panic") = Some(LastBackup { at, file });
    }

    pub(crate) fn last_backup(&self) -> Option<LastBackup> {
        *self.backup.lock().expect("no panic")
    }
}

pub(crate) struct Status {
    start: Instant,
    pub(crate) started_at: SystemTime,
    node_id: NodeId,
    cluster_name: String,
    lease: Duration,
    pub(crate) debug_faults: bool,
    pub(crate) allow_insecure: std::collections::BTreeSet<String>,
    /// the actor alone adds to it
    peers: Peers,

    // the actor
    turns: Turns,
    /// the text of `NotBorn`
    join: Mutex<Option<String>>,
    pub(crate) first: OnceLock<First>,
    pub(crate) birth: OnceLock<Birth>,
    /// what the log said last, whoever wrote it
    told: AtomicU8,
    log_read: AtomicU64,
    log_len: AtomicU64,
    /// there on an arbiter only
    pub(crate) arbiter: Option<ArbiterLog>,
    pub(crate) brake: Brake,
    pub(crate) order: order::Order,
    pub(crate) view_changes: Counter,
    pub(crate) revocations: Counter,
    pub(crate) handshake_failures: Arc<crate::transport::HandshakeFailures>,
    pub(crate) tls: Mutex<crate::tls::reload::Report>,
    pub(crate) batch_fallback: AtomicBool,
    pub(crate) proposed: Counter,
    pub(crate) chosen: Counter,
    pub(crate) wal_syncs: Counter,
    pub(crate) wal_written: Counter,
    wal_space: Turns<2>,
    pub(crate) wal_bytes: AtomicU64,
    pub(crate) wal_sync: OnceLock<Arc<Histogram>>,
    /// `Lost` or `RolledBack`: this log serves nothing any more
    pub(crate) ended: OnceLock<PeerRecord>,
    /// this process saw its removal and the end of its last writes
    pub(crate) removal: OnceLock<Removal>,
    /// nothing in the cluster needs this removed node any more
    pub(crate) safe_to_stop: AtomicBool,
    naming: Mutex<()>,
    pub(crate) commit: Histogram,
    pub(crate) reaped: Counter,
    pub(crate) reap_failed_passes: AtomicU64,
    pub(crate) clock_behind: Counter,
    pub(crate) clock_ahead: Counter,
    pub(crate) wall: Arc<WallClock>,
    #[cfg(test)]
    pub(crate) wall_reads: Counter,
    /// written by the control socket
    pub(crate) access_recoveries: Counter,

    // the store
    /// a `Held`
    held: AtomicU64,
    /// the function libraries of a `Backend::Foreign`. held for a copy only
    foreign_libraries: Mutex<Vec<String>>,
    /// of the backend that the store runs (decisions A9b)
    pub(crate) needed_from: MaybeSlot,
    pub(crate) apply_reaps: ReapMode,
    pub(crate) reap_stats: Arc<ReapStats>,
    pub(crate) acl_log_entries: MaybeSlot,
    /// from the moment a backend is open until the store has replayed its own log into it
    rebuilding: AtomicBool,
    progress: Moment,
    /// the first slot that the store has not reported as applied
    unapplied: AtomicU64,
    pub(crate) recoveries: Counter,
    pub(crate) rebuilds: Counter,
    pub(crate) apply: Histogram,
    /// in the order of `EntryKind`
    pub(crate) entries: [Counter; 4],
    pub(crate) takes: Takes,
    pub(crate) bases: Bases,
    /// the actor takes the peers in, and the store asks before it cuts
    pub(crate) donor: Arc<Donor>,
    /// the log agrees with the marker of the backend that the store runs. until then nothing here is a proof for
    /// another node (decisions C9). the store writes it before it says `Online`
    pub(crate) backend_confirmed: AtomicBool,
    pub(crate) fetches: Fetches,
    /// own writes that an install passed: nobody here learns whether they were chosen
    pub(crate) writes_unknown: Counter,

    // the thread that also writes the log
    pub(crate) process: Process,
    pub(crate) max_clients: usize,
    pub(crate) client_limit: Counter,
    pub(crate) subscriber_count: Counter,
    pub(crate) subscriber_bytes: Counter,
    pub(crate) acl: OnceLock<Arc<crate::auth::Acl>>,
    pub(crate) writes: [Histogram; 3],

    pub(crate) drain: Drain,
}

impl Status {
    pub(crate) fn reap_totals(&self) -> [(&'static str, u64); 9] {
        let c = self.reap_stats.counts();
        [
            ("apply_reaps_run_total", c.run + c.audited),
            ("apply_reaps_left_out_total", c.left_out),
            ("apply_windows_left_out_total", c.windows_left_out),
            ("apply_windows_command_total", c.windows_command),
            ("apply_windows_not_asked_total", c.windows_not_asked),
            ("apply_windows_due_total", c.windows_due),
            ("apply_look_keys_total", c.look_keys),
            ("apply_look_errors_total", c.look_errors),
            ("apply_audit_findings_total", c.findings),
        ]
    }

    pub(crate) fn new(config: &Config) -> Self {
        let status = Self {
            start: Instant::now(),
            started_at: SystemTime::now(),
            node_id: config.node_id,
            cluster_name: config.cluster_name.clone(),
            lease: Duration::from_millis(config.lease_ms),
            debug_faults: config.debug_faults,
            allow_insecure: config.allow_insecure.clone(),
            peers: Peers::new(),
            turns: Turns::default(),
            join: Mutex::default(),
            first: OnceLock::new(),
            birth: OnceLock::new(),
            told: AtomicU8::new(0),
            log_read: AtomicU64::default(),
            log_len: AtomicU64::default(),
            arbiter: (config.arbiter).then(|| ArbiterLog::of(config.arbiter_backlog_max_mb)),
            brake: Brake::default(),
            order: Default::default(),
            view_changes: Counter::default(),
            revocations: Counter::default(),
            handshake_failures: Arc::new(crate::transport::HandshakeFailures::new(&config.peers)),
            tls: Mutex::default(),
            batch_fallback: AtomicBool::default(),
            proposed: Counter::default(),
            chosen: Counter::default(),
            wal_syncs: Counter::default(),
            wal_written: Counter::default(),
            wal_space: Turns::default(),
            wal_bytes: AtomicU64::default(),
            wal_sync: OnceLock::new(),
            ended: OnceLock::new(),
            removal: OnceLock::new(),
            safe_to_stop: AtomicBool::default(),
            naming: Mutex::default(),
            commit: Histogram::default(),
            reaped: Counter::default(),
            reap_failed_passes: AtomicU64::default(),
            clock_behind: Counter::default(),
            clock_ahead: Counter::default(),
            wall: Arc::default(),
            #[cfg(test)]
            wall_reads: Counter::default(),
            access_recoveries: Counter::default(),
            held: AtomicU64::new(Held::default().to_word()),
            foreign_libraries: Mutex::default(),
            needed_from: MaybeSlot::default(),
            apply_reaps: config.apply_reaps,
            reap_stats: Arc::default(),
            acl_log_entries: MaybeSlot::default(),
            rebuilding: AtomicBool::default(),
            progress: Moment::default(),
            unapplied: AtomicU64::default(),
            recoveries: Counter::default(),
            rebuilds: Counter::default(),
            apply: Histogram::default(),
            entries: Default::default(),
            takes: Takes::default(),
            bases: Bases::new(config),
            donor: Arc::new(Donor::new(&config.lifecycle)),
            backend_confirmed: AtomicBool::new(false),
            fetches: Fetches::default(),
            writes_unknown: Counter::default(),
            process: Process::default(),
            max_clients: config.max_clients,
            client_limit: Counter::default(),
            subscriber_count: Counter::default(),
            subscriber_bytes: Counter::default(),
            acl: OnceLock::new(),
            writes: Default::default(),
            drain: Drain::new(),
        };
        for peer in &config.peers {
            status.meets(peer.id);
        }
        status
    }

    pub(crate) fn role(&self) -> &'static str {
        match self.arbiter {
            Some(_) => "arbiter",
            None => "data",
        }
    }

    /// held by the decision that the log is given up, from its record to `ended`, by the one that a base file
    /// or a backup gets its name, up to the sync of the directory, and by the end of a take. so one of them comes
    /// first. the actor waits here: nothing longer than these may hold it, and no reader does
    pub(crate) fn naming(&self) -> MutexGuard<'_, ()> {
        self.naming.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// the ACL log has so many entries. nothing bounds it, so the node says once that it got long: true then
    pub(crate) fn acl_log_is(&self, entries: u64) -> bool {
        let before = self.acl_log_entries.get();
        self.acl_log_entries.set(Some(entries));
        let got_long = entries >= LONG_ACL_LOG && before.is_none_or(|n| n < LONG_ACL_LOG);
        if got_long {
            tracing::warn!(
                event = "acl_log_long",
                entries,
                "the ACL log is long, and each open of the backend reads all of it"
            );
        }
        got_long
    }

    pub(crate) fn joining(&self, why: Option<&NotBorn>) {
        *self.join.lock().expect("no panic") = why.map(ToString::to_string);
    }

    pub(crate) fn now(&self) -> u64 {
        self.at(Instant::now())
    }

    pub(crate) fn sample_wal_space(&self, at: u64, free: Option<u64>) {
        self.wal_space
            .write(free.map_or([0, 0], |bytes| [at, bytes]), || ());
    }

    pub(crate) fn wal_space(&self, now: u64) -> Option<u64> {
        let [at, bytes] = self.wal_space.read(|| ());
        (at != 0 && now.saturating_sub(at) <= 60_000_000).then_some(bytes)
    }

    /// that moment in the time of `now`
    pub(crate) fn at(&self, moment: Instant) -> u64 {
        moment.saturating_duration_since(self.start).as_micros() as u64 + 1
    }

    pub(crate) fn wall_ms(&self) -> u64 {
        #[cfg(test)]
        self.wall_reads.add(1);
        self.wall.read()
    }

    pub(crate) fn peers(&self) -> impl Iterator<Item = &Peer> {
        let mut next = &self.peers;
        std::iter::from_fn(move || {
            let peer = next.get()?;
            next = &peer.next;
            Some(&**peer)
        })
    }

    fn peer(&self, id: NodeId) -> Option<&Peer> {
        self.peers().find(|peer| peer.id == id)
    }

    pub(crate) fn peer_clock(&self, id: NodeId, sample: Sample) {
        if let Some(peer) = self.peer(id) {
            peer.clock
                .write([sample.wall_ms, sample.received_ms], || ());
        }
    }

    pub(crate) fn peer_inside_lease(&self, id: NodeId, now_us: u64) -> bool {
        self.peer(id).is_some_and(|peer| {
            let last = peer.heard.0.load(Relaxed);
            last != 0 && Duration::from_micros(now_us.saturating_sub(last)) <= self.lease
        })
    }

    fn mark(&self, moment: &Moment) {
        moment.0.store(self.now(), Relaxed);
    }

    // ---- the actor writes ----

    /// before the first turn that lists it
    pub(crate) fn meets(&self, id: NodeId) {
        let mut end = &self.peers;
        while let Some(peer) = end.get() {
            if peer.id == id {
                return;
            }
            end = &peer.next;
        }
        end.get_or_init(|| Box::new(Peer::new(id)));
    }

    pub(crate) fn log_opens(&self, len: u64) {
        self.log_len.store(len, Relaxed);
    }

    pub(crate) fn log_record(&self, len: u64) {
        // who sees a record sees the length that was written before it
        self.log_read.fetch_add(len, Release);
    }

    /// a frame of the peer came then, however long it waited for its turn
    pub(crate) fn heard(&self, peer: NodeId, came: Instant) {
        if let Some(peer) = self.peer(peer) {
            peer.heard.0.fetch_max(self.at(came), Relaxed);
        }
    }

    /// the peer said that it stops: it is silent, as before its first frame
    pub(crate) fn left(&self, peer: NodeId) {
        if let Some(peer) = self.peer(peer) {
            peer.heard.0.store(0, Relaxed);
        }
    }

    /// all that is shown of the peer was said by another wal than the one that the table names
    pub(crate) fn forget(&self, peer: NodeId) {
        self.left(peer);
        if let Some(peer) = self.peer(peer) {
            peer.beat.write([0; 3], || ());
            peer.clock.write([0; 2], || ());
        }
        self.peer_build(peer, "");
    }

    pub(crate) fn heartbeat(&self, peer: NodeId, cursor: Slot, witness: bool) {
        if let Some(peer) = self.peer(peer) {
            let [last, moved, _] = peer.beat.read(|| ());
            let cursor = slot_word(Some(cursor));
            let moved = if cursor == last { moved } else { self.now() };
            peer.beat.write([cursor, moved, witness.into()], || ());
        }
    }

    /// the build in the hello of a new link. the next turn shows it, and it stays when the link goes
    pub(crate) fn peer_build(&self, peer: NodeId, build: &str) {
        let Some(peer) = self.peer(peer) else {
            return;
        };
        let mut bytes = [0; BUILD_LIMIT];
        for (byte, shown) in bytes.iter_mut().zip(build.chars()) {
            *byte = match shown {
                ' '..='~' => shown as u8,
                _ => b'?',
            };
        }
        for (word, &eight) in peer.hello.iter().zip(bytes.as_chunks().0) {
            word.store(u64::from_le_bytes(eight), Relaxed);
        }
    }

    /// the next turn shows it
    pub(crate) fn said(&self, peer: &Peer, said: Said) {
        for (word, value) in peer.says.iter().zip(said.words()) {
            word.store(value, Relaxed);
        }
    }

    /// the end of a turn, and how it looks. only the actor calls it
    pub(crate) fn turn(&self, turn: Turn) -> Look {
        let look = self.look_at(turn);
        let slot = self.turns.next();
        for peer in self.peers() {
            let to = peer.builds[slot].iter().chain(&peer.said[slot]);
            for (to, from) in to.zip(peer.hello.iter().chain(&peer.says)) {
                // Release, as `Turns::read_beside` asks
                to.store(from.load(Relaxed), Release);
            }
        }
        self.turns.write(look.turn.words(), || ());
        look
    }

    // ---- the store writes ----

    /// before any step of a recovery: the backend it had is lost
    pub(crate) fn recovering(&self) {
        self.recoveries.add(1);
        self.set_backend(Backend::Opening);
    }

    /// what follows has no deadline: the ACL, a flush, the replay of the log that the store holds
    pub(crate) fn backend_open(&self) {
        self.progressed();
        self.rebuilding.store(true, Release);
        self.set_backend(Backend::Open);
    }

    pub(crate) fn backend_failed(&self, error: &BackendError) {
        self.set_backend(Backend::failed(error));
        self.rebuilding.store(false, Relaxed);
    }

    /// kept with this marker, for one of the reasons that `at_marker` names
    pub(crate) fn backend_kept(&self, marker: Slot, backend: Backend) {
        self.rebuilding.store(false, Relaxed);
        self.hold(Held { backend, marker });
    }

    pub(crate) fn no_base_file(&self) {
        self.rebuilding.store(false, Relaxed);
        self.set_backend(Backend::NoBaseFile);
    }

    /// kept with what somebody else has there: so many keys, and these function libraries. the names are
    /// text of somebody else
    pub(crate) fn backend_foreign(&self, keys: u64, libraries: Vec<String>) {
        self.rebuilding.store(false, Relaxed);
        let mut shown = self.libraries();
        *shown = libraries;
        drop(shown);
        self.hold(Held {
            backend: Backend::Foreign,
            marker: keys,
        });
    }

    fn libraries(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        let held = self.foreign_libraries.lock();
        held.unwrap_or_else(PoisonError::into_inner)
    }

    fn set_backend(&self, backend: Backend) {
        self.hold(Held { backend, marker: 0 });
    }

    /// who sees the state sees the progress that was marked before it
    fn hold(&self, held: Held) {
        self.held.store(held.to_word(), Release);
    }

    /// a flush or a replay began, a step of it ended, or a batch was verified
    pub(crate) fn progressed(&self) {
        self.mark(&self.progress);
    }

    /// its end counts too: the replay of what is delivered already begins here
    pub(crate) fn rebuild_ends(&self) {
        self.progressed();
        self.rebuilding.store(false, Release);
    }

    /// everything below this slot is applied. before the actor hears of it
    pub(crate) fn applied_below(&self, slot: Slot) {
        self.unapplied.store(slot, Release);
    }

    pub(crate) fn has_applied(&self, slot: Slot) -> bool {
        slot < self.unapplied.load(Acquire)
    }

    // ---- what the readers ask ----

    /// what the store said last
    pub(crate) fn held(&self) -> Held {
        Held::of(self.held.load(Acquire))
    }

    /// with how many keys, and which function libraries, the backend of somebody else is kept
    pub(crate) fn foreign(&self, held: Held) -> Option<(u64, Vec<String>)> {
        (held.backend == Backend::Foreign).then(|| (held.marker, self.libraries().clone()))
    }

    pub(crate) fn look(&self) -> Look {
        self.look_of(self.turns.read(|| ()))
    }

    fn look_of(&self, words: [u64; WORDS]) -> Look {
        let mut turn = Turn::of(words);
        if turn.at == 0 {
            // no reason depends on it yet, and a long start shows what the store found
            turn.held = self.held();
        }
        self.judge(turn, self.now())
    }

    /// a turn that is not published yet, for an answer of the actor
    pub(crate) fn look_at(&self, turn: Turn) -> Look {
        let now = self.now();
        self.judge(Turn { at: now, ..turn }, now)
    }

    /// the last turn, and the peers that it lists, by their ids. before the first one they are those of the file
    pub(crate) fn members(&self) -> (Look, Vec<Shown<'_>>) {
        let beside = |slot: usize| {
            let shown = self.peers().map(|peer| {
                let Peer { builds, said, .. } = peer;
                let words = builds[slot].iter().map(|word| word.load(Acquire));
                let bytes = words.flat_map(u64::to_le_bytes);
                let build: String = bytes.take_while(|&b| b != 0).map(char::from).collect();
                Shown {
                    peer,
                    said: Said::shown(&said[slot]),
                    build: (!build.is_empty()).then_some(build),
                    contact: None,
                }
            });
            shown.collect::<Vec<_>>()
        };
        let (words, mut peers) = self.turns.read_beside(|| (), beside);
        let look = self.look_of(words);
        peers.retain(|shown| look.starting() || shown.said.listed);
        peers.sort_unstable_by_key(|shown| shown.peer.id);
        for shown in &mut peers {
            shown.contact = look.since(shown.peer.heard.0.load(Relaxed));
        }
        (look, peers)
    }

    /// where the last turn puts this node and each peer
    fn places<'a>(
        &self,
        look: &Look,
        peers: &'a [Shown<'_>],
    ) -> impl Iterator<Item = (NodeId, Place)> + use<'a> {
        let place = |shown: &Shown<'_>| (shown.peer.id, shown.said.place);
        let own = (self.node_id, look.turn.place);
        peers.iter().map(place).chain([own])
    }

    /// `Facts::rings`
    pub(crate) fn rings(&self, look: &Look, peers: &[Shown<'_>]) -> [BTreeSet<NodeId>; 2] {
        [0, 1].map(|ring| {
            let voters = self.places(look, peers).filter(|(_, at)| at.votes[ring]);
            voters.map(|(id, _)| id).collect()
        })
    }

    pub(crate) fn view(&self, look: &Look, peers: &[Shown<'_>]) -> BTreeSet<NodeId> {
        let view = self.places(look, peers).filter(|(_, at)| at.in_view);
        view.map(|(id, _)| id).collect()
    }

    pub(crate) fn voters(&self, look: &Look, peers: &[Shown<'_>]) -> Voters {
        let [now, next] = self.rings(look, peers);
        let votes = now.contains(&self.node_id) || next.contains(&self.node_id);
        let newest = if next.is_empty() { now } else { next };
        let own = newest.contains(&self.node_id);
        let heard = |shown: &&Shown<'_>| {
            newest.contains(&shown.peer.id) && shown.contact.is_some_and(|age| age <= self.lease)
        };
        Voters {
            nodes: newest.len(),
            heard: usize::from(own) + peers.iter().filter(heard).count(),
            votes: own.then_some(look.turn.quorum_votes),
            lease: votes.then_some(look.turn.lease),
        }
    }

    /// the answer of /rollout, see `rollout::verdict`
    pub(crate) fn rollout(&self, without: Option<&BTreeSet<NodeId>>) -> Result<(), String> {
        let (look, peers) = self.members();
        let link = |shown: &Shown<'_>| {
            let said = shown.said;
            let link = match said.beat {
                _ if !said.link_up => Link::Down(said.refused),
                None => Link::Silent,
                Some(beat) => Link::Heard {
                    age: look.age(beat.at),
                    beat,
                },
            };
            (shown.peer.id, link)
        };
        let unproved = self.places(&look, &peers).filter(|(_, at)| at.unproved);
        let voters = peers
            .iter()
            .filter(|shown| shown.said.place.votes != [false; 2]);
        let words = voters.filter_map(|shown| slot_of(shown.peer.beat.read(|| ())[0]));
        let facts = Facts {
            me: self.node_id,
            not_ready: look.reason.map(Reason::word),
            lease: self.lease,
            lag: words.max().unwrap_or(0).saturating_sub(look.turn.cursor),
            rings: self.rings(&look, &peers),
            peers: peers.iter().map(link).collect(),
            arbiter: self
                .places(&look, &peers)
                .find_map(|(id, at)| at.arbiter.then_some(id)),
            unproved: unproved.map(|(id, _)| id).collect(),
            only_log: look.turn.only_log,
        };
        rollout::verdict(&facts, without)
    }

    /// whether /readyz would be 200 without a stop
    pub(crate) fn admits(&self) -> bool {
        let look = self.look();
        self.health(&look, false).not_ready().is_none()
    }

    fn health(&self, look: &Look, draining: bool) -> Health {
        Health {
            turn_age: look.turn_age(),
            draining,
            refused: look.turn.refused,
            oldest: look.apply_oldest(),
            lease: self.lease,
        }
    }

    fn judge(&self, turn: Turn, now: u64) -> Look {
        let mut look = Look {
            now,
            turn,
            reason: None,
            alive: true,
        };
        let health = self.health(&look, self.drain.begun());
        (look.reason, look.alive) = (health.not_ready(), health.alive());
        look
    }

    /// how long an arbiter has needed slots that the others have cut off. none: it does not
    pub(crate) fn behind_base(&self, look: &Look) -> Option<Duration> {
        look.since(self.arbiter.as_ref()?.behind.0.load(Relaxed))
    }

    /// none when no flush and no replay runs, whatever the reason is. the store knows of the flush and of its
    /// own log. the slots below `replay_end` that come after those are a replay too: it begins when the
    /// backend is open and a slot is delivered, whichever comes last. `unapplied` and `replay_end` only grow,
    /// so a replay that ended is over also for an actor that stands still
    pub(crate) fn rebuild_progress_age(&self, look: &Look) -> Option<Duration> {
        let turn = &look.turn;
        let rebuilds = self.rebuilding.load(Acquire);
        let replays = self.unapplied.load(Acquire) < turn.replay_end;
        let last = self.progress.0.load(Relaxed);
        let begun = if rebuilds { 0 } else { turn.oldest };
        (turn.held.backend == Backend::Open && (rebuilds || replays))
            .then(|| look.since(last.max(begun)))
            .flatten()
    }

    /// the numbers of the base files and of the log above them, beside this cursor
    pub(crate) fn base_files(&self, cursor: Slot) -> Vec<(&'static str, serde_json::Value)> {
        let bases = self.bases.shown(cursor, self.wal_written.get(), self.now());
        let unknown = ("writes_unknown_total", json!(self.writes_unknown.get()));
        let fetches = self.fetches.shown().into_iter().chain([unknown]);
        bases.into_iter().chain(fetches).collect()
    }

    /// the body of /status: numbers, words that stand in this build, and the name of the cluster from the
    /// configuration. the one text of a peer is its build, as `peer_build` kept it
    pub(crate) fn json(&self) -> String {
        let (look, members) = self.members();
        let voters = (!look.starting()).then(|| self.voters(&look, &members));
        let lease = voters.as_ref().and_then(|voters| voters.lease);
        let turn = &look.turn;
        let backend = turn.held.backend;
        // the log says it, and the first turn comes after the log is read
        let id = (!look.starting()).then_some(turn.identity);
        let lineage = id.and_then(|id| id.lineage);
        let log_read = self.log_read.load(Acquire);
        let seconds = |age: Option<Duration>| age.map(|age| age.as_secs_f64());
        // random, so most are too large for the numbers of a JSON reader
        let hex = |uid: u64| format!("{uid:016x}");
        let lineage_hex = |lineage: Lineage| format!("{:032x}", u128::from_be_bytes(lineage));
        let peers: Vec<_> = members
            .iter()
            .map(|shown| {
                let Shown { peer, said, .. } = shown;
                let [cursor, moved, witness] = peer.beat.read(|| ());
                let beat = said.beat;
                json!({
                    "id": peer.id,
                    "link_up": said.link_up,
                    "refused": said.refused,
                    "build": shown.build,
                    "last_contact_s": seconds(shown.contact),
                    "witness": witness != 0,
                    "applied": peer.applied.get(),
                    "first_open_slot": slot_of(cursor),
                    "first_open_slot_moved_s": seconds(look.since(moved)),
                    "ready": beat.map(|beat| beat.ready),
                    "hears_all": beat.map(|beat| beat.hears_all),
                    "named_uid": said.named.map(hex),
                    "said": said.said.map(|born| json!({ "joined": true, "born": born })),
                    "uid": said.wal.map(|(uid, ..)| hex(uid)),
                    "joined": said.wal.map(|(_, joined, _)| joined),
                    "born": said.wal.map(|(.., born)| born),
                })
            })
            .collect();
        let foreign = self.foreign(turn.held);
        let marker = backend.at_marker().then(|| match turn.held.marker {
            MARKER_LIMIT => json!(format!("{MARKER_LIMIT} or higher")),
            marker => json!(marker),
        });
        let marker = marker.or_else(|| turn.ahead.map(|marker| json!(marker)));
        let log_at_marker = match backend {
            Backend::KeptAhead => Some("missing"),
            Backend::KeptOther => Some("other"),
            Backend::KeptUnproved => Some("unproved"),
            Backend::NoBaseTEff => Some("no_base_t_eff"),
            _ => turn.ahead.map(|_| "missing"),
        };
        let record = self.ended.get();
        let detail = match record {
            Some(record) => Some(ended(self.node_id, turn.identity.uid, record)),
            None if look.reason == Some(Reason::BackendAhead) => Some(backend_ahead(turn)),
            None => self.join.lock().expect("no panic").clone(),
        };
        let (mut lost, mut rolled_back) = (None, None);
        match record {
            Some(PeerRecord::Lost { peer, named }) => {
                lost = Some(json!({ "peer": peer, "named_uid": hex(*named) }));
            }
            Some(PeerRecord::RolledBack { peer, why }) => {
                let votes = match *why {
                    Why::Votes { had, seen } => Some((had, seen)),
                    _ => None,
                };
                rolled_back = Some(json!({
                    "peer": peer,
                    "why": why.to_string(),
                    "had": votes.map(|(had, _)| had),
                    "seen": votes.map(|(_, seen)| seen),
                }));
            }
            _ => {}
        }
        let first = self.first.get().map(|first| {
            json!({
                "epoch": first.epoch,
                "start": first.start,
                "digest": hex(first.digest),
                "origin": first.origin.map(lineage_hex),
            })
        });
        let birth = self.birth.get().map(|birth| {
            let uids = birth.uids.iter();
            let uids = uids.map(|(id, uid)| (id.to_string(), hex(*uid).into()));
            uids.collect::<serde_json::Map<_, _>>()
        });
        let removed = (turn.refused == Some(Reason::Removed)).then(|| {
            let removal = self.removal.get();
            json!({
                "lost_writes": removal.map(|removal| removal.lost),
                "open_writes": removal.map(|removal| removal.open),
                "safe_to_stop": self.safe_to_stop.load(Acquire),
            })
        });
        let mut status = json!({
            "state": if look.starting() { "starting" } else { "running" },
            "ready": look.reason.is_none(),
            "reason": look.reason.map(Reason::word),
            "detail": detail,
            "lost": lost,
            "rolled_back": rolled_back,
            "first": first,
            "birth": birth,
            "role": self.role(),
            "node_id": self.node_id,
            "cluster_name": self.cluster_name,
            "profile": valkeyraft_backend::PROFILE,
            "lineage": lineage.map(lineage_hex),
            "uid": id.map(|id| hex(id.uid)),
            "born": id.map(|id| id.born),
            "votes": id.map(|id| id.votes),
            "version": env!("CARGO_PKG_VERSION"),
            "commit": crate::COMMIT,
            "level": crate::LEVELS.start(),
            "uptime_s": look.uptime().as_secs(),
            "turn_age_s": seconds(look.turn_age()),
            "log": {
                "read_bytes": log_read,
                "start_bytes": self.log_len.load(Relaxed),
            },
            "nodes": voters.as_ref().map(|voters| voters.nodes),
            "quorum": {
                "held": lease.map(|lease| lease.held),
                "margin": lease.map(|lease| lease.margin),
                "missing": lease.map(|lease| lease.missing),
                "heard": voters.as_ref().map(|voters| voters.heard),
                "votes": voters.as_ref().and_then(|voters| voters.votes),
                "size": voters.as_ref().map(Voters::majority),
            },
            "view": self.view(&look, &members),
            "fence": turn.fence,
            "witness": turn.witness,
            "first_open_slot": turn.cursor,
            "first_open_slot_moved_s": seconds(look.since(turn.cursor_moved)),
            "applied": turn.applied,
            "target": turn.target,
            "apply": { "queue": turn.queue(), "oldest_s": seconds(look.apply_oldest()) },
            "backend": {
                "state": backend.word(),
                "error_class": backend.error_class(),
                "marker": marker,
                "log_at_marker": log_at_marker,
                "foreign": foreign.map(|(keys, libraries)| json!({ "keys": keys, "libraries": libraries })),
                "rebuild_progress_age_s": seconds(self.rebuild_progress_age(&look)),
            },
            "peers": peers,
            "base_files": serde_json::Map::from_iter(
                (self.base_files(turn.cursor).into_iter())
                    .map(|(name, value)| (name.to_owned(), value)),
            ),
            "drain": self.drain.json(),
        });
        let tls = self.tls.lock().unwrap().clone();
        status["client_ca_sha256"] = tls.client_ca_sha256.into();
        status["ca_sha256"] = tls.ca_sha256.into();
        status["cert_sha256"] = tls.cert_sha256.into();
        status["ca_since_start"] = tls.ca_since_start.into();
        status["last_backup"] = self.takes.last_backup().map(|last| json!({
            "time": last.at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs_f64(),
            "result": if last.file.is_some() { "ok" } else { "failed" },
            "slot": last.file.map(|file| file.0),
            "bytes": last.file.map(|file| file.1),
        })).into();
        for (name, value) in self.brake.shown(&look) {
            status[name] = value;
        }
        if let Some(log) = &self.arbiter {
            for nothing in ["apply", "backend", "base_files", "last_backup"] {
                status[nothing] = serde_json::Value::Null;
            }
            status["arbiter"] = json!({
                "retained_bytes": log.retained.get(),
                "limit_bytes": log.limit,
                "hold": log.hold.load(Relaxed),
                "first_slot": log.first_slot.load(Relaxed),
                "behind_base_s": seconds(self.behind_base(&look)),
            });
        }
        status["apply_reaps"] = self.apply_reaps.as_str().into();
        status["removed"] = removed.into();
        for (name, count) in self.reap_totals() {
            status[name] = count.into();
        }
        status.to_string()
    }
}

/// when the actor delivered the slots that are not applied yet
#[derive(Default)]
pub(crate) struct Queue {
    /// the first slot above some that were delivered together, and when the first of them was
    delivered: std::collections::VecDeque<(Slot, u64)>,
    cursor: Slot,
    /// when it moved last
    pub(crate) moved: u64,
    /// the first slot above all that were delivered before the node was ready, or before its backend came
    /// back last. what the store applies below it is a replay, and no live write
    pub(crate) replay_end: Slot,
}

impl Queue {
    /// at `now` everything below `cursor` is delivered, and `applied` is applied
    pub(crate) fn update(&mut self, now: u64, cursor: Slot, applied: Option<Slot>) {
        if cursor != self.cursor {
            (self.cursor, self.moved) = (cursor, now);
            match self.delivered.back_mut() {
                Some((end, at)) if now - *at < SAME_TIME.as_micros() as u64 => *end = cursor,
                _ => self.delivered.push_back((cursor, now)),
            }
        }
        let next = applied.map_or(0, |slot| slot + 1);
        while self.delivered.front().is_some_and(|&(end, _)| end <= next) {
            self.delivered.pop_front();
        }
    }

    /// when the oldest slot that waits for its apply was delivered, 0 for none
    pub(crate) fn oldest(&self) -> u64 {
        self.delivered.front().map_or(0, |&(_, at)| at)
    }
}

/// the log line at each change of the reason, and again while one lasts. the actor tells what it knows. a
/// thread beside it tells the two reasons of an actor that ends no turn
#[derive(Default)]
pub(crate) struct Teller {
    was_ready: bool,
    at: Option<Instant>,
}

impl Teller {
    /// by the actor, at the end of a turn. the first time a node is ready has a line of its own
    pub(crate) fn turn(&mut self, status: &Status, look: &Look) {
        let first_ready = look.reason.is_none() && !self.was_ready;
        self.was_ready |= first_ready;
        // before the line, and `watch` after its own: when both write at once, and the line of the other
        // thread is the last one, `told` is its reason and the next turn corrects it
        let told = Reason::of(status.told.swap(Reason::code(look.reason), Acquire));
        if !first_ready && (look.reason != told || self.due(look.reason)) {
            self.tell(look);
        }
    }

    pub(crate) fn watch(&mut self, status: &Status) {
        let look = status.look();
        let told = Reason::of(status.told.load(Relaxed));
        let mine = matches!(look.reason, Some(Reason::Starting | Reason::Stalled));
        if mine && (look.reason != told || self.due(look.reason)) {
            self.tell(&look);
            status.told.store(Reason::code(look.reason), Release);
        }
    }

    fn due(&self, reason: Option<Reason>) -> bool {
        reason.is_some() && self.at.is_none_or(|at| at.elapsed() >= REPEAT)
    }

    fn tell(&mut self, look: &Look) {
        self.at = Some(Instant::now());
        let Turn {
            applied,
            target,
            ahead,
            ..
        } = look.turn;
        let Some(reason) = look.reason else {
            tracing::info!(event = "ready", ?applied, "the node is ready again");
            return;
        };
        let reason = reason.word();
        tracing::info!(
            event = "not_ready",
            reason,
            ?applied,
            ?target,
            marker = ahead,
            "the node is not ready"
        );
    }
}

#[cfg(test)]
pub(crate) mod tests;
