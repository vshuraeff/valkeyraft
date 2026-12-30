use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use tokio::sync::mpsc::error::{SendError, TryRecvError, TrySendError};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use valkeyraft_backend::FlaggedReader;
use valkeyraft_cmd::spop::Candidates;
use valkeyraft_cmd::{Command, KeyType};
use valkeyraft_core::arbiter::Uncovered;
use valkeyraft_core::config::{ConfigBase, NoMajority, Void};
use valkeyraft_core::{ConfigRefusal, LeaveRefusal};
use valkeyraft_proto::{EntryId, EntryKind, Lineage, Mode, NodeId, Op, Slot, Value, Watch};

use crate::basefile::{BaseDir, BaseFile};
use crate::node::error_reply;
use crate::pinned::{
    BlockingRead, Boundary, Fence, OpenPin, RedirectSink, Registration, Subscription,
};
use crate::reap::Lease;
use crate::status::NoCut;

pub(crate) const LOADING: &[u8] = b"-LOADING ValkeyRaft is catching up\r\n";
pub(crate) const FENCED: &[u8] = b"-CLUSTERDOWN ValkeyRaft has no quorum\r\n";
/// only for an attempt that was never proposed
pub(crate) const LOG_FULL: &[u8] =
    b"-CLUSTERDOWN the arbiter log is full: no new write is taken\r\n";
const BEHIND: &str = "-CLUSTERDOWN this node is ";
/// with the lease, and too far behind to serve
pub(crate) fn behind(slots: Slot) -> Bytes {
    format!("{BEHIND}{slots} slots behind the cluster\r\n").into()
}
/// whether the node has no quorum or is far behind. it can still answer for itself then
pub(crate) fn is_fence(refusal: &[u8]) -> bool {
    refusal == FENCED || refusal.starts_with(BEHIND.as_bytes())
}
/// whether the node answers so only to a write that it never proposed. FENCED also ends one that has a slot and
/// can still come
pub(crate) fn never_proposed(answer: &[u8]) -> bool {
    [LOG_FULL, LEAVING, REMOVED].contains(&answer) || answer.starts_with(BEHIND.as_bytes())
}
// as each CLUSTERDOWN they leave the end of a write open to a client
pub(crate) const LEAVING: &[u8] = b"-CLUSTERDOWN this node is leaving the cluster\r\n";
pub(crate) const REMOVED: &[u8] = b"-CLUSTERDOWN this node was removed from the cluster\r\n";
/// A12: the end of a wait that is open when the log ends. nothing more comes on such a node
pub(crate) const ENDED: &[u8] = b"-CLUSTERDOWN the log of this node has ended\r\n";
/// how a take of a base file or a backup ends that did not get so far
pub(crate) const GIVEN_UP: &str =
    "the take was given up: the node stops, or it opens its backend again";
pub(crate) const REDIRECT_MISSING: &[u8] =
    b"-ERR The client ID you want redirect to does not exist\r\n";
/// internal answer to an ordered pop that was not proposed (admission or core refusal): the
/// waiter keeps waiting; never sent to a client
pub(crate) const NOT_PROPOSED: &[u8] = b"-VRNOTPROPOSED\r\n";
/// internal answer to an ordered pop not proposed because what its turn found is out of date: the
/// turn begins anew with another grant; never sent to a client
pub(crate) const AGAIN: &[u8] = b"-VRAGAIN\r\n";
/// an empty reply of a blocking command: nothing popped, no stream entry
pub(crate) fn is_null(reply: &[u8]) -> bool {
    matches!(reply, b"*-1\r\n" | b"$-1\r\n" | b"_\r\n")
}

/// how a worker of the node ends when it has no error of its own. an error is always its own: that the
/// actor has left never becomes one
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// its part of a stop is over
    Done,
    /// the node actor has left. how the actor itself ended says why
    NodeGone,
}

pub(crate) type Reply = oneshot::Sender<Bytes>;
/// the slot of a write once it is applied locally; None when it was not
pub(crate) type Applied = oneshot::Sender<Option<Slot>>;
pub(crate) type ReadsReply = oneshot::Sender<Result<Vec<Bytes>, Bytes>>;
pub(crate) type WatchReply = oneshot::Sender<Result<Vec<Watch>, Bytes>>;
pub(crate) type FenceReply = oneshot::Sender<Result<Fence, Bytes>>;
pub(crate) type RedirectReply = oneshot::Sender<Result<Arc<RedirectSink>, Bytes>>;

pub(crate) struct ReadBatch {
    pub reads: Vec<(bool, Vec<Bytes>)>,
    /// an initial read of an oversized stream name occupies one portion through store completion
    pub first_room: Option<tokio::sync::OwnedSemaphorePermit>,
    /// when present, the final read is the client XREAD; the preceding probes use the pool
    pub pin: Option<BlockingRead>,
    pub reply: ReadsReply,
}

pub(crate) struct FirstRead {
    pub admission: Reply,
    pub batch: ReadBatch,
}

pub(crate) enum Request {
    Prepared {
        generation: u64,
        retry: Arc<AtomicBool>,
        request: Box<Request>,
    },
    Check(Reply),             // +OK if a regular client command is currently admissible
    CheckWrite(Reply),        // the same for one that ends in an entry
    Info(Reply),              // encoded RESP bulk
    Members(Reply),           // RING MEMBERS, an encoded RESP array
    Debug(Vec<Bytes>, Reply), // args after RING DEBUG
    /// RING BACKUP with its label (C14)
    Backup(String, Asker, Reply),
    // whether this node runs the background reap now (B8), asked with the reaper's state
    ReapTurn {
        failed_passes: u32,
        reply: oneshot::Sender<bool>,
    },
    Read {
        db: u8,
        resp3: bool,
        argv: Vec<Bytes>,
        reply: Reply,
    },
    // a RESP2 read of the local backend's ACL for the auth gate (B6): served whenever the backend
    // is online, without quorum, for the permission checks of a signed-in connection. a read that
    // establishes a sign-in (sign_in) has the admission of data commands: the local ACL is behind
    // the decided log until the node is ready
    AclRead {
        db: u8,
        argv: Vec<Bytes>,
        reply: Reply,
        sign_in: bool,
    },
    Watch {
        db: u8,
        keys: Vec<Bytes>,
        reply: WatchReply,
    },
    /// whether a transaction with these watches is sure to abort, by what this node has applied
    Broken {
        watch: Vec<Watch>,
        reply: oneshot::Sender<bool>,
    },
    /// the fence can also open a pinned connection
    Fence {
        open: Option<OpenPin>,
        script: Option<(Bytes, Bytes)>,
        reply: FenceReply,
    },
    Redirect {
        target: Arc<Subscription>,
        reply: RedirectReply,
    },
    Submit {
        db: u8,
        resp3: bool,
        mode: Mode,
        kind: EntryKind,
        commands: Vec<Command>,
        watch: Vec<Watch>,
        reply: Reply,
        applied: Applied,
        /// set before the reply when that is the early +OK of a blind async write (A1), sent ahead
        /// of the apply. the mode does not tell: other async commands are answered as in quorum mode
        early: Arc<AtomicBool>,
        /// set only for a verified script preflight result that ran no client effects
        retry_eval: Option<Arc<AtomicBool>>,
        /// where a subscribed client's own pushes begin, for an entry that can publish (B4)
        boundary: Option<Boundary>,
        /// members that this node's backend offers to the SPOPs among `commands`
        candidates: Candidates,
        registration: Option<Arc<Registration>>,
        read_admission: Option<Arc<OnceLock<u64>>>,
    },
    Blocking(BlockRequest),
    /// before the `Op::Add` of an operator: what asks its address who is there, or why this node orders no such change
    Probe {
        op: Op,
        reply: oneshot::Sender<Result<Probe, ChangeEnd>>,
    },
    /// a change of the table of members, once and not again. the uid of a learner is the one that this node hears
    Change {
        op: Op,
        reply: oneshot::Sender<ChangeEnd>,
    },
}

/// none: a new node with that id is there, and it fits
pub(crate) type Probe = Pin<Box<dyn Future<Output = Option<ChangeEnd>> + Send>>;

/// how the order of a change ended for the one who gave it
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChangeEnd {
    /// the state is in effect here
    Done {
        epoch: u32,
        start: Slot,
        /// the voters that this node did not hear when it ordered the vote of a learner
        unheard: Vec<NodeId>,
        /// the voting arbiter, when its last word is older than this state, and whether it is heard
        arbiter: Option<(NodeId, bool)>,
        /// beside an arbiter: a voter of the ring, and what the ring lacks there to bear the loss of any log
        uncovered: Option<(NodeId, Uncovered)>,
    },
    /// a promotion is in effect here from this slot on, and the ring does not bear the loss of any log yet
    NotCovered(Slot, Uncovered),
    /// this node takes no order now, and this is its answer to every client
    Closed(Bytes),
    /// this node orders no such change: the word of `metrics::CHANGE_REFUSED`, and why
    Wrong(&'static str, String),
    Refused(ConfigRefusal),
    /// no majority, as in `Refused`, and this arbiter does not know the present ring
    Unaware(NoMajority, NodeId),
    /// no majority after this removal, as in `Refused`, and that of this dead voter would pass
    OtherFirst(NoMajority, NodeId),
    /// the node that is to be removed, asked to leave, does not leave now
    CannotLeave(LeaveRefusal),
    Void(Void),
    /// the node that was asked to leave says nothing. it can still leave
    NoAnswer,
    /// this node lost its quorum, its place or its log while the change was open. the change can still come
    Unknown,
}

/// some of the keys a waiter waits on, in no order
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Keys {
    /// every one of them: told without a walk over them
    All,
    Of(BTreeSet<Bytes>),
}
/// a turn of a waiter: what changed since its last one
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Grant {
    /// keys no earlier waiter waits on any more: from now on this one may pop them
    pub freed: Keys,
    /// the keys to check: all of them in the first turn
    pub written: Keys,
}

/// requests of a client in a blocking command (docs/decisions.md B2). a wait is named by an id no
/// other wait has, so a late Remove never ends the next wait of its connection
pub(crate) enum BlockRequest {
    /// waits on keys of db that have, or get, key_type; the node grants turns through grant
    Register {
        id: u64,
        db: u8,
        keys: Vec<Bytes>,
        key_type: KeyType,
        grant: mpsc::UnboundedSender<Grant>,
        first_read: Option<FirstRead>,
    },
    /// the waiter's turn ended and it waits again
    EndTurn(u64),
    /// the waiter is gone: answered, timed out or disconnected
    Remove(u64),
    /// local reads of a turn, in one store request; Err with the refusal of a fenced or loading node
    Reads { db: u8, batch: ReadBatch },
    /// an ordered pop in waiter id's turn; answered NOT_PROPOSED when it was not proposed
    /// (refused admission, or the deadline passed), AGAIN when the ACL is no longer the generation
    /// its permissions were judged in or an earlier waiter goes first
    Pop {
        id: u64,
        judged: u64,
        /// the keys an earlier waiter waits on that come before the first key to pop
        ahead: Vec<Bytes>,
        deadline: Option<Instant>,
        db: u8,
        resp3: bool,
        mode: Mode,
        command: Command,
        boundary: Option<Boundary>,
        /// the actor must claim this before invoking the core
        start: oneshot::Sender<()>,
        reply: Reply,
        applied: Applied,
    },
    /// how many other nodes of the view applied slot since (every one for None); Err with the refusal of
    /// a node that serves no more
    Replicas {
        since: Option<Slot>,
        reply: oneshot::Sender<Result<usize, Bytes>>,
    },
}
// actor sends verified local origin results to waiting clients; wire reply construction belongs to the proposal plan
pub(crate) struct Delivery {
    pub slot: Slot,
    pub value: Value,
    /// protocol of a waiting client, or RESP2 for an outstanding reap report
    pub reply_resp3: Option<bool>,
    /// its mark goes in front of the entry, on its origin node only
    pub boundary: Option<Boundary>,
    pub registration: Option<Arc<Registration>>,
}
pub(crate) enum StoreRequest {
    Apply(Vec<Delivery>),
    Read {
        db: u8,
        resp3: bool,
        argv: Vec<Bytes>,
        reply: Reply,
    },
    Reads {
        db: u8,
        batch: ReadBatch,
    },
    Watch {
        db: u8,
        keys: Vec<Bytes>,
        reply: WatchReply,
    },
    Broken {
        watch: Vec<Watch>,
        reply: oneshot::Sender<bool>,
    },
    /// the fence can also open a pinned connection
    Fence {
        open: Option<OpenPin>,
        script: Option<(Bytes, Bytes)>,
        read_generation: u64,
        reply: FenceReply,
    },
    Redirect {
        target: Arc<Subscription>,
        reply: RedirectReply,
    },
    // a new scan connection of the background reap: leased back once the backend is verified (B8)
    Scanner {
        reader: FlaggedReader,
        reply: oneshot::Sender<Arc<Lease>>,
    },
    // take a base file now: its `next`, or the reason why there is none (C8)
    Take(TakeTo, Reply),
    // whether a take begins now, or runs, for a peer that needs a file from this slot on (C8, C11)
    TakeForPeer {
        lowest: Slot,
        reply: oneshot::Sender<bool>,
    },
    // a base file can be another one than the store knows
    LookAtFiles,
    // what a base file of a peer would do here. the answer comes when no open, replay or load runs (C12)
    Stands(oneshot::Sender<Stand>),
    // a base file of a peer that has its name
    Install {
        file: Box<BaseFile>,
        fit: Fit,
        reply: oneshot::Sender<Used>,
    },
    // with an install all sessions have ended: what a session asked for in front of this is dropped
    SessionsEnded,
}

impl StoreRequest {
    /// whether a client session waits for the answer
    pub(crate) fn is_of_a_session(&self) -> bool {
        matches!(
            self,
            Self::Read { .. }
                | Self::Reads { .. }
                | Self::Watch { .. }
                | Self::Broken { .. }
                | Self::Fence { .. }
                | Self::Redirect { .. }
                | Self::Take(..)
        )
    }
}

/// how a store stands to its backend
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stand {
    /// it runs one that the log confirms
    Runs,
    /// so it does, and a take is under way
    Takes,
    /// it keeps one as it is, or goes on in one whose marker the log has not reached
    Waits,
    /// the backend loads
    Opens,
}

/// what a store makes of a file of a peer (C12), by what it is when its turn comes
pub(crate) enum Used {
    /// the log begins at it, or it is a kept file
    Yes,
    /// the log or a file of its own has come past it, so nothing goes back to it
    Passed,
    /// a take is under way, or the backend has not applied every slot below it
    Later(Box<BaseFile>),
    No,
}

/// where a base file of a peer lies beside the log of this node (C12)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fit {
    /// above the cursor: the log is to begin there
    Above,
    /// the log holds the slots below it
    Within,
}

/// where the file of a take goes
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TakeTo {
    /// among the kept files
    Keep,
    /// to an operator, who gave it this label. it is a kept file too only when a take of the schedule was due, so
    /// that a backup does not move the cut (C14)
    Backup {
        dir: PathBuf,
        label: String,
        by: Asker,
    },
}
/// the client behind a request, for the log
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Asker {
    /// as the client gave it
    pub(crate) user: String,
    pub(crate) addr: SocketAddr,
}
pub(crate) enum StoreEvent {
    // the backend is open: at startup, or once the log reached the marker it waited for. the marker's
    // t_eff is no time of the log until Applied reports that slot (A9)
    Online {
        marker: Option<Slot>,
    },
    Applied {
        slot: Slot,
        id: Option<EntryId>,
        replies: Option<AppliedReplies>,
        t_eff: u64,
    },
    Recovering,
    Recovered,
    BatchFallback(bool),
    // whether the backend loads its dataset, as last heard by a store that is not online
    Loading(bool),
    // the store runs no backend: it kept the one that it found, or lost its own. it has no log, and takes no
    // slot before the next Started
    Waiting,
    // the backend holds every slot below `next`: at the first open, and after a load that began elsewhere.
    // the answer is the log from there to the cursor, and Apply goes on behind it (C9)
    Started {
        next: Slot,
        // of the slot below `next`
        t_eff: u64,
        log: oneshot::Sender<Vec<Delivery>>,
    },
    // what an open is judged by. every record that the answer rests on is written (C9)
    Look {
        slots: Vec<Slot>,
        reply: oneshot::Sender<CoreLog>,
    },
    // the configuration of a slot up to the cursor, for the file of a take (C8)
    ConfigAt {
        slot: Slot,
        reply: oneshot::Sender<ConfigBase>,
    },
    // drop the log below `config.at`, after a Base record with the t_eff of the file at that slot, which the store
    // has read in full. asked by a store that runs a confirmed backend. the answer comes when the segments are
    // gone (C8)
    Cut {
        config: Box<ConfigBase>,
        t_eff: u64,
        reply: oneshot::Sender<Result<(), NoCut>>,
    },
    // begin the log at this base file, which the store has read in full. its backend is recorded as one to build
    // and is empty. false: the core does not take it any more, and nothing has changed. true: the record is
    // synced, and nobody waits for a slot below (C12)
    Install {
        config: Box<ConfigBase>,
        t_eff: u64,
        reply: oneshot::Sender<bool>,
    },
    // make every record written so far durable, whatever the fsync policy is, then answer (A9)
    SyncLog(oneshot::Sender<()>),
}
/// the decided log of the core, for an open of the backend
#[derive(Default)]
pub(crate) struct CoreLog {
    pub base: Slot,
    /// of the slot below the base. none: the WAL does not have it
    pub base_t_eff: Option<u64>,
    pub cursor: Slot,
    /// of the slots that were asked for and lie from the base to below the cursor: whether it is an entry, and
    /// the highest ts_ms of the entries from the base through it, 0 without one
    pub at: BTreeMap<Slot, (bool, u64)>,
    /// with the lineage of the WAL. a node without one uses no base file
    pub bases: Option<(Arc<BaseDir>, Lineage)>,
}
#[derive(Clone)]
pub(crate) enum AppliedReplies {
    Backend(Vec<Bytes>),
    WatchAborted,
    ScriptRejected(valkeyraft_backend::ScriptRejection),
}
/// one life of the client sessions of this node. it is over when the node goes on from a base file of a peer (decisions
/// C12): a session of before was judged by users that the slots of the file can have deleted or made again
#[derive(Clone)]
pub(crate) struct Life {
    now: Arc<AtomicU64>,
    mine: u64,
}

impl Life {
    pub(crate) fn new(now: &Arc<AtomicU64>) -> Self {
        Self {
            now: now.clone(),
            mine: now.load(Ordering::SeqCst),
        }
    }

    pub(crate) fn is_over(&self) -> bool {
        self.now.load(Ordering::SeqCst) != self.mine
    }
}

/// the mailbox of the node. what a client connection sends has the life of that connection, and the work of the node
/// itself has none
#[derive(Clone)]
pub(crate) struct Clients {
    node: mpsc::Sender<Sent>,
    life: Option<Life>,
}

/// a request as the node takes it out of its mailbox
pub(crate) struct Sent {
    pub life: Option<Life>,
    pub request: Request,
}

#[cfg(test)]
impl From<Request> for Sent {
    fn from(request: Request) -> Self {
        Self {
            life: None,
            request,
        }
    }
}

impl Sent {
    /// none: its session has ended, whenever it was sent. it is dropped unread, and its connection ends by that. only
    /// the end of a wait counts from every session
    pub(crate) fn counts(self) -> Option<Request> {
        let over = self.life.is_some_and(|life| life.is_over());
        match self.request {
            request @ Request::Blocking(BlockRequest::Remove(_)) => Some(request),
            Request::Backup(_, _, reply) if over => {
                drop(reply.send(error_reply(GIVEN_UP)));
                None
            }
            request => (!over).then_some(request),
        }
    }
}

/// the end of the mailbox that the node reads
pub(crate) struct Requests(mpsc::Receiver<Sent>);

pub(crate) fn clients(room: usize) -> (Clients, Requests) {
    let (node, requests) = mpsc::channel(room);
    (Clients { node, life: None }, Requests(requests))
}

impl Clients {
    /// for a connection that begins now
    pub(crate) fn of(self, life: Life) -> Self {
        Self {
            life: Some(life),
            ..self
        }
    }

    pub(crate) fn is_over(&self) -> bool {
        self.life.as_ref().is_some_and(Life::is_over)
    }

    fn sent(&self, request: Request) -> Sent {
        let life = self.life.clone();
        Sent { life, request }
    }

    /// an error: the node has left
    pub(crate) async fn send(&self, request: Request) -> Result<(), SendError<()>> {
        let sent = self.node.send(self.sent(request)).await;
        sent.map_err(|_| SendError(()))
    }

    pub(crate) fn try_send(&self, request: Request) -> Result<(), TrySendError<()>> {
        let sent = self.node.try_send(self.sent(request));
        sent.map_err(|error| match error {
            TrySendError::Full(_) => TrySendError::Full(()),
            TrySendError::Closed(_) => TrySendError::Closed(()),
        })
    }

    pub(crate) async fn closed(&self) {
        self.node.closed().await;
    }
}

impl Requests {
    pub(crate) async fn take(&mut self) -> Option<Sent> {
        self.0.recv().await
    }

    pub(crate) fn try_take(&mut self) -> Result<Sent, TryRecvError> {
        self.0.try_recv()
    }

    /// the next one that counts
    #[cfg(test)]
    pub(crate) async fn recv(&mut self) -> Option<Request> {
        loop {
            if let Some(request) = self.take().await?.counts() {
                return Some(request);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn try_recv(&mut self) -> Result<Request, TryRecvError> {
        loop {
            if let Some(request) = self.try_take()?.counts() {
                return Ok(request);
            }
        }
    }

    pub(crate) fn max_capacity(&self) -> usize {
        self.0.max_capacity()
    }
}
