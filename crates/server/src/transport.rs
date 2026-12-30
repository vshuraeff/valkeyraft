use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use anyhow::{Result, ensure};
use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream, lookup_host};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval, sleep, sleep_until, timeout};
use valkeyraft_core::peers::{Refusal as LinkRefusal, VoteHistory};
use valkeyraft_core::{Heartbeat, Msg};
use valkeyraft_proto::{Entry, EntryId, Kind, NO_NODE, NodeId, SharedEntry, Slot, Value};

use crate::config::Peer;
use crate::failpoints::WallClock;
use crate::hello::{self, Head, Hello};
use crate::metrics::Counter;
use crate::tls::{self, Duplex, Socket};

mod members;
pub(crate) mod probe;
mod seeds;
mod transfer;
pub(crate) use members::Participants;
pub use transfer::Transfer;

pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;
pub(super) const LARGE_FRAME: usize = 128 * 1024;
/// the core keeps the values that it sends far below this (decisions A3)
pub(crate) const OUTBOUND_BYTE_BUDGET: usize = 64 * 1024 * 1024;
const EXPANDED_BYTE_BUDGET: usize = 128 * 1024 * 1024;
// charge for queue storage even when the payload has zero bytes.
const OUTBOUND_FRAME_OVERHEAD: usize = 128;
/// what may wait for the actor: events of all links, and bytes of each. a link that has to wait leaves its
/// heartbeats in the socket behind older frames, so the room is for more than comes during a slow sync
const EVENT_CAPACITY: usize = 4096;
const INBOUND_BYTE_BUDGET: usize = 64 * 1024 * 1024;
const MAX_INBOUND_HANDSHAKES: usize = 64;
const RESERVED_HANDSHAKES: usize = 16;
const HANDSHAKES_PER_SOURCE: usize = 8;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub(crate) struct LinkSettings {
    pub(crate) tls: Option<watch::Receiver<Arc<tls::PeerTls>>>,
    pub(crate) consensus_frames: bool,
    pub(crate) silence: Duration,
}

impl Default for LinkSettings {
    fn default() -> Self {
        Self {
            consensus_frames: false,
            silence: Duration::from_millis(crate::config::default_lease_ms()) * 2,
            tls: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct HandshakeFailures {
    pub(crate) limit: Counter,
    pub(crate) timeout: Counter,
    pub(crate) protocol: Counter,
    pub(crate) tls: Counter,
    traffic: std::sync::Mutex<BTreeMap<NodeId, Arc<PeerTraffic>>>,
    log: crate::log::Rate,
}

impl HandshakeFailures {
    pub(crate) fn new(peers: &[Peer]) -> Self {
        let failures = Self::default();
        for peer in peers {
            failures.register(peer.id);
        }
        failures
    }

    fn register(&self, peer: NodeId) {
        self.traffic
            .lock()
            .expect("traffic")
            .entry(peer)
            .or_default();
    }

    fn get(&self, peer: NodeId) -> Option<Arc<PeerTraffic>> {
        self.traffic.lock().expect("traffic").get(&peer).cloned()
    }

    pub(crate) fn counters(&self) -> BTreeMap<NodeId, Arc<PeerTraffic>> {
        self.traffic.lock().expect("traffic").clone()
    }

    pub(crate) fn refusal(&self, peer: NodeId, reason: &'static str) -> Option<u64> {
        if let Some(counts) = self.get(peer) {
            let index = REFUSED
                .iter()
                .position(|word| *word == reason)
                .unwrap_or(REFUSED.len() - 1);
            counts.refused[index].add(1);
        }
        self.log.refusal(peer, reason)
    }
}

#[derive(Default)]
pub(crate) struct PeerTraffic {
    pub(crate) refused: [Counter; REFUSED.len()],
    pub(crate) sent: Counter,
    pub(crate) received: Counter,
}
const DIAL_BACK: Duration = Duration::from_secs(5);
const RETRY_MIN: Duration = Duration::from_millis(25);
const RETRY_MAX: Duration = Duration::from_secs(1);
/// peer protocol identifier, sent by the dialer and echoed by the acceptor. in VRP2 a
/// Propose is no longer the owner's vote and Heartbeat carries the accepted frontier; in VRP3
/// Heartbeat says whether its sender is a startup witness (A8); in VRP4
/// an entry carries its transaction boundaries (a10); in VRP5 (decisions B0) entries
/// carry watch and touches; VRP6 adds membership and recovery messages; VRP7 adds the birth
/// of a cluster (decisions A12). VRP8 adds the ALONE flag to heartbeats (R6).
/// a peer of an earlier protocol is refused in both directions before any frame reaches the core
pub(crate) const MAGIC: [u8; 4] = *b"VRP8";
/// how often the reader of a silent link looks whether anything has come
const LOOK_INTERVAL: Duration = Duration::from_millis(10);
/// a link that this node finishes stays open so long for the peer to take the last word and close it. a peer
/// that finds the end before it takes what waits drops that with the link. S4 has 200 ms at least
pub(crate) const LAST_WORD: Duration = Duration::from_millis(100);
/// a refusal is over when no other one follows for so long. a dialer comes again within two seconds
const REFUSAL_LASTS: Duration = Duration::from_secs(5);
/// the reason words of a refusal that this build knows. for any other one of a peer it
/// says the last of them
pub(crate) const REFUSED: [&str; 17] = [
    "wrong_target",
    "protocol",
    "cluster",
    "members",
    "first_state",
    "lineage",
    "have_link",
    "profile",
    "level",
    "role",
    "initial_users",
    "unknown_id",
    "removed",
    "lost_log",
    "duplicate_id",
    "rolled_back",
    "other",
];
/// an older acceptor says no more than this
const NO_ANSWER: &str =
    "closed in the handshake: older version or another cluster, or check peer_tls on both nodes";

/// a frame came to this node after `came`, and all of it was here at `read`
#[derive(Clone, Copy, Debug)]
pub struct Arrival {
    pub came: Instant,
    pub read: Instant,
}

impl Arrival {
    #[cfg(test)]
    pub(crate) fn now() -> Self {
        let now = Instant::now();
        Self {
            came: now,
            read: now,
        }
    }
}

#[derive(Debug)]
pub enum PeerEvent {
    /// the peer took no link from the newest hello of this process, or gave up the link that it opened, and says
    /// this of the log here
    Refused {
        peer: NodeId,
        refusal: LinkRefusal,
    },
    LinkUp {
        peer: NodeId,
        link: PeerLink,
    },
    /// `generation`: that of the connection it was read on, as its link's
    Frame {
        peer: NodeId,
        generation: u64,
        payload: Bytes,
        arrival: Arrival,
        /// its share of the bytes that may wait
        _room: Option<OwnedSemaphorePermit>,
    },
    Decoded {
        peer: NodeId,
        generation: u64,
        bytes: usize,
        message: Box<Msg>,
        arrival: Arrival,
        _memory: tokio::sync::SemaphorePermit<'static>,
    },
    LinkDown {
        peer: NodeId,
        generation: u64,
    },
    /// a member asks for a base file
    Transfer(Transfer),
}

/// an outbound queue owned by a single live connection. dropping the handle closes the link.
/// the 64 MiB budget charges each payload plus 128 bytes until written or discarded.
#[derive(Debug)]
pub struct PeerLink {
    head: Box<Head>,
    send: mpsc::UnboundedSender<Outbound>,
    budget: Arc<Semaphore>,
    expanded: Arc<Semaphore>,
    shared: BTreeMap<usize, Weak<EntryCharge>>,
    proposals: BTreeMap<ProposalKey, Weak<QueuedProposal>>,
    reset: watch::Sender<bool>,
    faults: watch::Receiver<Fault>,
    generation: u64,
    heard: watch::Receiver<Option<Instant>>,
    quiet: Arc<Quiet>,
}

#[derive(Debug)]
struct Outbound {
    payload: Payload,
    queued_at: Instant,
    _budget: OwnedSemaphorePermit,
    _proposal: Option<Arc<QueuedProposal>>,
}

#[derive(Debug)]
enum Payload {
    Bytes(Bytes),
    Heartbeat(Box<Heartbeat>, Arc<WallClock>),
    Message(Box<Msg>, EncodingCharge),
    /// the last word on a link that this node gives up: a whole `Hello::Refused`, and no frame
    Refusal(Bytes),
}

/// the magic of a hello stands where a frame has its length, and no frame is so long
const _: () = assert!(u32::from_be_bytes(MAGIC) as usize > MAX_FRAME_LEN);

impl Payload {
    fn bytes(self) -> io::Result<Bytes> {
        match self {
            Self::Bytes(bytes) | Self::Refusal(bytes) => Ok(bytes),
            Self::Heartbeat(mut beat, wall) => {
                beat.wall_ms = wall.read();
                postcard::to_allocvec(&Msg::Heartbeat(*beat))
                    .map(Bytes::from)
                    .map_err(io::Error::other)
            }
            Self::Message(message, _expanded) => postcard::to_allocvec(&message)
                .map(Bytes::from)
                .map_err(io::Error::other),
        }
    }
}

fn reserved<T>(items: &Vec<T>) -> usize {
    items.capacity() * size_of::<T>()
}

fn entry_storage(entry: &Entry) -> usize {
    size_of::<Entry>()
        + reserved(&entry.keys)
        + reserved(&entry.cmds)
        + entry.cmds.iter().map(reserved).sum::<usize>()
        + reserved(&entry.boundaries)
        + entry
            .boundaries
            .iter()
            .map(|boundary| reserved(&boundary.keys))
            .sum::<usize>()
        + reserved(&entry.watch)
        + reserved(&entry.touches)
}

/// each message owns its containers. a decision can share its entry allocation with a queued proposal.
fn containers<'a>(message: &'a Msg, mut entry: impl FnMut(&'a SharedEntry)) -> usize {
    let mut visit = |value: &'a Value| {
        if let Value::Entry(shared) = value {
            entry(shared);
        }
    };
    size_of::<Msg>()
        + match message {
            Msg::Propose { value, .. } => {
                visit(value);
                0
            }
            Msg::Accept { values, .. } | Msg::Decide { values, .. } => {
                for (_, value) in values {
                    visit(value);
                }
                reserved(values)
            }
            Msg::Entries { entries, noops } => {
                for (_, value) in entries {
                    visit(value);
                }
                reserved(entries) + reserved(noops)
            }
            Msg::Promise {
                accepted,
                decided,
                noops,
                ..
            } => {
                for (_, _, value) in accepted {
                    visit(value);
                }
                for (_, value) in decided {
                    visit(value);
                }
                reserved(accepted) + reserved(decided) + reserved(noops)
            }
            _ => 0,
        }
}

#[derive(Debug)]
struct EntryCharge {
    // keep the allocation and its address valid throughout the charge.
    _entry: SharedEntry,
    _permit: OwnedSemaphorePermit,
    wire: usize,
}

#[derive(Debug)]
struct EncodingCharge {
    _envelope: OwnedSemaphorePermit,
    _entries: Vec<Arc<EntryCharge>>,
}

// a retry with another skip_from is a different claim. the adjacent owner vote travels separately.
type ProposalKey = (u32, Slot, Slot, EntryId);

#[derive(Debug)]
struct QueuedProposal {
    entry: Weak<Entry>,
}

fn proposal_key(msg: &Msg) -> Option<(ProposalKey, &SharedEntry)> {
    match msg {
        Msg::Propose {
            ring,
            slot,
            skip_from,
            value: Value::Entry(entry),
        } => Some(((*ring, *slot, *skip_from, entry.id), entry)),
        _ => None,
    }
}

impl PeerLink {
    pub fn head(&self) -> &Head {
        &self.head
    }

    /// wait for byte capacity. keep polling incoming events while waiting.
    /// cancellation while waiting leaves the payload with the caller.
    /// a queued write may be lost on disconnect. resend through the next LinkUp.
    pub async fn send(&mut self, payload: &Bytes) -> io::Result<()> {
        let weight = self.check_frame(payload.len())?;
        let permit = self
            .budget
            .clone()
            .acquire_many_owned(weight)
            .await
            .map_err(|_| io::ErrorKind::NotConnected)?;
        self.enqueue(Payload::Bytes(payload.clone()), permit, None)
    }

    /// exceeding the link's byte budget or sending an invalid frame resets the link.
    pub fn try_send(&mut self, payload: Bytes) -> io::Result<()> {
        let len = payload.len();
        self.try_enqueue(Payload::Bytes(payload), len, None)
    }

    pub(crate) fn try_message(&mut self, message: Msg) -> io::Result<()> {
        let key = proposal_key(&message);
        if let Some((key, entry)) = key
            && self
                .proposals
                .get(&key)
                .and_then(Weak::upgrade)
                .is_some_and(|pending| pending.entry.ptr_eq(&entry.downgrade()))
        {
            return self.check_connected();
        }
        if matches!(
            message,
            Msg::Propose { .. }
                | Msg::Accept { .. }
                | Msg::Promise { .. }
                | Msg::Decide { .. }
                | Msg::Entries { .. }
        ) {
            let len =
                postcard::experimental::serialized_size(&message).map_err(io::Error::other)?;
            if len >= LARGE_FRAME {
                self.check_frame(len)?;
                let expanded = self.charge_encoding(&message, len)?;
                let pending = key.map(|(k, entry)| {
                    self.proposals
                        .retain(|_, pending| pending.strong_count() != 0);
                    let marker = Arc::new(QueuedProposal {
                        entry: entry.downgrade(),
                    });
                    self.proposals.insert(k, Arc::downgrade(&marker));
                    marker
                });
                return self.try_enqueue(
                    Payload::Message(Box::new(message), expanded),
                    len,
                    pending,
                );
            }
        }
        let bytes = postcard::to_allocvec(&message).map_err(io::Error::other)?;
        self.try_send(Bytes::from(bytes))
    }

    pub(crate) fn try_heartbeat(
        &mut self,
        mut beat: Heartbeat,
        wall: Arc<WallClock>,
    ) -> io::Result<()> {
        // reserve the maximum timestamp size and the one-byte message tag
        beat.wall_ms = u64::MAX;
        let len = 1 + postcard::experimental::serialized_size(&beat).map_err(io::Error::other)?;
        self.try_enqueue(Payload::Heartbeat(Box::new(beat), wall), len, None)
    }

    fn charge_encoding(&mut self, msg: &Msg, wire: usize) -> io::Result<EncodingCharge> {
        self.shared.retain(|_, charge| charge.strong_count() != 0);
        let mut envelope = wire;
        let mut entries = BTreeMap::new();
        let containers = containers(msg, |entry| {
            let storage = entry_storage(entry);
            if storage < LARGE_FRAME {
                envelope += storage;
            } else {
                let address = std::ptr::from_ref::<Entry>(entry).addr();
                let (_, _, count) = entries.entry(address).or_insert((entry, storage, 0));
                *count += 1;
            }
        });
        envelope += containers;
        let mut shared = Vec::with_capacity(entries.len());
        let mut fresh = Vec::new();
        let mut additional = 0;
        for (address, (entry, storage, count)) in entries {
            let len = if let Some(existing) = self.shared.get(&address).and_then(Weak::upgrade) {
                let len = existing.wire;
                shared.push(existing);
                len
            } else {
                let len =
                    postcard::experimental::serialized_size(&**entry).map_err(io::Error::other)?;
                additional += len + storage;
                fresh.push((address, entry, len, storage));
                len
            };
            envelope -= count * len;
        }
        // one maximum-sized representation may occupy the budget alone.
        let weight = envelope + additional;
        if weight > EXPANDED_BYTE_BUDGET {
            let exclusive =
                self.reserve("expanded", &self.expanded, EXPANDED_BYTE_BUDGET as u32)?;
            return Ok(EncodingCharge {
                _envelope: exclusive,
                _entries: Vec::new(),
            });
        }
        let mut permit = self.reserve("expanded", &self.expanded, weight as u32)?;
        for (address, entry, len, storage) in fresh {
            let amount = len + storage;
            let held = Arc::new(EntryCharge {
                _entry: entry.clone(),
                _permit: permit.split(amount).expect("within the acquired charge"),
                wire: len,
            });
            self.shared.insert(address, Arc::downgrade(&held));
            shared.push(held);
        }
        Ok(EncodingCharge {
            _envelope: permit,
            _entries: shared,
        })
    }

    fn try_enqueue(
        &self,
        payload: Payload,
        len: usize,
        pending: Option<Arc<QueuedProposal>>,
    ) -> io::Result<()> {
        let weight = self.check_frame(len)?;
        self.enqueue(
            payload,
            self.reserve("wire", &self.budget, weight)?,
            pending,
        )
    }

    fn reserve(
        &self,
        name: &'static str,
        budget: &Arc<Semaphore>,
        weight: u32,
    ) -> io::Result<OwnedSemaphorePermit> {
        match budget.clone().try_acquire_many_owned(weight) {
            Ok(permit) => Ok(permit),
            Err(TryAcquireError::Closed) => Err(io::ErrorKind::NotConnected.into()),
            Err(TryAcquireError::NoPermits) => {
                self.reset.send_replace(true);
                Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "{name} budget exhausted: {weight} bytes requested, {} available",
                        budget.available_permits()
                    ),
                ))
            }
        }
    }

    fn check_connected(&self) -> io::Result<()> {
        if self.send.is_closed()
            || *self.reset.borrow()
            || self.faults.borrow().invalidates(self.generation)
        {
            return Err(io::ErrorKind::NotConnected.into());
        }
        Ok(())
    }

    fn check_frame(&self, len: usize) -> io::Result<u32> {
        self.check_connected()?;
        if len > MAX_FRAME_LEN {
            self.reset.send_replace(true);
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer frame too large",
            ));
        }
        Ok((len + OUTBOUND_FRAME_OVERHEAD) as u32)
    }

    /// what waits in the queue, with the frame that is being written. the link closes when either budget is
    /// used up, so the one that is nearer to its end counts, in bytes of the first
    pub(crate) fn queued_bytes(&self) -> usize {
        let wire = OUTBOUND_BYTE_BUDGET - self.budget.available_permits();
        let expanded = EXPANDED_BYTE_BUDGET - self.expanded.available_permits();
        wire.max(expanded / (EXPANDED_BYTE_BUDGET / OUTBOUND_BYTE_BUDGET))
    }

    /// the link writes what is queued in it, waits for the peer to close it (`LAST_WORD`) and closes, as long as
    /// somebody holds what this gives. a handle that is dropped takes the queue with it
    pub(crate) fn finish(self) -> impl Sized {
        self.reset
    }

    /// gives the link up and tells the peer why, behind what waits. a peer that does not get it hears it at its
    /// next hello
    pub(crate) fn refuse(self, refusal: &LinkRefusal) {
        let told = hello::encode(&Hello::refused(refusal)).map(Bytes::from);
        let told = told.and_then(|word| {
            let len = word.len();
            self.try_enqueue(Payload::Refusal(word), len, None)
        });
        if let Err(error) = told {
            tracing::debug!(%error, "the peer does not hear why its link ends");
        }
        let open = self.finish();
        tokio::spawn(async move {
            sleep(HANDSHAKE_TIMEOUT).await;
            drop(open);
        });
    }

    /// the transport generation of this link's connection: reset_links raises it for every peer
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// when the newest bytes came on this link. they can still wait for the actor, or in the socket
    pub(crate) fn heard(&self) -> Option<Instant> {
        *self.heard.borrow()
    }

    /// every frame that had come by then has gone into the event queue
    pub(crate) fn quiet(&self) -> Instant {
        self.quiet.get()
    }

    fn enqueue(
        &self,
        payload: Payload,
        permit: OwnedSemaphorePermit,
        pending: Option<Arc<QueuedProposal>>,
    ) -> io::Result<()> {
        self.check_connected()?;
        self.send
            .send(Outbound {
                payload,
                queued_at: Instant::now(),
                _budget: permit,
                _proposal: pending,
            })
            .map_err(|_| io::ErrorKind::NotConnected.into())
    }
}

/// each pair shares one duplex tcp connection. the lower id dials first.
/// per peer, LinkUp precedes frames and LinkDown ends that connection's events.
/// dropping the transport closes its listener and links.
pub struct PeerTransport {
    events: mpsc::Receiver<PeerEvent>,
    debug_faults: bool,
    refusals: Arc<Refusals>,
    /// what peers say of the log here. it goes before the other events
    told: mpsc::Receiver<(NodeId, LinkRefusal)>,
    _tasks: JoinSet<()>,
    members: members::Membership,
}

#[derive(Clone, Copy, Debug, Default)]
struct Fault {
    isolated: bool,
    /// the table names the peer no more: its link stays for the last words, and no base file goes on
    parts: bool,
    generation: u64,
    delay: Duration,
    remote: Option<hello::Link>,
    gives_way: bool,
    dialing: bool,
    down: Option<Instant>,
}

impl Fault {
    fn invalidates(self, generation: u64) -> bool {
        self.isolated || self.generation != generation
    }
}

impl PeerTransport {
    pub fn start(
        listener: TcpListener,
        local: watch::Receiver<Head>,
        peers: &[Peer],
        debug_faults: bool,
    ) -> Result<Self> {
        let mut transport = Self::open(
            Some(listener),
            local,
            peers,
            debug_faults,
            LinkSettings::default(),
            Default::default(),
        )?;
        if peers.is_empty() {
            transport.start_first(peers);
        }
        Ok(transport)
    }

    pub(crate) fn open(
        listener: Option<TcpListener>,
        local: watch::Receiver<Head>,
        peers: &[Peer],
        debug_faults: bool,
        settings: LinkSettings,
        failures: Arc<HandshakeFailures>,
    ) -> Result<Self> {
        let (send, events) = mpsc::channel(EVENT_CAPACITY);
        let (mut refusals, told) = Refusals::new(failures);
        refusals.proves = settings.tls.is_some();
        let id = {
            let head = local.borrow();
            ensure!(
                head.channel == hello::LINK && head.link.is_some() && head.progress.fence.is_some(),
                "expected local link identity, and what the log holds"
            );
            head.from
        };
        let mut ids = BTreeSet::new();
        for peer in peers {
            ensure!(
                peer.id != id && ids.insert(peer.id),
                "invalid peer id {}",
                peer.id
            );
        }
        let worker = listener.map(|listener| members::Worker {
            listener: Some(listener),
            local,
            settings,
            send,
            addresses: watch::Sender::new(BTreeMap::new()),
        });
        let mut transport = Self {
            events,
            debug_faults,
            refusals: Arc::new(refusals),
            told,
            _tasks: JoinSet::new(),
            members: members::Membership {
                worker,
                ..Default::default()
            },
        };
        if !peers.is_empty() {
            transport.start_first(peers);
        }
        Ok(transport)
    }

    fn start_first(&mut self, peers: &[Peer]) {
        self.replace_routes(peers, None);
    }

    pub async fn next_event(&mut self) -> Option<PeerEvent> {
        tokio::select! {
            biased;
            Some((peer, refusal)) = self.told.recv() => Some(PeerEvent::Refused { peer, refusal }),
            event = self.events.recv() => event,
        }
    }

    pub(crate) fn try_next_event(&mut self) -> Option<PeerEvent> {
        self.take_refusal()
            .map(|(peer, refusal)| PeerEvent::Refused { peer, refusal })
            .or_else(|| self.events.try_recv().ok())
    }

    pub(crate) fn take_refusal(&mut self) -> Option<(NodeId, LinkRefusal)> {
        self.told.try_recv().ok()
    }

    pub(crate) fn stop(&mut self) {
        self.members.worker = None;
        self._tasks.abort_all();
        self.members.routes.lock().clear();
        self.events.close();
        while self.events.try_recv().is_ok() {}
    }

    pub(crate) fn heard_votes(&self, peer: NodeId, uid: u64, joined: bool, votes: u64) {
        self.refusals
            .votes
            .lock()
            .expect("votes")
            .entry(peer)
            .or_default()
            .hear(uid, joined, votes);
    }

    /// the wal that the records of this node name for the id. from here on each handshake goes by it, and the
    /// votes of another wal are forgotten
    pub(crate) fn names(&self, peer: NodeId, uid: u64) {
        self.refusals.named.lock().expect("names").insert(peer, uid);
        if let Some(votes) = self.refusals.votes.lock().expect("votes").get_mut(&peer) {
            votes.retain_uid(uid);
        }
    }

    /// the actor gave up the link of this peer
    pub(crate) fn refuses(&self, peer: NodeId, word: &'static str) {
        if let Some(word) = HandshakeError::Refused(word, String::new()).word() {
            let mut peers = self.refusals.peers.lock().expect("refusals");
            peers.entry(peer).or_default().1 = Some((word, Instant::now()));
        }
    }

    /// how many events wait that the actor has not taken
    pub(crate) fn waiting(&self) -> usize {
        self.events.len()
    }

    #[cfg(test)]
    pub(crate) fn room(&self) -> usize {
        self.events.max_capacity()
    }

    /// the peers whose link was refused last, by them or by this node, with the word of `REFUSED`
    pub(crate) fn refused(&self) -> Vec<(NodeId, &'static str)> {
        self.refusals.current()
    }

    pub fn isolate(&self, peer: NodeId) -> Result<()> {
        self.peer_fault(peer)?.send_modify(|fault| {
            fault.isolated = true;
            fault.generation = fault.generation.wrapping_add(1);
        });
        Ok(())
    }

    /// closes every peer connection and reopens it with a new generation, which the links of the
    /// new connections carry: frames read on an older connection are not delivered after this
    /// call, and a peer writes on a newer one only after its handshake, so after this call. the
    /// generation each peer's new connections will carry
    pub(crate) fn reset_links(&self) -> BTreeMap<NodeId, u64> {
        self.members
            .routes
            .lock()
            .peers
            .iter()
            .map(|(&peer, route)| {
                let fault = &route.faults;
                fault.send_modify(|fault| fault.generation = fault.generation.wrapping_add(1));
                (peer, fault.borrow().generation)
            })
            .collect()
    }

    /// whether the transport has closed the connections of `generation` to `peer` (reset_links,
    /// isolate): an event of such a connection may still be queued, and is not to be acted on
    pub(crate) fn retired(&self, peer: NodeId, generation: u64) -> bool {
        self.members
            .routes
            .lock()
            .peers
            .get(&peer)
            .is_none_or(|route| route.faults.borrow().invalidates(generation))
    }

    pub fn heal(&self, peer: Option<NodeId>) -> Result<()> {
        ensure!(self.debug_faults, "RING DEBUG is disabled");
        if let Some(peer) = peer {
            self.peer_fault(peer)?
                .send_modify(|fault| fault.isolated = false);
        } else {
            for route in self.members.routes.lock().peers.values() {
                route.faults.send_modify(|fault| fault.isolated = false);
            }
        }
        Ok(())
    }

    pub fn delay(&self, peer: NodeId, delay: Duration) -> Result<()> {
        let fault = self.peer_fault(peer)?;
        ensure!(
            Instant::now().checked_add(delay).is_some(),
            "peer delay is too large"
        );
        fault.send_modify(|fault| fault.delay = delay);
        Ok(())
    }

    fn peer_fault(&self, peer: NodeId) -> Result<watch::Sender<Fault>> {
        ensure!(self.debug_faults, "RING DEBUG is disabled");
        self.members
            .routes
            .lock()
            .peers
            .get(&peer)
            .map(|route| route.faults.clone())
            .ok_or_else(|| anyhow::anyhow!("unknown peer {peer}"))
    }
}

#[derive(Default)]
struct PeerSerial {
    dial: u64,
    last: Option<hello::Link>,
}

impl PeerSerial {
    fn stamp(&mut self, local: &watch::Receiver<Head>, peer: NodeId) -> Head {
        let mut head = local.borrow().clone();
        head.to = peer;
        self.dial = self.dial.checked_add(1).expect("peer dial overflow");
        head.link.as_mut().expect("link identity").dial = self.dial;
        head
    }

    fn check_dial(&self, stamp: hello::Link) -> Result<(), LinkRefusal> {
        if self
            .last
            .is_some_and(|old| old.run == stamp.run && old.dial >= stamp.dial)
        {
            return Err(LinkRefusal::HaveLink);
        }
        Ok(())
    }
}

#[derive(Clone)]
struct AcceptPeer {
    faults: watch::Sender<Fault>,
    // holds the counter until the old connection closes
    serial: Arc<tokio::sync::Mutex<PeerSerial>>,
}

impl AcceptPeer {
    async fn lock(
        &self,
        stamp: hello::Link,
        lower: bool,
        has_joined: bool,
    ) -> Result<tokio::sync::OwnedMutexGuard<PeerSerial>, LinkRefusal> {
        let mut changes = self.faults.subscribe();
        let take = self.serial.clone().lock_owned();
        tokio::pin!(take);
        loop {
            let open = *changes.borrow_and_update();
            if open.dialing {
                if lower {
                    return Err(LinkRefusal::HaveLink);
                }
                self.faults.send_if_modified(|fault| {
                    if !fault.dialing || fault.generation != open.generation {
                        return false;
                    }
                    fault.generation = fault.generation.wrapping_add(1);
                    fault.dialing = false;
                    true
                });
            }
            if let Some(old) = open.remote {
                if old.run == stamp.run {
                    if old.dial >= stamp.dial {
                        return Err(LinkRefusal::HaveLink);
                    }
                } else if !has_joined || !open.gives_way {
                    return Err(LinkRefusal::DuplicateId { run: old.run });
                }
                self.faults.send_if_modified(|fault| {
                    if fault.generation != open.generation
                        || fault.remote != open.remote
                        || fault.gives_way != open.gives_way
                    {
                        return false;
                    }
                    fault.generation = fault.generation.wrapping_add(1);
                    fault.remote = None;
                    fault.gives_way = false;
                    true
                });
            }
            tokio::select! {
                biased;
                serial = &mut take => return Ok(serial),
                _ = changes.changed() => {}
            }
        }
    }
}

struct InboundStamp {
    stamp: hello::Link,
    faults: watch::Sender<Fault>,
    _serial: tokio::sync::OwnedMutexGuard<PeerSerial>,
}

impl Drop for InboundStamp {
    fn drop(&mut self) {
        self.faults.send_if_modified(|fault| {
            if fault.remote != Some(self.stamp) {
                return false;
            }
            fault.remote = None;
            fault.gives_way = false;
            fault.down = Some(Instant::now());
            true
        });
    }
}

/// the word of a refusal and the time of its attempt, none after a link came up
type Refusal = Option<(&'static str, Instant)>;

/// for each peer the last refusal, and the number of the newest attempt that wrote it
struct Refusals {
    peers: std::sync::Mutex<BTreeMap<NodeId, (u64, Refusal)>>,
    failures: Arc<HandshakeFailures>,
    votes: std::sync::Mutex<BTreeMap<NodeId, VoteHistory>>,
    /// `Core::named_uid` of each peer, as far as the records behind it are synced
    named: std::sync::Mutex<BTreeMap<NodeId, u64>>,
    /// of each peer that a state of the own table has named. an id has one kind for ever
    kinds: std::sync::Mutex<BTreeMap<NodeId, Kind>>,
    /// a certificate proves the id of each peer
    proves: bool,
    told: mpsc::Sender<(NodeId, LinkRefusal)>,
    /// the peers that said it
    removed: std::sync::Mutex<BTreeSet<NodeId>>,
}

impl Refusals {
    fn new(failures: Arc<HandshakeFailures>) -> (Self, mpsc::Receiver<(NodeId, LinkRefusal)>) {
        // one that finds no room comes again with the next dial
        let (told, heard) = mpsc::channel(64);
        let refusals = Self {
            peers: Default::default(),
            failures,
            votes: Default::default(),
            named: Default::default(),
            kinds: Default::default(),
            proves: false,
            removed: Default::default(),
            told,
        };
        (refusals, heard)
    }

    /// gives what the peer says of the log here to the actor. it answers the newest hello for this peer: the next
    /// one is stamped under the same `PeerSerial`, so after the end of this attempt and of its link. a hello of
    /// before a reset is not used any more, and nor is its answer
    fn hears(
        &self,
        error: HandshakeError,
        peer: NodeId,
        faults: &watch::Receiver<Fault>,
        generation: u64,
        known: bool,
    ) -> HandshakeError {
        let HandshakeError::Told(refusal, detail) = error else {
            return error;
        };
        let detail = if !known {
            format!("unknown peer address: {detail}")
        } else if faults.borrow().invalidates(generation) {
            format!("retired attempt: {detail}")
        } else {
            let _ = self.told.try_send((peer, refusal));
            detail
        };
        HandshakeError::Refused(refusal.word(), detail)
    }

    /// a12: the id belongs to another wal. it comes before all that is said of the connection (b8), or a second
    /// process beside the live one would hear of the link only
    fn check_uid(&self, local: &Head, remote: &Head) -> Result<(), LinkRefusal> {
        let named = self.named.lock().expect("names").get(&remote.from).copied();
        match named.filter(|named| *named != remote.uid) {
            Some(named) => Err(LinkRefusal::LostLog {
                named,
                born: local.lineage.filter(|_| local.born),
            }),
            None => Ok(()),
        }
    }

    /// by the own table, and not by the word of the peer. none: no table here names it, and a certificate proves its
    /// id, so its word counts. without a certificate it is a member until a table names it
    fn kind(&self, peer: NodeId) -> Option<Kind> {
        let named = self.kinds.lock().expect("kinds").get(&peer).copied();
        named.or((!self.proves).then_some(Kind::Data))
    }

    fn check_votes(&self, head: &Head) -> Result<(), LinkRefusal> {
        let votes = self.votes.lock().expect("votes");
        if let Some(stamp) = head.link {
            votes
                .get(&head.from)
                .copied()
                .unwrap_or_default()
                .check(head.uid, stamp.votes)?;
        }
        Ok(())
    }

    /// `attempt` is the dial number of the exchange. an older one that ends late changes nothing
    fn set(&self, peer: NodeId, attempt: u64, refusal: Refusal) {
        let mut peers = self.peers.lock().expect("refusals");
        let last = peers.entry(peer).or_default();
        if attempt >= last.0 {
            *last = (attempt, refusal);
        }
    }

    fn current(&self) -> Vec<(NodeId, &'static str)> {
        let peers = self.peers.lock().expect("refusals");
        peers
            .iter()
            .filter_map(|(&peer, &(_, refusal))| {
                let (word, at) = refusal?;
                (at.elapsed() < REFUSAL_LASTS).then_some((peer, word))
            })
            .collect()
    }
}

type Addresses = BTreeMap<NodeId, Vec<IpAddr>>;

async fn refresh_addresses(
    id: NodeId,
    mut target: watch::Receiver<String>,
    addresses: watch::Sender<Addresses>,
) {
    loop {
        let addr = target.borrow_and_update().clone();
        let current = target.clone();
        let refresh = async {
            if !addr.is_empty()
                && addr.parse::<SocketAddr>().is_err()
                && let Ok(found) = lookup_host(&addr).await
            {
                let ips = found.map(|at| at.ip().to_canonical()).collect();
                addresses.send_modify(|known| {
                    if matches!(current.has_changed(), Ok(false)) {
                        known.insert(id, ips);
                    }
                });
            }
            sleep(Duration::from_secs(60)).await;
        };
        tokio::select! {
            () = refresh => {}
            changed = target.changed() => if changed.is_err() { return; }
        }
    }
}

struct Admission {
    known: watch::Receiver<Addresses>,
    failures: Arc<HandshakeFailures>,
    settings: LinkSettings,
}

impl Admission {
    // call only after the certificate check for the id in hello
    fn proved(&self, peer: NodeId, ip: IpAddr) -> bool {
        self.settings.tls.is_some()
            || self
                .known
                .borrow()
                .get(&peer)
                .is_some_and(|ips| ips.contains(&ip))
    }
}

struct Place<F> {
    source: IpAddr,
    known: bool,
    exchange: Pin<Box<F>>,
}

fn source(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(ip) => IpAddr::V6((ip.to_bits() & (u128::MAX << 64)).into()),
        v4 => v4,
    }
}

// removing a future closes its socket before the next exchange starts.
fn make_room<F>(
    places: &mut VecDeque<Place<F>>,
    source: IpAddr,
    known: bool,
    failures: &HandshakeFailures,
) -> bool {
    let full = places.iter().filter(|p| p.source == source).count() >= HANDSHAKES_PER_SOURCE;
    let oldest = places
        .iter()
        .enumerate()
        .filter(|(_, p)| full && p.source == source && (known || !p.known))
        .min_by_key(|(_, p)| p.known)
        .map(|(i, _)| i);
    let unknown = places.iter().filter(|place| !place.known).count();
    if (!known
        && unknown - usize::from(oldest.is_some_and(|i| !places[i].known))
            >= MAX_INBOUND_HANDSHAKES - RESERVED_HANDSHAKES)
        || ((full || places.len() == MAX_INBOUND_HANDSHAKES) && oldest.is_none())
    {
        failures.limit.add(1);
        return false;
    }
    if let Some(i) = oldest {
        places.remove(i);
        failures.limit.add(1);
    }
    true
}

async fn next_exchange<F: Future>(places: &mut VecDeque<Place<F>>) -> F::Output {
    let (i, result) = std::future::poll_fn(|cx| {
        for (i, place) in places.iter_mut().enumerate() {
            if let Poll::Ready(result) = place.exchange.as_mut().poll(cx) {
                return Poll::Ready((i, result));
            }
        }
        Poll::Pending
    })
    .await;
    places.remove(i);
    result
}

pub(crate) enum HandshakeError {
    Tls(String),
    Io(io::Error),
    Refused(&'static str, String),
    /// a refusal that says something of the log here. `Refusals::hears` takes it
    Told(LinkRefusal, String),
}

impl From<io::Error> for HandshakeError {
    fn from(error: io::Error) -> Self {
        // the peer can send a tls alert after the local handshake completed
        if error.get_ref().is_some_and(|e| e.is::<rustls::Error>()) {
            return Self::Tls(error.to_string());
        }
        Self::Io(error)
    }
}

impl HandshakeError {
    /// the word of a refusal that leaves the pair without a link. `have_link` does not: another connection
    /// has the place, or a debug command took it
    fn word(&self) -> Option<&'static str> {
        match self {
            Self::Refused(word, _) if *word != "have_link" => Some(word),
            _ => None,
        }
    }

    fn log(self, failures: &HandshakeFailures, peer: Option<NodeId>, proved: bool) {
        if matches!(self, Self::Tls(_)) {
            failures.tls.add(1);
        }
        if matches!(self, Self::Io(_)) && !tracing::enabled!(tracing::Level::DEBUG) {
            return;
        }
        let allowed = match (&self, peer.filter(|_| proved)) {
            (Self::Refused(word, _), Some(peer)) => failures.refusal(peer, word),
            _ => failures.log.allow(peer.filter(|_| proved)),
        };
        let Some(suppressed) = allowed else {
            return;
        };
        let (reason, detail, message) = match self {
            Self::Tls(detail) => ("tls", detail, "peer_tls handshake failed"),
            Self::Refused(reason, detail) => (reason, detail, "peer refused"),
            Self::Io(error) => {
                tracing::debug!(peer, %error, suppressed, "peer handshake failed");
                return;
            }
            Self::Told(..) => unreachable!("judged by the live attempt first"),
        };
        let detail: String = detail
            .chars()
            .flat_map(char::escape_default)
            .take(200)
            .collect();
        tracing::warn!(
            event = "peer_refused",
            peer,
            reason,
            detail,
            suppressed,
            "{message}"
        );
    }
}

async fn timed_handshake<T>(
    exchange: impl Future<Output = Result<T, HandshakeError>>,
) -> Result<T, HandshakeError> {
    timeout(HANDSHAKE_TIMEOUT, exchange)
        .await
        .map_err(io::Error::from)?
}

async fn refuse(stream: &mut impl Duplex, reason: &'static str, detail: &str) -> HandshakeError {
    // keep the local refusal reason even if the peer has already closed
    let _ = hello::write(
        stream,
        &Hello::Refused {
            reason: reason.into(),
            detail: detail.into(),
            facts: hello::Facts::None,
        },
    )
    .await;
    HandshakeError::Refused(reason, detail.into())
}

/// who the peer is, before anything of its connection
async fn admit(
    stream: &mut impl Duplex,
    refusals: &Refusals,
    local: &Head,
    peer: NodeId,
    remote: &Head,
) -> Result<(), HandshakeError> {
    if let Err((reason, detail)) = local.check_identity(peer, remote) {
        return Err(refuse(stream, reason, detail).await);
    }
    if let Err(refusal) = refusals.check_uid(local, remote) {
        return Err(refuse_link(stream, refusal).await);
    }
    Ok(())
}

async fn receive(stream: &mut impl Duplex) -> Result<Hello, HandshakeError> {
    match hello::read_magic(stream)
        .await
        .map_err(HandshakeError::from)
    {
        Err(HandshakeError::Io(error)) if error.kind() == io::ErrorKind::InvalidData => {
            return Err(HandshakeError::Refused("protocol", error.to_string()));
        }
        result => result?,
    }
    match hello::read_body(stream).await.map_err(HandshakeError::from) {
        Err(HandshakeError::Io(error)) if error.kind() == io::ErrorKind::InvalidData => {
            Err(refuse(stream, "protocol", &error.to_string()).await)
        }
        result => result,
    }
}

async fn answer(stream: &mut impl Duplex, sent: &Head) -> Result<Hello, HandshakeError> {
    match receive(stream).await {
        Ok(Hello::Refused {
            reason,
            detail,
            facts,
        }) => Err(refused(sent, &reason, detail, facts)),
        other => other,
    }
}

/// what the peer says to the hello `sent`
fn refused(sent: &Head, reason: &str, detail: String, facts: hello::Facts) -> HandshakeError {
    if let Some(refusal) = sent.judged(reason, &facts) {
        return HandshakeError::Told(refusal, detail);
    }
    match REFUSED.into_iter().find(|word| *word == reason) {
        Some(word @ ("lost_log" | "rolled_back")) => HandshakeError::Refused(
            word,
            format!("refusal does not match the hello of this attempt ({facts:?}): {detail}"),
        ),
        Some(word) => HandshakeError::Refused(word, detail),
        None => HandshakeError::Refused("other", format!("{reason}: {detail}")),
    }
}

async fn refuse_link(stream: &mut impl Duplex, refusal: LinkRefusal) -> HandshakeError {
    // as in `refuse`
    let _ = hello::write(stream, &Hello::refused(&refusal)).await;
    HandshakeError::Refused(refusal.word(), hello::words(&refusal))
}

/// the hello of this node that opened a link, for the case that the peer gives the link up with a reason
struct Attempt {
    sent: Head,
    refusals: Arc<Refusals>,
    /// `Admission::proved`
    proved: bool,
}

impl Attempt {
    fn given_up(&self, hello: Hello, faults: &watch::Receiver<Fault>, generation: u64) {
        let Hello::Refused {
            reason,
            detail,
            facts,
        } = hello
        else {
            return;
        };
        let peer = self.sent.to;
        let error = refused(&self.sent, &reason, detail, facts);
        let error = (self.refusals).hears(error, peer, faults, generation, self.proved);
        if self.proved
            && let Some(word) = error.word()
        {
            let attempt = self.sent.link.expect("link stamp").dial;
            let refusal = Some((word, Instant::now()));
            self.refusals.set(peer, attempt, refusal);
        }
        error.log(&self.refusals.failures, Some(peer), self.proved);
    }
}

async fn accept_links(
    listener: TcpListener,
    mut address: impl FnMut(SocketAddr) -> IpAddr,
    local: watch::Receiver<Head>,
    routes: members::Directory,
    events: mpsc::Sender<PeerEvent>,
    refusals: Arc<Refusals>,
    admission: Admission,
) {
    let mut places = VecDeque::new();
    let mut links = JoinSet::new();
    loop {
        let incoming = tokio::select! {
            biased;
            Some(result) = links.join_next(), if !links.is_empty() => {
                if let Err(error) = result {
                    crate::log::limited!(warn, None, %error, "peer task failed");
                }
                continue;
            }
            result = next_exchange(&mut places) => {
                if let Some(link) = result {
                    links.spawn(link);
                }
                continue;
            }
            pair = listener.accept() => pair,
        };
        let (stream, from) = match incoming {
            Ok(pair) => pair,
            Err(error) => {
                crate::log::limited!(warn, None, %error, "peer accept failed");
                sleep(RETRY_MIN).await;
                continue;
            }
        };
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        let ip = address(from).to_canonical();
        let known = admission
            .known
            .borrow()
            .values()
            .any(|ips| ips.contains(&ip));
        let source = source(ip);
        if !make_room(&mut places, source, known, &admission.failures) {
            continue;
        }
        let (routes, local, admission, refusals) = (&routes, &local, &admission, &refusals);
        let events = events.clone();
        let exchange = async move {
            let mut known = None;
            // the number of this attempt, taken under the guard of the peer
            let mut attempt = 0;
            let exchange = async {
                let tls = admission
                    .settings
                    .tls
                    .as_ref()
                    .map(|rx| rx.borrow().clone());
                let (mut stream, socket, chain) = tls::open(stream, tls.as_deref(), None).await?;
                let Hello::Hello(remote) = receive(&mut stream).await? else {
                    return Err(refuse(&mut stream, "protocol", "expected Hello").await);
                };
                let peer = remote.from;
                if let Some(tls) = tls {
                    tls.verify(&chain, peer, false).map_err(|e| {
                        HandshakeError::Tls(format!("client certificate for node-{peer}: {e}"))
                    })?;
                }
                let id = local.borrow().from;
                if remote.to == NO_NODE && remote.channel == hello::CHECK {
                    // A stranger gets the same answer as before. A seed check
                    // cannot reserve a guest route or learn a removal or uid.
                    let head = local.borrow().clone();
                    let mut request = remote;
                    request.to = id;
                    if peer == id
                        || peer == NO_NODE
                        || !routes.lock().answers_seed(peer)
                        || head.check_identity(peer, &request).is_err()
                        || refusals.check_uid(&head, &request).is_err()
                        || head
                            .check_features(peer, refusals.kind(peer), &request)
                            .is_err()
                    {
                        return Err(refuse(&mut stream, "wrong_target", "wrong target id").await);
                    }
                    let mut reply = head;
                    reply.to = peer;
                    reply.channel = hello::CHECK.into();
                    reply.link = None;
                    send_welcome(&mut stream, reply, &request).await?;
                    return Ok(None);
                }
                if remote.to != id {
                    return Err(refuse(&mut stream, "wrong_target", "wrong target id").await);
                }
                if peer == id || peer == valkeyraft_proto::NO_NODE {
                    return Err(refuse(&mut stream, "unknown_id", "invalid peer id").await);
                }
                // never allocate a guest route or speak of removal to another cluster
                let same = local.borrow().check_identity(peer, &remote).is_ok();
                let route = routes
                    .lock()
                    .incoming(peer, remote.channel == hello::LINK && same);
                let route = match route {
                    Ok(route) => route,
                    // the member that is to add a new node asks who it is. that node has no table and so a route for
                    // nobody, and the question makes none
                    Err(_)
                        if same
                            && remote.channel == hello::CHECK
                            && local.borrow().first.is_none() =>
                    {
                        let mut head = local.borrow().clone();
                        if let Err((reason, detail)) =
                            head.check_features(peer, Some(Kind::Data), &remote)
                        {
                            return Err(refuse(&mut stream, reason, detail).await);
                        }
                        (head.to, head.channel, head.link) = (peer, remote.channel, None);
                        let state = CANDIDATE.into();
                        hello::write(&mut stream, &Hello::Welcome { head, state }).await?;
                        return Ok(None);
                    }
                    Err(word) => {
                        return Err(
                            refuse(&mut stream, word, "no incoming route for this id").await
                        );
                    }
                };
                let fetches = remote.channel == hello::TRANSFER;
                if fetches || remote.channel == hello::CHECK {
                    let faults = route.faults.subscribe();
                    let fault = *faults.borrow();
                    if fetches && fault.isolated {
                        return Err(refuse(&mut stream, "have_link", "peer is isolated").await);
                    }
                    if fetches && fault.parts {
                        return Err(refuse(&mut stream, "removed", "no member any more").await);
                    }
                    let mut local_head = local.borrow().clone();
                    local_head.to = peer;
                    local_head.channel = remote.channel.clone();
                    local_head.link = None;
                    admit(&mut stream, refusals, &local_head, peer, &remote).await?;
                    if let Err((reason, detail)) =
                        local_head.check_features(peer, refusals.kind(peer), &remote)
                    {
                        return Err(refuse(&mut stream, reason, detail).await);
                    }
                    if fetches && [&local_head, &remote].iter().any(|h| h.role == "arbiter") {
                        let detail = "an arbiter takes and gives no base file";
                        return Err(refuse(&mut stream, "role", detail).await);
                    }
                    send_welcome(&mut stream, local_head, &remote).await?;
                    if fetches {
                        let transfer = Transfer::new(peer, stream, faults);
                        // an actor that has left ends the connection
                        let _ = events.send(PeerEvent::Transfer(transfer)).await;
                    }
                    return Ok(None);
                }
                known = Some(peer);
                if remote.channel != hello::LINK {
                    return Err(refuse(&mut stream, "protocol", "unknown peer channel").await);
                }
                let stamp = remote.link.expect("link stamp");
                let mut serial = match route.serial.clone().try_lock_owned() {
                    Ok(serial) => serial,
                    Err(_) => {
                        let head = local.borrow().clone();
                        admit(&mut stream, refusals, &head, peer, &remote).await?;
                        if let Err((reason, detail)) =
                            head.check_features(peer, refusals.kind(peer), &remote)
                        {
                            return Err(refuse(&mut stream, reason, detail).await);
                        }
                        match route.lock(stamp, id < peer, remote.joined).await {
                            Ok(serial) => serial,
                            Err(refusal) => return Err(refuse_link(&mut stream, refusal).await),
                        }
                    }
                };
                let mut faults = route.faults.subscribe();
                let fault = *faults.borrow_and_update();
                if fault.isolated {
                    return Err(refuse(&mut stream, "have_link", "peer is isolated").await);
                }
                let head = serial.stamp(local, peer);
                attempt = serial.dial;
                admit(&mut stream, refusals, &head, peer, &remote).await?;
                if let Err(refusal) = serial
                    .check_dial(stamp)
                    .and_then(|()| refusals.check_votes(&remote))
                {
                    return Err(refuse_link(&mut stream, refusal).await);
                }
                if let Err((reason, detail)) =
                    head.check_features(peer, refusals.kind(peer), &remote)
                {
                    return Err(refuse(&mut stream, reason, detail).await);
                }
                serial.last = Some(stamp);
                route.faults.send_modify(|fault| fault.remote = Some(stamp));
                let active = InboundStamp {
                    stamp,
                    faults: route.faults.clone(),
                    _serial: serial,
                };
                let since = tokio::select! {
                    biased;
                    () = wait_for_reset(&mut faults, fault.generation) => return Err(io::Error::from(io::ErrorKind::ConnectionAborted).into()),
                    result = welcome(&mut stream, &head, &remote) => result.map_err(|error| {
                        refusals.hears(error, peer, &faults, fault.generation, admission.proved(peer, ip))
                    })?,
                };
                if !routes.lock().allowed(peer) {
                    return Err(io::Error::from(io::ErrorKind::ConnectionAborted).into());
                }
                let opened = Attempt {
                    sent: head,
                    refusals: refusals.clone(),
                    proved: admission.proved(peer, ip),
                };
                Ok(Some((
                    active,
                    opened,
                    remote,
                    faults,
                    fault.generation,
                    since,
                    (stream, socket),
                )))
            };
            let result = tokio::time::timeout_at(deadline, exchange)
                .await
                .unwrap_or_else(|error| Err(io::Error::from(error).into()));
            // record the end of this attempt before the next one starts
            let ended = Instant::now();
            match result {
                Ok(Some((active, opened, remote, faults, generation, since, stream))) => {
                    refusals.set(remote.from, attempt, None);
                    let settings = admission.settings.clone();
                    let failures = admission.failures.clone();
                    Some(async move {
                        let _active = active;
                        let traffic = failures.get(remote.from);
                        run_link(
                            stream,
                            since,
                            (opened, remote),
                            generation,
                            faults,
                            &events,
                            (settings, traffic.as_deref()),
                        )
                        .await;
                    })
                }
                Ok(None) => None,
                Err(error) => {
                    let proved = matches!(error, HandshakeError::Refused(..))
                        && known.is_some_and(|peer| admission.proved(peer, ip));
                    if proved && let Some((peer, word)) = known.zip(error.word()) {
                        refusals.set(peer, attempt, Some((word, ended)));
                    }
                    if !proved {
                        match &error {
                            HandshakeError::Tls(_) => {}
                            HandshakeError::Io(e) if e.kind() == io::ErrorKind::TimedOut => {
                                admission.failures.timeout.add(1)
                            }
                            _ => admission.failures.protocol.add(1),
                        }
                    }
                    error.log(&admission.failures, known, proved);
                    None
                }
            }
        };
        places.push_back(Place {
            source,
            known,
            exchange: Box::pin(exchange),
        });
    }
}

/// gives a time before the first frame that the peer can send, as `dial` does
async fn welcome(
    stream: &mut impl Duplex,
    head: &Head,
    remote: &Head,
) -> Result<Instant, HandshakeError> {
    let since = Instant::now();
    send_welcome(stream, head.clone(), remote).await?;
    if matches!(answer(stream, head).await?, Hello::Confirm) {
        Ok(since)
    } else {
        Err(refuse(stream, "protocol", "expected Confirm").await)
    }
}

/// the states of a `Hello::Welcome`
const MEMBER: &str = "member";
const CANDIDATE: &str = "candidate";

async fn send_welcome(stream: &mut impl Duplex, mut head: Head, remote: &Head) -> io::Result<()> {
    // an arbiter compares no users, so it does not get them
    if remote.role == "arbiter" {
        head.initial_users = None;
    }
    hello::write(
        stream,
        &Hello::Welcome {
            head,
            state: MEMBER.into(),
        },
    )
    .await
}

pub(crate) fn invalid(text: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, text.into())
}

/// the error names the protocol of the peer
pub(crate) fn check_magic(magic: [u8; 4]) -> io::Result<()> {
    if magic == MAGIC {
        return Ok(());
    }
    Err(invalid(format!(
        "peer protocol \"{}\", this build speaks \"{}\"",
        magic.escape_ascii(),
        MAGIC.escape_ascii()
    )))
}

pub(crate) async fn check_certificate(
    peer: Peer,
    kind: Option<Kind>,
    mut head: Head,
    proposed: Arc<tls::PeerTls>,
    file: Arc<tls::PeerTls>,
) -> Result<bool, String> {
    timed_handshake(async {
        let asked = transfer::ask(&peer, kind, &mut head, hello::CHECK, Some(&proposed)).await;
        let (_, _, chain) = asked?;
        Ok(file.verify(&chain, peer.id, false).is_ok()
            && file.verify(&chain, peer.id, true).is_ok())
    })
    .await
    .map_err(transfer::told)
}

async fn dial(
    stream: &mut impl Duplex,
    peer: NodeId,
    local: &watch::Receiver<Head>,
    serial: &mut PeerSerial,
    refusals: &Refusals,
) -> Result<(Head, Head, Instant), HandshakeError> {
    let mut head = serial.stamp(local, peer);
    if refusals.kind(peer) == Some(Kind::Arbiter) {
        head.initial_users = None;
    }
    hello::write(stream, &Hello::Hello(head.clone())).await?;
    let reply = match answer(stream, &head).await {
        Err(HandshakeError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(HandshakeError::Refused("protocol", NO_ANSWER.into()));
        }
        other => other?,
    };
    let Hello::Welcome {
        head: remote,
        state,
    } = reply
    else {
        return Err(refuse(stream, "protocol", "expected Welcome").await);
    };
    if remote.channel != hello::LINK {
        return Err(refuse(stream, "protocol", "expected channel link").await);
    }
    admit(stream, refusals, &head, peer, &remote).await?;
    if let Err(refusal) = serial
        .check_dial(remote.link.expect("link stamp"))
        .and_then(|()| refusals.check_votes(&remote))
    {
        return Err(refuse_link(stream, refusal).await);
    }
    if let Err((reason, detail)) = head.check_features(peer, refusals.kind(peer), &remote) {
        return Err(refuse(stream, reason, detail).await);
    }
    if state != MEMBER {
        return Err(refuse(stream, "members", "expected a configured member").await);
    }
    let since = Instant::now();
    hello::write(stream, &Hello::Confirm).await?;
    serial.last = remote.link;
    Ok((head, remote, since))
}

async fn wait_for_reset(faults: &mut watch::Receiver<Fault>, generation: u64) {
    // a quick isolate/heal still tears down the old connection.
    // closing the control channel also ends the link.
    drop(faults.wait_for(|fault| fault.invalidates(generation)).await);
}

async fn run_peer(
    local: watch::Receiver<Head>,
    peer: NodeId,
    mut target: seeds::Target,
    route: AcceptPeer,
    events: mpsc::Sender<PeerEvent>,
    refusals: Arc<Refusals>,
    settings: LinkSettings,
) {
    let mut backoff = RETRY_MIN;
    let mut faults = route.faults.subscribe();
    let higher = local.borrow().from > peer;
    // A plain seed chose its own id. Its refusal cannot retire this WAL.
    let proved = !target.once() || settings.tls.is_some();
    loop {
        let Some(addr) = target.address() else {
            return;
        };
        let fault = *faults.borrow_and_update();
        if target.once() && (fault.isolated || fault.remote.is_some()) {
            return;
        }
        let wait = async {
            if fault.isolated || addr.is_empty() {
                std::future::pending::<()>().await;
            }
            if higher && let Some(down) = fault.down {
                sleep_until(down + DIAL_BACK).await;
            }
            route.serial.clone().lock_owned().await
        };
        let mut serial = tokio::select! {
            biased;
            _ = target.changed() => continue,
            _ = faults.changed() => continue,
            serial = wait => serial,
        };
        // a link may have ended while this task waited for its serial
        if faults.has_changed().unwrap_or(true) {
            continue;
        }
        route.faults.send_modify(|f| f.dialing = true);
        let connect = async {
            let tcp = TcpStream::connect(&addr).await?;
            let tls = settings.tls.as_ref().map(|rx| rx.borrow().clone());
            let (mut stream, socket, _) = tls::open(tcp, tls.as_deref(), Some(peer)).await?;
            let reply = dial(&mut stream, peer, &local, &mut serial, &refusals).await;
            let (sent, remote, since) = match reply {
                Err(HandshakeError::Io(e))
                    if settings.tls.is_none()
                        && matches!(
                            e.kind(),
                            io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                        ) =>
                {
                    // a reset after Hello can be a TLS mismatch. it proves no refusal by this peer.
                    refusals.failures.protocol.add(1);
                    if let Some(suppressed) = refusals.failures.log.allow(None) {
                        tracing::warn!(peer, suppressed, reason="protocol", %e, "local plain protocol, check remote peer_tls");
                    }
                    return Err(e.into());
                }
                Err(HandshakeError::Refused("protocol", detail))
                    if detail == NO_ANSWER && settings.tls.is_none() =>
                {
                    return Err(HandshakeError::Refused(
                        "protocol",
                        format!("local plain protocol: {detail}"),
                    ));
                }
                other => other?,
            };
            let opened = Attempt {
                sent,
                refusals: refusals.clone(),
                proved,
            };
            Ok(((stream, socket), since, (opened, remote)))
        };
        let connection = tokio::select! {
            biased;
            _ = target.changed() => None,
            () = wait_for_reset(&mut faults, fault.generation) => None,
            result = timed_handshake(connect) => Some(result),
        };
        route.faults.send_modify(|f| {
            f.dialing = false;
            if let Some(Ok((_, _, (_, remote)))) = &connection {
                f.remote = remote.link;
            }
        });
        let Some(connection) = connection else {
            continue;
        };
        match connection {
            Ok((stream, since, heads)) => {
                backoff = RETRY_MIN;
                if proved {
                    refusals.set(peer, serial.dial, None);
                }
                let _active = InboundStamp {
                    stamp: heads.1.link.expect("link stamp"),
                    faults: route.faults.clone(),
                    _serial: serial,
                };
                let traffic = refusals.failures.get(peer);
                if !run_link(
                    stream,
                    since,
                    heads,
                    fault.generation,
                    faults.clone(),
                    &events,
                    (settings.clone(), traffic.as_deref()),
                )
                .await
                {
                    return;
                }
            }
            Err(error) => {
                if proved
                    && matches!(error, HandshakeError::Refused("removed", _))
                    && !faults.borrow().invalidates(fault.generation)
                {
                    refusals.removed.lock().expect("removed").insert(peer);
                }
                let error = refusals.hears(error, peer, &faults, fault.generation, proved);
                if proved && let Some(word) = error.word() {
                    refusals.set(peer, serial.dial, Some((word, Instant::now())));
                }
                error.log(&refusals.failures, Some(peer), proved);
                drop(serial);
            }
        }
        if target.once() {
            return;
        }
        tokio::select! {
            _ = target.changed() => { backoff = RETRY_MIN; }
            () = wait_for_reset(&mut faults, fault.generation) => {}
            () = sleep(backoff) => backoff = (backoff * 2).min(RETRY_MAX),
        }
    }
}

async fn run_link(
    (stream, socket): (Box<dyn Duplex>, Socket),
    since: Instant,
    (opened, remote): (Attempt, Head),
    generation: u64,
    mut faults: watch::Receiver<Fault>,
    events: &mpsc::Sender<PeerEvent>,
    (settings, traffic): (LinkSettings, Option<&PeerTraffic>),
) -> bool {
    let peer = remote.from;
    let (send, receive) = mpsc::unbounded_channel();
    let budget = Arc::new(Semaphore::new(OUTBOUND_BYTE_BUDGET));
    let (reset, mut saturated) = watch::channel(false);
    let (heard, last) = watch::channel(None);
    let (reader, writer) = tokio::io::split(stream);
    let quiet = Quiet::new(since);
    socket.lock().quiet = quiet.clone();
    let mut announced = false;
    let link_faults = faults.clone();
    let link = PeerLink {
        head: Box::new(remote),
        send,
        budget: budget.clone(),
        expanded: Arc::new(Semaphore::new(EXPANDED_BYTE_BUDGET)),
        shared: BTreeMap::new(),
        proposals: BTreeMap::new(),
        reset,
        faults: faults.clone(),
        generation,
        heard: last,
        quiet,
    };
    let active = async {
        events
            .send(PeerEvent::LinkUp { peer, link })
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        announced = true;
        socket.lock().silence = settings.silence;
        socket.lock().last_byte = Instant::now();
        if settings.consensus_frames {
            // the length and the byte of `Leaving` are two writes, and each write is a record under TLS
            let records = if settings.tls.is_some() { 2 } else { 0 };
            socket.lock().goodbye = 4 + 1 + records * tls::RECORD;
        }
        tokio::select! {
            result = read_frames((reader, socket), &opened, events, &link_faults, generation, &heard, (settings.consensus_frames, traffic)) => result,
            result = async {
                write_frames(writer, receive, link_faults.clone(), generation, traffic.map(|t| &t.sent)).await?;
                // only `finish` comes here
                sleep(LAST_WORD).await;
                Ok(())
            } => result,
        }
    };
    tokio::select! {
        biased;
        () = wait_for_reset(&mut faults, generation) => {}
        _ = saturated.wait_for(|reset| *reset) => {}
        result = active => {
            if let Err(error) = result {
                tracing::debug!(peer, %error, "peer disconnected");
            }
        }
    }
    budget.close();
    !announced
        || events
            .send(PeerEvent::LinkDown { peer, generation })
            .await
            .is_ok()
}

/// reads a link and knows since when each byte can have been here. the time of the read is too late for that:
/// while the reader waits for a place in the event queue, or the process gets no turn, what comes waits in
/// the socket. so a byte came after the last look that did not count it
pub(crate) struct Arrivals<R> {
    pub(crate) reader: R,
    /// the bytes that wait in the socket
    unread: fn(&R) -> io::Result<u64>,
    /// the last look at the socket
    looked: Instant,
    /// the bytes that the looks have counted and that are not read yet: each number came between its times
    waiting: VecDeque<(Instant, Instant, u64)>,
    /// the last byte that was read came between them
    came: Instant,
    here: Instant,
    quiet: Arc<Quiet>,
    again: Interval,
    /// only a link ends by it: `run_link` sets it. a hello and a transfer have limits of their own
    silence: Duration,
    last_byte: Instant,
    /// the bytes of `Leaving` in the socket, and every other frame has more
    goodbye: u64,
}

/// up to which time a link has nothing more to tell
#[derive(Debug)]
struct Quiet {
    start: Instant,
    micros: AtomicU64,
}

impl Quiet {
    fn new(start: Instant) -> Arc<Self> {
        let micros = AtomicU64::new(0);
        Arc::new(Self { start, micros })
    }

    fn set(&self, at: Instant) {
        let micros = at.duration_since(self.start).as_micros() as u64;
        self.micros.store(micros, Ordering::Release);
    }

    fn get(&self) -> Instant {
        self.start + Duration::from_micros(self.micros.load(Ordering::Acquire))
    }
}

impl<R> Arrivals<R> {
    /// no byte that is still to be read came before `since`
    pub(crate) fn new(reader: R, unread: fn(&R) -> io::Result<u64>, since: Instant) -> Self {
        let mut again = interval(LOOK_INTERVAL);
        again.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self {
            reader,
            unread,
            looked: since,
            waiting: VecDeque::new(),
            came: since,
            here: since,
            quiet: Quiet::new(since),
            again,
            silence: Duration::MAX,
            last_byte: Instant::now(),
            goodbye: 0,
        }
    }

    /// after which time the peer said something that is not read yet. nobody can tell what the bytes are, so
    /// the last ones can be `Leaving`, which is no sign of life
    fn life(&self) -> Option<Instant> {
        let mut last = self.goodbye;
        for &(since, _, bytes) in self.waiting.iter().rev() {
            if bytes > last {
                return Some(since);
            }
            last -= bytes;
        }
        None
    }

    /// says after which time more has come, if it has
    fn look(&mut self) -> io::Result<Option<Instant>> {
        // this end can stand still before the count and after it. so what the next look finds came after the
        // time before this count, and what this one finds came before the time after it
        let before = Instant::now();
        let counted = self.waiting.iter().map(|(.., bytes)| bytes).sum();
        let more = (self.unread)(&self.reader)?.saturating_sub(counted);
        let after = Instant::now();
        let since = std::mem::replace(&mut self.looked, before);
        if more == 0 {
            return Ok(None);
        }
        self.waiting.push_back((since, after, more));
        Ok(Some(since))
    }

    fn took(&mut self, mut bytes: u64) {
        while bytes > 0 {
            let Some((since, seen, waiting)) = self.waiting.front_mut() else {
                (self.came, self.here) = (self.looked, Instant::now());
                return;
            };
            (self.came, self.here) = (*since, *seen);
            let taken = bytes.min(*waiting);
            bytes -= taken;
            *waiting -= taken;
            if *waiting == 0 {
                self.waiting.pop_front();
            }
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Arrivals<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.waiting.is_empty() {
                this.look()?;
            }
            // rustls can return several frames from one read. keep all bytes of the read in
            // one arrival interval, so a later record cannot renew an older frame's lease.
            let cap = this
                .waiting
                .front()
                .map_or(buf.remaining(), |&(.., n)| buf.remaining().min(n as usize));
            let mut part = ReadBuf::new(buf.initialize_unfilled_to(cap));
            if let Poll::Ready(done) = Pin::new(&mut this.reader).poll_read(cx, &mut part) {
                let bytes = part.filled().len() as u64;
                buf.advance(bytes as usize);
                if bytes != 0 {
                    this.last_byte = Instant::now();
                }
                this.took(bytes);
                return Poll::Ready(done);
            }
            // the last look found nothing, and what came before it has left this reader
            if this.waiting.is_empty() {
                this.quiet.set(this.looked);
                if this.last_byte.elapsed() >= this.silence {
                    return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
                }
            }
            // look again soon, so that the last look before the next byte is not old
            ready!(this.again.poll_tick(cx));
        }
    }
}

async fn read_frames<R: AsyncRead + Unpin>(
    (mut reader, socket): (R, Socket),
    opened: &Attempt,
    events: &mpsc::Sender<PeerEvent>,
    faults: &watch::Receiver<Fault>,
    generation: u64,
    heard: &watch::Sender<Option<Instant>>,
    (consensus_frames, traffic): (bool, Option<&PeerTraffic>),
) -> io::Result<()> {
    let peer = opened.sent.to;
    let budget = Arc::new(Semaphore::new(INBOUND_BYTE_BUDGET));
    loop {
        let len = reader.read_u32().await?;
        if len.to_be_bytes() == MAGIC {
            let hello = hello::read_body(&mut reader).await?;
            opened.given_up(hello, faults, generation);
            return Ok(());
        }
        let len = len as usize;
        if len > MAX_FRAME_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "peer frame too large",
            ));
        }
        let mut payload = vec![0; len];
        reader.read_exact(&mut payload).await?;
        if let Some(traffic) = traffic {
            traffic.received.add(len as u64 + 4);
        }
        let arrival = {
            let raw = socket.lock();
            Arrival {
                came: raw.came,
                read: raw.here,
            }
        };
        // `Leaving` is no sign of life, also while it waits. it has no fields, so its frame is one byte
        let leaves = consensus_frames
            && len == 1
            && matches!(postcard::from_bytes(&payload), Ok(Msg::Leaving));
        if !leaves {
            heard.send_replace(Some(arrival.came));
        }
        let mut place = pin!(async {
            let room = budget.clone().acquire_many_owned(len as u32).await;
            let room = Some(room.map_err(io::Error::other)?);
            let payload = Bytes::from(payload);
            let event =
                frame_event(peer, generation, payload, consensus_frames, arrival, room).await?;
            let place = events.reserve().await;
            Ok::<_, io::Error>((event, place.map_err(|_| io::ErrorKind::BrokenPipe)?))
        });
        let (event, permit) = loop {
            tokio::select! {
                biased;
                placed = &mut place => break placed?,
                // a peer whose bytes come is not silent, although nobody can read them now
                _ = std::future::poll_fn(|cx| socket.lock().again.poll_tick(cx)) => {
                    let mut raw = socket.lock();
                    if raw.look()?.is_some() && let Some(since) = raw.life() {
                        heard.send_replace(Some(since));
                    }
                }
            }
        };
        let fault = faults.borrow();
        if fault.invalidates(generation) {
            return Err(io::ErrorKind::NotConnected.into());
        }
        permit.send(event);
        // the reader could not consume bytes while it waited for local capacity.
        socket.lock().last_byte = Instant::now();
    }
}

pub(crate) async fn frame_event(
    peer: NodeId,
    generation: u64,
    payload: Bytes,
    consensus: bool,
    arrival: Arrival,
    room: Option<OwnedSemaphorePermit>,
) -> io::Result<PeerEvent> {
    if !consensus || payload.len() < LARGE_FRAME {
        return Ok(PeerEvent::Frame {
            peer,
            generation,
            payload,
            arrival,
            _room: room,
        });
    }
    // a connection reads its next frame only after this one is queued. the permits also
    // bound the expanded messages waiting for the actor when several links receive at once.
    static DECODED: Semaphore = Semaphore::const_new(2);
    let permit = DECODED.acquire().await.map_err(io::Error::other)?;
    tokio::task::spawn_blocking(move || {
        let bytes = payload.len();
        let Ok((message, [])) = postcard::take_from_bytes(&payload) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid peer frame",
            ));
        };
        Ok(PeerEvent::Decoded {
            peer,
            generation,
            bytes,
            message: Box::new(message),
            arrival,
            _memory: permit,
        })
    })
    .await?
}

async fn write_frames(
    mut writer: impl AsyncWrite + Unpin,
    mut pending: mpsc::UnboundedReceiver<Outbound>,
    mut faults: watch::Receiver<Fault>,
    generation: u64,
    sent: Option<&Counter>,
) -> io::Result<()> {
    while let Some(frame) = pending.recv().await {
        loop {
            let fault = *faults.borrow_and_update();
            if fault.invalidates(generation) {
                return Err(io::ErrorKind::NotConnected.into());
            }
            let delay = fault.delay;
            let deadline = frame
                .queued_at
                .checked_add(delay)
                .ok_or(io::ErrorKind::InvalidInput)?;
            if deadline <= Instant::now() {
                break;
            }
            tokio::select! {
                biased;
                result = faults.changed() => result.map_err(|_| io::ErrorKind::BrokenPipe)?,
                () = sleep_until(deadline) => break,
            }
        }
        let framed = !matches!(frame.payload, Payload::Refusal(_));
        let (bytes, wire_budget) = match frame.payload {
            payload @ Payload::Message(..) => {
                static ENCODERS: Semaphore = Semaphore::const_new(2);
                let permit = ENCODERS.acquire().await.map_err(io::Error::other)?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    payload.bytes().map(|bytes| (bytes, frame._budget))
                })
                .await??
            }
            payload => (payload.bytes()?, frame._budget),
        };
        if faults.borrow().invalidates(generation) {
            return Err(io::ErrorKind::NotConnected.into());
        }
        if framed {
            writer.write_u32(bytes.len() as u32).await?;
        }
        writer.write_all(&bytes).await?;
        if pending.is_empty() {
            writer.flush().await?;
        }
        if let Some(sent) = sent {
            sent.add(bytes.len() as u64 + 4);
        }
        drop((wire_budget, frame._proposal));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::testing::WAIT;
    use tokio::io::duplex;
    use valkeyraft_core::peers::Why;

    pub(crate) mod certificates;
    mod discovery;

    mod fixture {
        use crate as valkeyraft_server;
        include!("../tests/hello_fixture/mod.rs");
    }

    fn local(id: NodeId) -> watch::Receiver<Head> {
        watch::channel(fixture::head(id, id)).1
    }

    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (one, two) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let (one, two) = (one.unwrap(), two.unwrap().0);
        // as on a link. without it linux holds a small write back until the other side confirms the one before,
        // and a paused clock is seconds ahead by then
        for stream in [&one, &two] {
            stream.set_nodelay(true).unwrap();
        }
        (one, two)
    }

    fn arrivals(stream: TcpStream) -> Arrivals<TcpStream> {
        let unread = |stream: &TcpStream| Ok(rustix::io::ioctl_fionread(stream)?);
        Arrivals::new(stream, unread, Instant::now())
    }

    /// r6, r7: bytes wait in the socket while nobody looks, or while the reader waits for its place. each
    /// counts from the last look before it came. the clock stands still between the steps
    #[tokio::test]
    async fn a_byte_came_after_the_last_look_that_did_not_count_it() {
        let (mut peer, stream) = pair().await;
        tokio::time::pause();
        let mut reader = arrivals(stream);
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let wait = || tokio::time::advance(Duration::from_secs(1));
        let mut send = async |waiting: u64, reader: &Arrivals<TcpStream>| {
            peer.write_all(b"abcd").await.unwrap();
            while (reader.unread)(&reader.reader).unwrap() < waiting {
                std::thread::yield_now();
            }
        };
        // no look since the start
        wait().await;
        send(4, &reader).await;
        wait().await;
        reader.read_u32().await.unwrap();
        assert_eq!((reader.came, reader.here), (start, at(2)));

        assert_eq!(reader.look().unwrap(), None);
        wait().await;
        send(4, &reader).await;
        assert_eq!(reader.look().unwrap(), Some(at(2)));
        assert_eq!(reader.look().unwrap(), None);
        wait().await;
        send(8, &reader).await;
        wait().await;
        assert_eq!(reader.look().unwrap(), Some(at(3)));
        wait().await;
        send(12, &reader).await;
        for (came, here) in [(at(2), at(3)), (at(3), at(5)), (at(5), at(6))] {
            reader.read_u32().await.unwrap();
            assert_eq!((reader.came, reader.here), (came, here));
        }
        // it is quiet from the first look on that finds nothing, and not while something waits
        assert_eq!(reader.quiet.get(), start);
        wait().await;
        let nothing = timeout(Duration::from_millis(1), reader.read_u32()).await;
        assert!(nothing.is_err());
        assert!((at(7)..=Instant::now()).contains(&reader.quiet.get()));
    }

    /// r7, a13: a look stands still on both sides of its count, and the frame is sent before the count. an upper
    /// bound below that time would show the clock of the peer too high, and a gap of the lease as closed
    #[tokio::test]
    async fn a_frame_came_between_the_bounds_of_a_look_that_stood_still() {
        let sent = std::cell::Cell::new(None);
        let start = Instant::now();
        let count = |sent: &&std::cell::Cell<Option<Instant>>| {
            let still = || std::thread::sleep(Duration::from_millis(20));
            still();
            sent.set(Some(Instant::now()));
            still();
            Ok(4)
        };
        let mut reader = Arrivals::new(&sent, count, start);
        assert_eq!(reader.look().unwrap(), Some(start));
        reader.took(4);
        let sent = sent.get().unwrap();
        assert_eq!(reader.came, start);
        assert!(reader.here >= sent + Duration::from_millis(20));
        // what comes right after the count is not older than the next lower bound says
        assert!(reader.looked + Duration::from_millis(20) <= sent);
    }

    /// r7: a heartbeat follows the handshake at once, and this end sleeps. when it looks for the first time the
    /// heartbeat has waited for a second, and nobody can say for how long
    #[tokio::test]
    async fn the_first_frame_came_after_the_answer_to_the_hello() {
        let beat = postcard::to_allocvec(&Msg::Heartbeat(Heartbeat::default())).unwrap();
        for dials in [true, false] {
            let (mut peer, mut stream) = pair().await;
            let (local, mut serial) = (local(0), PeerSerial::default());
            let mut head = fixture::head(1, 0);
            head.link.as_mut().unwrap().dial = 1;
            let theirs = async {
                if dials {
                    hello::read(&mut peer).await.unwrap();
                    let state = "member".into();
                    let welcome = Hello::Welcome { head, state };
                    hello::write(&mut peer, &welcome).await.unwrap();
                    hello::read(&mut peer).await.unwrap();
                } else {
                    hello::read(&mut peer).await.unwrap();
                    hello::write(&mut peer, &Hello::Confirm).await.unwrap();
                }
                peer.write_u32(beat.len() as u32).await.unwrap();
                peer.write_all(&beat).await.unwrap();
            };
            let before = Instant::now();
            let ours = async {
                if dials {
                    let (refusals, _told) = Refusals::new(Default::default());
                    let dialed = dial(&mut stream, 1, &local, &mut serial, &refusals).await;
                    dialed.ok().unwrap().2
                } else {
                    let head = serial.stamp(&local, 1);
                    welcome(&mut stream, &head, &head).await.ok().unwrap()
                }
            };
            let (since, ()) = tokio::join!(ours, theirs);
            let sent = Instant::now();
            while rustix::io::ioctl_fionread(&stream).unwrap() < 4 + beat.len() as u64 {
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_secs(1));

            let (events, mut queue) = mpsc::channel(EVENT_CAPACITY);
            let (_faults, faults) = watch::channel(Fault::default());
            let run = run_link(
                tls::plain(stream, since),
                since,
                (attempt(0, 1), fixture::head(1, 0)),
                0,
                faults,
                &events,
                (LinkSettings::default(), None),
            );
            let arrival = async {
                loop {
                    if let PeerEvent::Frame { arrival, .. } = queue.recv().await.unwrap() {
                        return arrival;
                    }
                }
            };
            let arrival = tokio::select! {
                _ = run => panic!("the link ended"),
                arrival = timeout(WAIT, arrival) => arrival.unwrap(),
            };
            assert!((before..=sent).contains(&arrival.came), "dials: {dials}");
            assert!(arrival.read >= sent + Duration::from_secs(1));
        }
    }

    /// r6: the time that a large frame spends in its decoder does not make its sender heard later
    #[tokio::test]
    async fn a_decoded_frame_keeps_the_time_of_its_arrival() {
        let large = Msg::Entries {
            entries: vec![(
                0,
                Value::Control {
                    kind: 1,
                    body: Bytes::from(vec![1; LARGE_FRAME]),
                },
            )],
            noops: Vec::new(),
        };
        let payload = Bytes::from(postcard::to_allocvec(&large).unwrap());
        let arrival = Arrival::now();
        sleep(Duration::from_millis(1)).await;
        let event = frame_event(1, 0, payload, true, arrival, None).await;
        let Ok(PeerEvent::Decoded { arrival: kept, .. }) = event else {
            panic!("expected a decoded frame");
        };
        assert_eq!((kept.came, kept.read), (arrival.came, arrival.read));
    }

    /// r6: the first frame has the only place in the queue, and the second waits for it. what comes after
    /// them says that the peer lives
    #[tokio::test]
    async fn a_reader_that_waits_for_its_place_still_hears_its_peer() {
        let (mut peer, stream) = pair().await;
        let (events, _queue) = mpsc::channel(1);
        let (heard, mut last) = watch::channel(None);
        let (_faults, fault) = watch::channel(Fault::default());
        let reader = tls::plain(stream, Instant::now());
        reader.1.lock().silence = Duration::from_secs(2);
        let traffic = PeerTraffic::default();
        let opened = attempt(0, 1);
        let read = read_frames(
            reader,
            &opened,
            &events,
            &fault,
            0,
            &heard,
            (false, Some(&traffic)),
        );
        let test = async {
            for _ in 0..2 {
                peer.write_all(&[0, 0, 0, 1, 7]).await.unwrap();
            }
            last.wait_for(Option::is_some).await.unwrap();
            while events.capacity() > 0 {
                sleep(Duration::from_millis(1)).await;
            }
            // the second frame is read by now or soon, and nothing else is ever read
            sleep(Duration::from_millis(50)).await;
            assert_eq!(traffic.received.get(), 10);
            let contact = *last.borrow();
            sleep(Duration::from_millis(2500)).await;
            assert_eq!(*last.borrow(), contact);
            let later = Some(Instant::now());
            while *last.borrow() <= later {
                peer.write_all(&[0]).await.unwrap();
                sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            result = read => panic!("{result:?}"),
            result = timeout(WAIT, test) => result.unwrap(),
        }
    }

    /// the hello by which one of these nodes opened a link
    fn attempt(from: NodeId, to: NodeId) -> Attempt {
        Attempt {
            sent: fixture::head(from, to),
            refusals: Arc::new(Refusals::new(Default::default()).0),
            proved: true,
        }
    }

    /// a12: a node that gives a link up says why, and the peer judges it by the hello of this very link. the word
    /// is the last thing on the link, and it does not wait for another handshake
    #[tokio::test]
    async fn a_link_that_is_given_up_tells_the_peer_why() {
        let born = Some([1; 16]);
        for (named, counts) in [(77, true), (1, false)] {
            let (one, two) = pair().await;
            let (refusals, mut told) = Refusals::new(Default::default());
            let mut opened = attempt(1, 0);
            opened.refusals = Arc::new(refusals);
            let refusals = opened.refusals.clone();
            let (events, mut queue) = mpsc::channel(8);
            let (other_events, _other) = mpsc::channel(8);
            let (_keep, faults) = watch::channel(Fault::default());
            let (now, settings) = (Instant::now(), || (LinkSettings::default(), None));
            let gives = run_link(
                tls::plain(one, now),
                now,
                (attempt(0, 1), fixture::head(1, 0)),
                0,
                faults.clone(),
                &events,
                settings(),
            );
            let hears = run_link(
                tls::plain(two, now),
                now,
                (opened, fixture::head(0, 1)),
                0,
                faults,
                &other_events,
                settings(),
            );
            let refusal = LinkRefusal::LostLog { named, born };
            let actor = async {
                let Some(PeerEvent::LinkUp { link, .. }) = queue.recv().await else {
                    panic!("expected a link");
                };
                link.refuse(&refusal);
            };
            let ends = async { tokio::join!(gives, hears, actor) };
            timeout(WAIT, ends).await.expect("both ends close");
            assert_eq!(told.try_recv().ok(), counts.then_some((0, refusal)));
            assert_eq!(refusals.current(), [(0, "lost_log")]);
        }
    }

    /// b8: who the peer is comes first, then its log, then its connection. a second process with an empty
    /// directory beside the live one hears that its log is not the one of the id
    #[tokio::test]
    async fn the_log_of_a_peer_is_judged_after_its_cluster_and_before_its_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let first = |digest| {
            Some(valkeyraft_core::config::First {
                epoch: 0,
                start: 0,
                digest,
                origin: None,
            })
        };
        let mut here = fixture::head(1, valkeyraft_proto::NO_NODE);
        (here.first, here.lineage) = (first(1), Some([1; 16]));
        let (heads, here) = watch::channel(here);
        let mut transport = PeerTransport::start(listener, here, &[peer], false).unwrap();
        let ask = async |change: &dyn Fn(&mut Head)| {
            let mut head = fixture::head(0, 1);
            (head.first, head.lineage) = (first(1), Some([1; 16]));
            change(&mut head);
            let mut socket = TcpStream::connect(addr).await.unwrap();
            hello::write(&mut socket, &Hello::Hello(head))
                .await
                .unwrap();
            let reply = hello::read(&mut socket).await.unwrap();
            (socket, reply)
        };
        let word = |reply: Hello| match reply {
            Hello::Refused { reason, facts, .. } => (reason, facts),
            other => panic!("{other:?}"),
        };
        timeout(WAIT, async {
            transport.names(0, 0);
            let (mut live, _) = ask(&|_| ()).await;
            hello::write(&mut live, &Hello::Confirm).await.unwrap();
            let up = transport.next_event().await;
            assert!(matches!(up, Some(PeerEvent::LinkUp { .. })));

            let lost = |lineage| hello::Facts::LostLog {
                named: Some(0),
                lineage,
            };
            let second = |head: &mut Head| {
                head.uid = 77;
                head.link.as_mut().unwrap().run += 1;
            };
            let born = lost(Some([1; 16]));
            let (reason, facts) = word(ask(&second).await.1);
            assert_eq!((reason.as_str(), facts), ("lost_log", born));
            let (reason, facts) = word(
                ask(&|head| {
                    head.uid = 77;
                    (head.channel, head.link) = (hello::CHECK.into(), None);
                })
                .await
                .1,
            );
            assert_eq!((reason.as_str(), facts), ("lost_log", born));
            for (change, reason) in [
                (
                    &(|head: &mut Head| {
                        second(head);
                        head.first = first(2);
                    }) as &dyn Fn(&mut Head),
                    "first_state",
                ),
                (
                    &|head| {
                        second(head);
                        head.lineage = Some([2; 16]);
                    },
                    "lineage",
                ),
                (&|head| head.link.as_mut().unwrap().run += 1, "duplicate_id"),
            ] {
                assert_eq!(word(ask(change).await.1).0, reason);
            }
            heads.send_modify(|head| head.born = false);
            let (_, facts) = word(ask(&second).await.1);
            assert_eq!(facts, lost(None), "nothing is lost where nobody is born");
        })
        .await
        .unwrap();
    }

    /// one link with the `run_link` of two nodes on its ends, and the queue of each actor has one place
    async fn both_ends(
        tls: Option<&tempfile::TempDir>,
        buffered: bool,
    ) -> (JoinSet<bool>, [End; 2]) {
        let (dialed, accepted) = pair().await;
        let certs = [0, 1].map(|id| tls.map(|dir| certificates::load(dir, id)));
        // a plain end that accepts would wait for the first byte
        let target = tls.is_none().then_some(0);
        let (dialed, accepted) = tokio::join!(
            tls::open(dialed, certs[0].as_deref(), Some(1)),
            tls::open(accepted, certs[1].as_deref(), target),
        );
        let mut tasks = JoinSet::new();
        let mut run = |opened: Result<_, HandshakeError>, tls: Option<Arc<tls::PeerTls>>, peer| {
            let (mut stream, socket, _): (Box<dyn Duplex>, Socket, _) = opened.ok().unwrap();
            if buffered {
                stream = Box::new(tokio::io::BufStream::new(stream));
            }
            let (events, queue) = mpsc::channel(1);
            let raw = socket.clone();
            tasks.spawn(async move {
                let (_keep, faults) = watch::channel(Fault::default());
                let settings = LinkSettings {
                    tls: tls.map(|t| watch::channel(t).1),
                    consensus_frames: true,
                    ..Default::default()
                };
                let heads = (attempt(1 - peer, peer), fixture::head(peer, 1 - peer));
                let (now, settings) = (Instant::now(), (settings, None));
                run_link((stream, raw), now, heads, 0, faults, &events, settings).await
            });
            (queue, socket)
        };
        let [one, two] = certs;
        let ends = [run(dialed, one, 1), run(accepted, two, 0)];
        let mut up = Vec::new();
        for (mut queue, socket) in ends {
            let Some(PeerEvent::LinkUp { link, .. }) = queue.recv().await else {
                panic!("expected a link");
            };
            up.push((link, queue, socket));
        }
        (tasks, up.try_into().ok().unwrap())
    }

    type End = (PeerLink, mpsc::Receiver<PeerEvent>, Socket);

    /// what waits goes first, `Leaving` is the last frame, and the link ends after it. the peer takes
    /// nothing for longer than `LAST_WORD`, and the queue has more than the sockets hold
    #[tokio::test]
    async fn a_finished_link_gives_its_last_word_and_then_its_end() {
        let dir = certificates::trial();
        // TLS seldom keeps a small frame back, so a buffer that always does shows that it is written out
        for (tls, buffered, before) in [
            (None, true, 0),
            (None, false, 0),
            (None, false, 300),
            (Some(&dir), false, 0),
            (Some(&dir), false, 300),
        ] {
            let (_tasks, [(mut link, ..), (_other, mut queue, _)]) = both_ends(tls, buffered).await;
            let body = Bytes::from(vec![1; 100_000]);
            let value = Value::Control { kind: 1, body };
            let frame = Msg::Entries {
                entries: vec![(0, value)],
                noops: Vec::new(),
            };
            for _ in 0..before {
                link.try_message(frame.clone()).unwrap();
            }
            link.try_message(Msg::Leaving).unwrap();
            let budget = link.budget.clone();
            let _closing = link.finish();
            if before > 0 {
                sleep(3 * LAST_WORD).await;
                assert!(budget.available_permits() < OUTBOUND_BYTE_BUDGET);
            }
            let began = Instant::now();
            let mut said = Vec::new();
            let read = async {
                while let PeerEvent::Frame { payload, .. } = queue.recv().await.unwrap() {
                    said.push(payload);
                }
            };
            timeout(WAIT, read).await.unwrap();
            assert!(began.elapsed() >= LAST_WORD, "{:?}", began.elapsed());
            let last = postcard::from_bytes(&said.pop().unwrap()).unwrap();
            assert!(matches!(last, Msg::Leaving), "{} frames", said.len());
            assert_eq!(said.len(), before);
        }
    }

    /// r6: the reader waits for its place and sees only how many bytes come. the goodbye alone is no sign of
    /// life there, and the smallest other message is one
    #[tokio::test]
    async fn a_goodbye_that_nobody_reads_is_no_sign_of_life() {
        let dir = certificates::trial();
        let fetch = || Msg::Fetch { from: 0 };
        for (tls, bytes) in [(None, 5), (Some(&dir), 49)] {
            for (last, more) in [(Msg::Leaving, 0), (fetch(), 1)] {
                let (_tasks, [(mut link, ..), (other, _queue, raw)]) = both_ends(tls, false).await;
                // one has the only place, and the reader holds the other one
                link.try_message(fetch()).unwrap();
                link.try_message(fetch()).unwrap();
                sleep(Duration::from_millis(100)).await;
                let before = other.heard().unwrap();
                link.try_message(last).unwrap();
                let waits = || raw.lock().waiting.iter().map(|(.., n)| n).sum::<u64>();
                let come = async {
                    while waits() < bytes + more {
                        sleep(Duration::from_millis(1)).await;
                    }
                };
                timeout(WAIT, come).await.unwrap();
                assert_eq!(waits(), bytes + more);
                assert_eq!(other.heard().unwrap() > before, more > 0);
            }
        }
    }

    /// during a slow sync the actor takes nothing, and the link reads on until its bytes are used up
    #[tokio::test]
    async fn a_link_reads_on_while_the_actor_stands_still() {
        let (peer, stream) = pair().await;
        let (events, mut queue) = mpsc::channel(EVENT_CAPACITY);
        let (heard, _last) = watch::channel(None);
        let (_faults, fault) = watch::channel(Fault::default());
        let opened = attempt(0, 1);
        let read = read_frames(
            tls::plain(stream, Instant::now()),
            &opened,
            &events,
            &fault,
            0,
            &heard,
            (false, None),
        );
        let (small, large) = (2_000, INBOUND_BYTE_BUDGET / MAX_FRAME_LEN);
        let write = async {
            let mut peer = peer;
            for _ in 0..small {
                peer.write_all(&[0, 0, 0, 0]).await.unwrap();
            }
            let payload = vec![0; MAX_FRAME_LEN];
            for _ in 0..=large {
                peer.write_u32(MAX_FRAME_LEN as u32).await.unwrap();
                peer.write_all(&payload).await.unwrap();
            }
            std::future::pending::<()>().await
        };
        let test = async {
            while queue.len() < small + large {
                sleep(Duration::from_millis(1)).await;
            }
            sleep(Duration::from_millis(200)).await;
            assert_eq!(queue.len(), small + large);
            for _ in 0..=small {
                queue.recv().await.unwrap();
            }
            while queue.len() < large {
                sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            result = read => panic!("{result:?}"),
            () = write => {}
            result = timeout(WAIT, test) => result.unwrap(),
        }
    }

    #[tokio::test]
    async fn the_last_frame_leaves_a_buffered_writer_while_the_link_is_idle() {
        let (mut link, receive, _controls) = queue(OUTBOUND_BYTE_BUDGET, Duration::ZERO);
        let (mut reader, writer) = duplex(1024);
        let task = tokio::spawn(write_frames(
            tokio::io::BufWriter::new(writer),
            receive,
            link.faults.clone(),
            0,
            None,
        ));
        link.try_message(Msg::Heartbeat(Default::default()))
            .unwrap();
        timeout(WAIT, reader.read_u32())
            .await
            .expect("the frame is still in the buffer")
            .unwrap();
        drop(link);
        task.await.unwrap().unwrap();
    }

    async fn handshake(stream: &mut impl Duplex, dial: u64) {
        let mut peer = fixture::head(0, 1);
        peer.link.as_mut().unwrap().dial = dial;
        hello::write(stream, &Hello::Hello(peer)).await.unwrap();
        let Hello::Welcome { head, .. } = hello::read(stream).await.unwrap() else {
            panic!("expected Welcome");
        };
        assert_eq!(head.link.unwrap().dial, dial);
        hello::write(stream, &Hello::Confirm).await.unwrap();
    }

    /// participants of which none parts
    fn stay(peers: &[(NodeId, String)]) -> impl Iterator<Item = (NodeId, &String, bool)> {
        peers.iter().map(|(id, addr)| (*id, addr, false))
    }

    pub(crate) fn buffered_link() -> (PeerLink, impl FnMut() -> Option<Bytes>) {
        let (link, mut receive, _controls) = queue(OUTBOUND_BYTE_BUDGET, Duration::ZERO);
        (link, move || {
            receive
                .try_recv()
                .ok()
                .map(|frame| frame.payload.bytes().unwrap())
        })
    }

    pub(crate) async fn heartbeat_delay() -> Duration {
        let (mut link, receive, _controls) = queue(OUTBOUND_BYTE_BUDGET, Duration::ZERO);
        let (mut reader, writer) = duplex(1024);
        let writer = tokio::spawn(write_frames(writer, receive, link.faults.clone(), 0, None));
        let beat = Msg::Heartbeat(Default::default());
        let bytes = postcard::to_allocvec(&beat).unwrap();
        let start = Instant::now();
        link.try_message(beat).unwrap();
        assert_eq!(reader.read_u32().await.unwrap() as usize, bytes.len());
        let mut actual = vec![0; bytes.len()];
        reader.read_exact(&mut actual).await.unwrap();
        let delay = start.elapsed();
        assert_eq!(actual, bytes);
        drop(link);
        writer.await.unwrap().unwrap();
        delay
    }

    #[tokio::test]
    async fn heartbeat_reads_the_clock_after_the_outbound_delay() {
        let (mut link, receive, _controls) = queue(OUTBOUND_BYTE_BUDGET, Duration::from_millis(50));
        let (mut reader, writer) = duplex(1024);
        let writer = tokio::spawn(write_frames(writer, receive, link.faults.clone(), 0, None));
        let wall = Arc::new(WallClock::default());
        wall.set_offset(86_400_000);
        link.try_heartbeat(Heartbeat::default(), wall.clone())
            .unwrap();
        wall.set_offset(0);
        let before = wall.read();
        let mut bytes = vec![0; reader.read_u32().await.unwrap() as usize];
        reader.read_exact(&mut bytes).await.unwrap();
        let Msg::Heartbeat(beat) = postcard::from_bytes(&bytes).unwrap() else {
            panic!("expected heartbeat");
        };
        assert!((before..=wall.read()).contains(&beat.wall_ms));
        drop(link);
        writer.await.unwrap().unwrap();
    }

    fn large_proposal() -> Msg {
        use valkeyraft_proto::{EntryId, EntryKind, Mode};
        let command = vec![Bytes::new(); 200_000];
        let value = Value::Entry(
            Entry {
                id: EntryId {
                    origin: 0,
                    incarnation: 1,
                    seq: 1,
                },
                ts_ms: 1,
                seed: 1,
                db: 0,
                kind: EntryKind::Cmd,
                mode: Mode::Quorum,
                keys: vec![],
                cmds: vec![command],
                boundaries: vec![],
                watch: vec![],
                touches: vec![],
            }
            .into(),
        );
        Msg::Propose {
            ring: 0,
            slot: 0,
            value,
            skip_from: 0,
        }
    }

    #[test]
    fn shared_entries_keep_distinct_claims_votes_decisions_and_catch_up_in_order() {
        use valkeyraft_core::{Ballot, Skip};
        let Msg::Propose { value, .. } = large_proposal() else {
            unreachable!()
        };
        let proposal = |skip_from| Msg::Propose {
            ring: 0,
            slot: 4,
            skip_from,
            value: value.clone(),
        };
        let vote = |skip_from| Msg::Accepted {
            slot: 4,
            ballot: Ballot::implicit(1),
            skip: Skip::new(skip_from, 4),
        };
        let decision = Msg::Decide {
            owner: 1,
            from: 4,
            to: 5,
            values: vec![(4, value.clone())],
        };
        let catch_up = Msg::Entries {
            entries: vec![(4, value.clone())],
            noops: vec![],
        };
        let expected = [
            proposal(4),
            vote(4),
            proposal(1),
            vote(1),
            decision,
            catch_up,
        ];
        let (mut link, mut receive, _) = queue(OUTBOUND_BYTE_BUDGET, Duration::ZERO);
        let Value::Entry(entry) = &value else {
            unreachable!()
        };
        let memory = postcard::experimental::serialized_size(&**entry).unwrap()
            + entry_storage(entry)
            + 4096;
        link.expanded = Arc::new(Semaphore::new(memory));
        for msg in &expected {
            link.try_message(msg.clone()).unwrap();
            if matches!(msg, Msg::Propose { .. }) {
                link.try_message(msg.clone()).unwrap();
            }
        }
        for msg in expected {
            let frame = receive.try_recv().unwrap();
            assert_eq!(
                frame.payload.bytes().unwrap().as_ref(),
                postcard::to_allocvec(&msg).unwrap()
            );
        }
        assert!(receive.try_recv().is_err());
        assert_eq!(link.budget.available_permits(), OUTBOUND_BYTE_BUDGET);
        assert_eq!(link.expanded.available_permits(), memory);
        link.try_message(proposal(1)).unwrap();
        drop(receive);
        assert_eq!(link.budget.available_permits(), OUTBOUND_BYTE_BUDGET);
        assert_eq!(link.expanded.available_permits(), memory);
    }

    #[test]
    fn repeated_proposals_wait_for_one_write_on_a_link() {
        let first = large_proposal();
        let bytes = postcard::to_allocvec(&first).unwrap();
        let (mut link, mut receive, _) =
            queue(bytes.len() + OUTBOUND_FRAME_OVERHEAD, Duration::ZERO);
        for _ in 0..8 {
            link.try_message(first.clone()).unwrap();
        }
        assert_eq!(receive.len(), 1);
        let frame = receive.try_recv().unwrap();
        assert_eq!(frame.payload.bytes().unwrap().as_ref(), bytes);
        assert_eq!(link.budget.available_permits(), 0);
        drop((frame._budget, frame._proposal));
        link.try_message(first).unwrap();
        let error = link.try_send(Bytes::new()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(error.to_string().contains("wire budget exhausted"));
        assert!(*link.reset.borrow());
        drop(receive);
        assert_eq!(
            link.budget.available_permits(),
            bytes.len() + OUTBOUND_FRAME_OVERHEAD
        );
        assert_eq!(link.expanded.available_permits(), EXPANDED_BYTE_BUDGET);
    }

    #[test]
    fn deferred_encoding_charges_empty_arguments_and_keeps_the_wire_permit() {
        let msg = large_proposal();
        let bytes = postcard::to_allocvec(&msg).unwrap();
        let mut expanded = bytes.len();
        let header = containers(&msg, |entry| expanded += entry_storage(entry));
        expanded += header;
        assert!(expanded >= bytes.len() + 200_000 * size_of::<Bytes>());
        let (mut link, mut receive, _) = queue(OUTBOUND_BYTE_BUDGET, Duration::ZERO);
        link.expanded = Arc::new(Semaphore::new(expanded));
        link.try_message(msg.clone()).unwrap();
        let frame = receive.try_recv().unwrap();
        assert_eq!(link.expanded.available_permits(), 0);
        let error = link.try_message(large_proposal()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(error.to_string().contains("expanded budget exhausted"));
        assert!(*link.reset.borrow());
        assert_eq!(frame.payload.bytes().unwrap().as_ref(), bytes);
        assert_eq!(link.expanded.available_permits(), expanded);
        assert_eq!(
            link.budget.available_permits(),
            OUTBOUND_BYTE_BUDGET - bytes.len() - OUTBOUND_FRAME_OVERHEAD
        );
        drop(frame._budget);
        assert_eq!(link.budget.available_permits(), OUTBOUND_BYTE_BUDGET);
    }

    fn queue(
        bytes: usize,
        delay: Duration,
    ) -> (
        PeerLink,
        mpsc::UnboundedReceiver<Outbound>,
        watch::Sender<Fault>,
    ) {
        let (send, receive) = mpsc::unbounded_channel();
        let (reset, _) = watch::channel(false);
        let (controls, faults) = watch::channel(Fault {
            delay,
            ..Fault::default()
        });
        let link = PeerLink {
            head: Box::new(fixture::head(1, 0)),
            send,
            budget: Arc::new(Semaphore::new(bytes)),
            expanded: Arc::new(Semaphore::new(EXPANDED_BYTE_BUDGET)),
            shared: BTreeMap::new(),
            proposals: BTreeMap::new(),
            reset,
            faults,
            generation: 0,
            heard: watch::channel(None).1,
            quiet: Quiet::new(Instant::now()),
        };
        (link, receive, controls)
    }

    #[tokio::test(start_paused = true)]
    async fn burst_beyond_sixteen_frames_has_one_fixed_delay() {
        let delay = Duration::from_millis(40);
        let started = Instant::now();
        let (mut link, receive, _controls) = queue(OUTBOUND_BYTE_BUDGET, delay);
        timeout(WAIT, async {
            for value in 0..96 {
                link.send(&Bytes::from(vec![value])).await.unwrap();
            }
        })
        .await
        .unwrap();
        let faults = link.faults.clone();
        drop(link);
        let (mut reader, writer) = duplex(1024);
        let sent = Arc::new(Counter::default());
        let count = sent.clone();
        let writer =
            tokio::spawn(
                async move { write_frames(writer, receive, faults, 0, Some(&count)).await },
            );
        for value in 0..96 {
            assert_eq!(reader.read_u32().await.unwrap(), 1);
            assert_eq!(reader.read_u8().await.unwrap(), value);
            let elapsed = started.elapsed();
            assert!(elapsed >= delay && elapsed < 2 * delay, "{elapsed:?}");
        }
        writer.await.unwrap().unwrap();
        assert_eq!(sent.get(), 96 * 5);
    }

    #[tokio::test]
    async fn cancelling_a_byte_budget_wait_leaves_the_empty_frame_with_the_sender() {
        let (mut link, mut receive, _controls) = queue(OUTBOUND_FRAME_OVERHEAD, Duration::ZERO);
        let payload = Bytes::new();
        link.send(&payload).await.unwrap();
        let frame = receive.try_recv().unwrap();
        assert_eq!(link.budget.available_permits(), 0);
        tokio::select! {
            biased;
            result = link.send(&payload) => panic!("empty frame must wait for capacity: {result:?}"),
            () = std::future::ready(()) => {}
        }
        drop(frame);
        assert_eq!(link.budget.available_permits(), OUTBOUND_FRAME_OVERHEAD);
        timeout(WAIT, link.send(&payload)).await.unwrap().unwrap();
        assert!(
            receive
                .try_recv()
                .unwrap()
                .payload
                .bytes()
                .unwrap()
                .is_empty()
        );
        assert!(matches!(
            receive.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn rejects_an_oversized_frame_from_its_length_header() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
        timeout(WAIT, async {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            handshake(&mut stream, 1).await;
            let Some(PeerEvent::LinkUp {
                peer: 0,
                link: _link,
            }) = transport.next_event().await
            else {
                panic!("missing link-up event");
            };
            stream.write_u32(MAX_FRAME_LEN as u32 + 1).await.unwrap();
            assert!(matches!(
                transport.next_event().await,
                Some(PeerEvent::LinkDown {
                    peer: 0,
                    generation: 0
                })
            ));
        })
        .await
        .unwrap();
    }

    /// reset_links closes a live connection without delivering what it still
    /// carries, and the next connection's link has the generation it returned
    #[tokio::test]
    async fn reset_links_closes_the_connection_and_raises_the_generation() {
        reset_with(None, None).await;
        let dir = certificates::trial();
        reset_with(
            Some(certificates::load(&dir, 1)),
            Some(certificates::load(&dir, 0)),
        )
        .await;
    }

    async fn reset_with(tls: Option<Arc<tls::PeerTls>>, client: Option<Arc<tls::PeerTls>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::open(
            Some(listener),
            local(1),
            &[peer],
            false,
            LinkSettings {
                tls: tls.map(|t| watch::channel(t).1),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
        let client = client.as_deref();
        timeout(WAIT, async {
            let dial = |counter| async move {
                let tcp = TcpStream::connect(addr).await.unwrap();
                let (mut stream, _, _) = tls::open(tcp, client, Some(1)).await.ok().unwrap();
                handshake(&mut stream, counter).await;
                stream
            };
            let mut old = dial(1).await;
            let Some(PeerEvent::LinkUp { peer: 0, link }) = transport.next_event().await else {
                panic!("missing link-up event");
            };
            assert_eq!(link.generation(), 0);
            assert_eq!(transport.reset_links(), BTreeMap::from([(0, 1)]));
            // written before the old connection is closed, never delivered
            drop(old.write_all(&[0, 0, 0, 1, 7]).await);
            drop(old.flush().await);
            assert!(matches!(
                transport.next_event().await,
                Some(PeerEvent::LinkDown {
                    peer: 0,
                    generation: 0
                })
            ));
            assert!(transport.retired(0, 0) && !transport.retired(0, 1));
            let mut rest = Vec::new();
            drop(old.read_to_end(&mut rest).await);
            assert!(rest.is_empty());
            drop(link);
            let mut new = dial(2).await;
            let Some(PeerEvent::LinkUp { peer: 0, link }) = transport.next_event().await else {
                panic!("missing link-up event");
            };
            assert_eq!(link.generation(), 1);
            new.write_u32(1).await.unwrap();
            new.write_u8(8).await.unwrap();
            new.flush().await.unwrap();
            let Some(PeerEvent::Frame {
                peer: 0,
                generation: 1,
                payload,
                ..
            }) = transport.next_event().await
            else {
                panic!("missing frame");
            };
            assert_eq!(payload.as_ref(), [8]);
        })
        .await
        .unwrap();
    }

    pub(crate) fn capture_log() -> (tempfile::NamedTempFile, tracing::subscriber::DefaultGuard) {
        let logs = tempfile::NamedTempFile::new().unwrap();
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(logs.reopen().unwrap())
            .finish();
        (logs, tracing::subscriber::set_default(subscriber))
    }

    fn assert_protocol_refusal(logs: &tempfile::NamedTempFile) {
        let content = std::fs::read_to_string(logs.path()).unwrap();
        assert!(
            content
                .lines()
                .any(|line| line.contains("\"event\":\"peer_refused\"")
                    && line.contains("\"reason\":\"protocol\"")
                    && line.contains("VRP7")
                    && line.contains("VRP8")),
            "{content}"
        );
    }

    /// a transfer never takes the place of a consensus link. only a member gets one, and nobody a channel that
    /// this build does not know
    #[tokio::test]
    async fn a_transfer_is_no_link() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(listener, local(1), &[peer], true).unwrap();
        let says = async |from, channel: &str| {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let mut head = fixture::head(from, 1);
            head.channel = channel.into();
            head.link = None;
            hello::write(&mut stream, &Hello::Hello(head))
                .await
                .unwrap();
            let answer = timeout(WAIT, hello::read(&mut stream)).await.unwrap();
            let word = match answer.unwrap() {
                Hello::Refused { reason, .. } => reason,
                Hello::Welcome { head, .. } => head.channel,
                other => panic!("{other:?}"),
            };
            (stream, word)
        };
        assert_eq!(says(0, "other").await.1, "protocol");
        assert_eq!(says(7, "transfer").await.1, "unknown_id");
        let (mut stream, word) = says(0, "transfer").await;
        assert_eq!(word, "transfer");
        let event = timeout(WAIT, transport.next_event()).await.unwrap();
        let Some(PeerEvent::Transfer(transfer)) = event else {
            panic!("{event:?}")
        };
        assert_eq!(transfer.peer, 0);
        // an isolation cuts off what runs, and lets no other one in
        let runs = transfer.with(|mut stream| async move {
            stream.write_all(b"x").await?;
            std::future::pending::<Result<()>>().await
        });
        let isolated = async {
            assert_eq!(stream.read_u8().await.unwrap(), b'x');
            transport.isolate(0).unwrap();
        };
        let (ended, ()) = timeout(WAIT, async { tokio::join!(runs, isolated) })
            .await
            .unwrap();
        assert!(ended.unwrap_err().to_string().contains("cut off"));
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(says(0, "transfer").await.1, "have_link");
        assert!(transport.dial_transfer(0).is_none());
    }

    /// node 0 with the transfer that it dialed, and node 1 with the one that came
    pub(crate) async fn transfer() -> [(PeerTransport, Transfer); 2] {
        let (here, there) = (listening(0).await, listening(1).await);
        let mut donor = PeerTransport::start(there.0, local(1), &[here.1], false).unwrap();
        let asker = PeerTransport::start(here.0, local(0), &[there.1], false).unwrap();
        let dialed = timeout(WAIT, asker.dial_transfer(1).unwrap()).await;
        let came = timeout(WAIT, async {
            loop {
                if let Some(PeerEvent::Transfer(transfer)) = donor.next_event().await {
                    break transfer;
                }
            }
        });
        let came = came.await.unwrap();
        [(asker, dialed.unwrap().unwrap()), (donor, came)]
    }

    #[tokio::test]
    async fn a_node_dials_a_transfer_beside_its_link() {
        let [(asker, dialed), (_donor, came)] = transfer().await;
        assert_eq!((came.peer, dialed.peer), (0, 1));
        let sent = came.with(|mut stream| async move { Ok(stream.write_all(b"file").await?) });
        let mut got = [0; 4];
        let read = dialed.with(|mut stream| async move {
            stream.read_exact(&mut got).await?;
            Ok(got)
        });
        let (sent, read) = tokio::join!(sent, read);
        sent.unwrap();
        assert_eq!(&read.unwrap(), b"file");
        assert!(asker.dial_transfer(7).is_none());
    }

    /// a transfer ends on both sides with the place of the other node in the table, whatever its bytes do
    #[tokio::test]
    async fn a_transfer_ends_with_its_member() {
        let [(mut asker, dialed), (mut donor, came)] = transfer().await;
        for (transport, transfer, peer) in [(&mut donor, came, 0), (&mut asker, dialed, 1)] {
            let runs = transfer.with(|stream| async move {
                let _open = stream;
                std::future::pending::<Result<()>>().await
            });
            assert_eq!(transport.replace_routes(&[], Some(2)), [peer]);
            let ended = timeout(WAIT, runs).await.unwrap();
            assert!(ended.unwrap_err().to_string().contains("cut off"));
        }
        assert!(asker.dial_transfer(1).is_none());
    }

    /// a peer of the previous protocol dials in; it gets no acknowledgement and its
    /// frames never reach the core
    #[tokio::test]
    async fn refuses_an_older_dialer_before_any_frame() {
        let (logs, _capture) = capture_log();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"VRP7\x00\x01").await.unwrap();
        stream.write_u32(1).await.unwrap();
        stream.write_u8(0).await.unwrap();
        let mut ack = Vec::new();
        // the refused connection is closed with our frame unread, which may reset it
        match timeout(WAIT, stream.read_to_end(&mut ack)).await.unwrap() {
            Ok(_) => assert!(ack.is_empty(), "older dialer acknowledged: {ack:?}"),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
        }
        assert!(
            timeout(Duration::from_millis(200), transport.next_event())
                .await
                .is_err(),
            "older dialer reached the core"
        );
        assert_protocol_refusal(&logs);
    }

    #[test]
    fn compatibility_rules_apply_in_order_and_in_both_directions() {
        let local = fixture::head(1, 0);
        let peer = fixture::head(0, 1);
        let check = |local: &Head, peer: &Head| {
            local
                .check_identity(peer.from, peer)
                .and_then(|()| local.check_features(peer.from, Some(Kind::Data), peer))
                .map_err(|(reason, _)| reason)
        };
        for (remote, expected) in [
            (
                Head {
                    to: 2,
                    ..peer.clone()
                },
                Err("wrong_target"),
            ),
            (
                Head {
                    cluster_name: "other".into(),
                    digest: None,
                    ..peer.clone()
                },
                Err("cluster"),
            ),
            (
                Head {
                    epoch: None,
                    ..peer.clone()
                },
                Err("members"),
            ),
            (
                Head {
                    digest: None,
                    ..peer.clone()
                },
                Err("members"),
            ),
            (
                Head {
                    epoch: None,
                    digest: None,
                    ..peer.clone()
                },
                Ok(()),
            ),
            (
                Head {
                    epoch: Some(2),
                    digest: Some(2),
                    ..peer.clone()
                },
                Ok(()),
            ),
            (
                Head {
                    lineage: Some([2; 16]),
                    ..peer.clone()
                },
                Ok(()),
            ),
            (
                Head {
                    min_level: 2,
                    ..peer.clone()
                },
                Err("level"),
            ),
            (
                Head {
                    max_level: 0,
                    ..peer.clone()
                },
                Err("level"),
            ),
            (
                Head {
                    active_level: 2,
                    ..peer.clone()
                },
                Err("level"),
            ),
            (
                Head {
                    wal_level: 2,
                    ..peer.clone()
                },
                Err("level"),
            ),
            (
                Head {
                    role: "unknown".into(),
                    ..peer.clone()
                },
                Err("protocol"),
            ),
            (
                Head {
                    reap: hello::Reap {
                        interval_ms: 0,
                        batch: 1,
                    },
                    ..peer.clone()
                },
                Ok(()),
            ),
        ] {
            assert_eq!(check(&local, &remote), expected);
        }
        let master = Head {
            initial_users: Some([1; 32]),
            ..local.clone()
        };
        let arbiter = Head {
            role: "arbiter".into(),
            ..peer.clone()
        };
        let word = |own: &Head, named, peer: &Head| {
            let checked = own.check_features(peer.from, named, peer);
            checked.map_err(|(reason, _)| reason)
        };
        let (data, voter) = (Some(Kind::Data), Some(Kind::Arbiter));
        assert_eq!(word(&master, voter, &arbiter), Ok(()));
        assert_eq!(word(&master, data, &arbiter), Err("role"));
        assert_eq!(word(&master, None, &arbiter), Ok(()));
        assert_eq!(word(&master, voter, &peer), Err("role"));
        assert_eq!(word(&master, data, &peer), Err("initial_users"));
        assert_eq!(word(&master, None, &peer), Err("initial_users"));
        assert_eq!(word(&arbiter, data, &master), Ok(()));
        assert_eq!(word(&arbiter, voter, &master), Err("role"));
    }

    async fn listening(id: NodeId) -> (TcpListener, Peer) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, Peer { id, addr })
    }

    async fn next_link(transport: &mut PeerTransport, id: NodeId) -> PeerLink {
        loop {
            match transport.next_event().await {
                Some(PeerEvent::LinkUp { peer, link }) if peer == id => return link,
                Some(PeerEvent::LinkDown { peer, .. }) if peer == id => {}
                other => panic!("link of {id}, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_later_list_changes_the_address_and_retires_only_the_absent_id() {
        timeout(WAIT, async {
            let (left, _) = listening(0).await;
            let (old, old_addr) = listening(300).await;
            let (right, new_addr) = listening(300).await;
            let (last, last_addr) = listening(2).await;
            let mut a = PeerTransport::start(left, local(0), &[], true).unwrap();
            let mut b = PeerTransport::start(right, local(300), &[], true).unwrap();
            let mut c = PeerTransport::start(last, local(2), &[], true).unwrap();
            let accepts = [Peer {
                id: 0,
                addr: String::new(),
            }];
            b.replace_routes(&accepts, Some(301));
            c.replace_routes(&accepts, Some(3));
            // the file can still name a peer that the log has already removed
            a.refusals.failures.register(1);
            a.replace_routes(std::slice::from_ref(&last_addr), Some(3));
            assert!(a.refusals.failures.get(1).is_none());
            let keep = next_link(&mut a, 2).await;
            let _other = next_link(&mut c, 0).await;
            // a report names 300 before the local table does. the report can go away and come back
            a.replace_routes(&[last_addr.clone(), old_addr.clone()], Some(3));
            let (mut first, _) = old.accept().await.unwrap();
            let Hello::Hello(stale) = hello::read(&mut first).await.unwrap() else {
                panic!()
            };
            a.replace_routes(&[last_addr.clone(), new_addr.clone()], Some(3));
            assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
            let link = next_link(&mut a, 300).await;
            let other = next_link(&mut b, 0).await;
            assert!(other.head.link.unwrap().dial > stale.link.unwrap().dial);
            let traffic = a.refusals.failures.get(300).unwrap();
            a.replace_routes(&[last_addr.clone(), old_addr], Some(3));
            assert!(!a.retired(300, link.generation()));
            assert_eq!(
                a.replace_routes(std::slice::from_ref(&last_addr), Some(3)),
                [300]
            );
            assert!(a.retired(300, link.generation()));
            assert!(!a.retired(2, keep.generation()));
            assert!(matches!(
                b.next_event().await,
                Some(PeerEvent::LinkDown { peer: 0, .. })
            ));
            assert!(timeout(RETRY_MIN * 3, old.accept()).await.is_err());
            a.replace_routes(&[last_addr.clone(), new_addr], Some(301));
            let again = next_link(&mut a, 300).await;
            assert_ne!(again.generation(), link.generation());
            assert!(a.retired(300, link.generation()));
            assert!(Arc::ptr_eq(
                &traffic,
                &a.refusals.failures.get(300).unwrap()
            ));
            assert_eq!(
                a.refusals
                    .failures
                    .counters()
                    .keys()
                    .copied()
                    .collect::<Vec<_>>(),
                [2, 300]
            );
            // now 300 is removed for good. a late refusal cannot bring back its counters
            let kept = a.refusals.failures.get(2).unwrap();
            assert_eq!(a.replace_routes(&[last_addr], Some(301)), [300]);
            a.refusals.failures.refusal(300, "removed");
            assert!(a.refusals.failures.get(300).is_none());
            assert!(Arc::ptr_eq(&kept, &a.refusals.failures.get(2).unwrap()));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn guests_need_a_missing_quorum_and_removal_stops_only_new_dials() {
        timeout(WAIT, async {
            let (listener, addr) = listening(0).await;
            let mut a = PeerTransport::start(listener, local(0), &[], false).unwrap();
            a.replace_routes(&[], Some(3));
            let come = async |id, dial| {
                let mut stream = TcpStream::connect(&addr.addr).await.unwrap();
                let mut head = fixture::head(id, 0);
                head.link.as_mut().unwrap().dial = dial;
                hello::write(&mut stream, &Hello::Hello(head)).await.unwrap();
                let reply = hello::read(&mut stream).await.unwrap();
                (stream, reply)
            };
            assert!(matches!(come(1, 1).await.1, Hello::Refused { reason, .. } if reason == "removed"));
            assert!(a.take_removed().is_empty());
            a.set_quorum(true);
            assert!(matches!(come(300, 1).await.1, Hello::Refused { reason, .. } if reason == "unknown_id"));
            a.set_quorum(false);
            let (mut stream, welcome) = come(300, 2).await;
            assert!(matches!(welcome, Hello::Welcome { .. }));
            hello::write(&mut stream, &Hello::Confirm).await.unwrap();
            let guest = next_link(&mut a, 300).await;
            a.set_quorum(true);
            assert!(matches!(come(300, 3).await.1, Hello::Refused { reason, .. } if reason == "unknown_id"));
            let (other, peer) = listening(300).await;
            assert!(a.replace_routes(&[peer], Some(301)).is_empty());
            a.stop_dialing();
            stream.write_all(&[0, 0, 0, 1, 7]).await.unwrap();
            assert!(matches!(a.next_event().await, Some(PeerEvent::Frame { peer: 300, .. })));
            assert!(!a.retired(300, guest.generation()));
            drop(stream);
            assert!(matches!(a.next_event().await, Some(PeerEvent::LinkDown { peer: 300, .. })));
            assert!(timeout(RETRY_MIN * 3, other.accept()).await.is_err());
            assert_eq!(a.replace_routes(&[], Some(301)), [300]);
            assert!(a.retired(300, guest.generation()));
        }).await.unwrap();
    }

    #[tokio::test]
    async fn a_removed_reply_goes_to_the_dialer_once() {
        timeout(WAIT, async {
            let (left, _) = listening(1).await;
            let (right, peer) = listening(3).await;
            let mut b = PeerTransport::start(right, local(3), &[], false).unwrap();
            b.replace_routes(&[], Some(4));
            let a = PeerTransport::start(left, local(1), &[peer], false).unwrap();
            while a.take_removed().is_empty() {
                tokio::task::yield_now().await;
            }
            a.stop_dialing();
            assert!(a.take_removed().is_empty());
            assert!(b.take_removed().is_empty());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn when_dials_cross_the_lower_id_keeps_its_dial() {
        timeout(WAIT, async {
            let (left, a) = listening(0).await;
            let (right, b) = listening(2).await;
            let (gate, proxy) = listening(0).await;
            let mut high = PeerTransport::start(right, local(2), &[proxy], false).unwrap();
            // the higher id knows an address but waits for the lower id first
            assert!(timeout(RETRY_MIN * 3, gate.accept()).await.is_err());
            high.members.routes.lock().peers[&0].faults.send_modify(|f| f.down = Some(Instant::now() - DIAL_BACK));
            let (mut outgoing, _) = gate.accept().await.unwrap();
            let late = hello::read(&mut outgoing).await.unwrap();
            let (hold, to_high) = listening(2).await;
            let mut low = PeerTransport::start(left, local(0), &[to_high], false).unwrap();
            let (mut kept, _) = hold.accept().await.unwrap();
            let first = hello::read(&mut kept).await.unwrap();
            let mut incoming = TcpStream::connect(&a.addr).await.unwrap();
            hello::write(&mut incoming, &late).await.unwrap();
            assert!(matches!(hello::read(&mut incoming).await.unwrap(), Hello::Refused { reason, .. } if reason == "have_link"));
            let mut accepted = TcpStream::connect(&b.addr).await.unwrap();
            hello::write(&mut accepted, &first).await.unwrap();
            let welcome = hello::read(&mut accepted).await.unwrap();
            assert!(matches!(welcome, Hello::Welcome { .. }));
            assert_eq!(outgoing.read(&mut [0]).await.unwrap(), 0);
            hello::write(&mut kept, &welcome).await.unwrap();
            let confirm = hello::read(&mut kept).await.unwrap();
            hello::write(&mut accepted, &confirm).await.unwrap();
            let link = next_link(&mut low, 2).await;
            let _remote = next_link(&mut high, 0).await;
            assert_eq!(link.head.link.unwrap().dial, 2);
            low.heard_votes(2, 2, true, 5);
            let mut again = TcpStream::connect(&a.addr).await.unwrap();
            hello::write(&mut again, &late).await.unwrap();
            assert!(matches!(hello::read(&mut again).await.unwrap(), Hello::Refused { reason, .. } if reason == "have_link"));
            assert!(!low.retired(2, link.generation()));
            assert!(low.try_next_event().is_none());
            assert!(high.try_next_event().is_none());
        }).await.unwrap();
    }

    #[tokio::test]
    async fn the_first_list_starts_both_ends_and_an_old_list_cannot_end_them() {
        let config = crate::config::Config::parse(
            r#"node_id = 0
            cluster_name = "test"
            client_addr = "127.0.0.1:7000"
            peer_addr = "127.0.0.1:7100"
            backend_addr = "127.0.0.1:6380"
            wal_dir = "w"
            members = [{id=0,addr="a:1"}, {id=1,addr="b:2"}, {id=2,addr="c:3"}]"#,
        )
        .unwrap();
        let open = |id, listener| {
            PeerTransport::open(
                Some(listener),
                local(id),
                &[],
                false,
                LinkSettings::default(),
                Default::default(),
            )
            .unwrap()
        };
        let left = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let right = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peers = [(1, right.local_addr().unwrap().to_string())];
        let others = [(0, left.local_addr().unwrap().to_string())];
        let (mut a, mut b) = (open(0, left), open(1, right));
        let core = |id| valkeyraft_core::Core::new(valkeyraft_core::CoreConfig::new(id, 3));
        let (x, y) = (core(0), core(1));
        assert!(
            a.set_participants(Participants::new(2, &x, stay(&peers)), &config)
                .is_empty()
        );
        assert!(
            b.set_participants(Participants::new(1, &y, stay(&others)), &config)
                .is_empty()
        );
        timeout(WAIT, async {
            let Some(PeerEvent::LinkUp { peer: 1, link }) = a.next_event().await else {
                panic!()
            };
            let Some(PeerEvent::LinkUp {
                peer: 0,
                link: _other,
            }) = b.next_event().await
            else {
                panic!()
            };
            for revision in [1, 2] {
                assert!(
                    a.set_participants(Participants::new(revision, &x, stay(&[])), &config)
                        .is_empty()
                );
            }
            assert!(
                a.set_participants(Participants::new(3, &x, stay(&peers)), &config)
                    .is_empty()
            );
            assert!(!a.retired(1, link.generation()));
            assert_eq!(
                a.set_participants(Participants::new(4, &x, stay(&[])), &config),
                [1]
            );
            assert!(a.retired(1, link.generation()));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn incompatible_nodes_both_log_the_reason_and_do_not_open_the_link() {
        for reason in [
            "cluster",
            "members",
            "lineage",
            "profile",
            "initial_users",
            "level",
        ] {
            let (logs, _capture) = capture_log();
            let left = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let right = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let l = Peer {
                id: 0,
                addr: left.local_addr().unwrap().to_string(),
            };
            let r = Peer {
                id: 1,
                addr: right.local_addr().unwrap().to_string(),
            };
            let mut a = fixture::head(0, 1);
            let mut b = fixture::head(1, 0);
            match reason {
                "cluster" => a.cluster_name.push('x'),
                "members" => a.digest = Some(90),
                "lineage" => {
                    a.lineage = Some([1; 16]);
                    b.lineage = Some([2; 16]);
                }
                "profile" => a.profile.push('x'),
                "initial_users" => b.initial_users = Some([1; 32]),
                "level" => b.wal_level = 2,
                _ => unreachable!(),
            }
            let mut acceptor =
                PeerTransport::start(right, watch::channel(b).1, &[l], false).unwrap();
            let mut dialer = PeerTransport::start(left, watch::channel(a).1, &[r], false).unwrap();
            timeout(WAIT, async {
                loop {
                    let content = std::fs::read_to_string(logs.path()).unwrap();
                    let both = [0, 1].into_iter().all(|id| {
                        content.lines().any(|line| {
                            line.contains("\"event\":\"peer_refused\"")
                                && line.contains(&format!("\"peer\":{id}"))
                                && line.contains(&format!("\"reason\":\"{reason}\""))
                        })
                    });
                    if both {
                        break;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("both sides must report the mismatch");
            assert!(dialer.try_next_event().is_none() && acceptor.try_next_event().is_none());
        }
    }

    #[tokio::test]
    async fn dialer_checks_welcome_and_returns_the_refusal_to_the_acceptor() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 1,
            addr: addr.to_string(),
        };
        let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut transport = PeerTransport::start(local_listener, local(0), &[peer], false).unwrap();
        timeout(WAIT, async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let Hello::Hello(sent) = hello::read(&mut stream).await.unwrap() else {
                panic!("expected Hello");
            };
            assert_eq!((sent.from, sent.to, sent.link.unwrap().dial), (0, 1, 1));
            let mut head = fixture::head(1, 0);
            head.profile.push('x');
            hello::write(
                &mut stream,
                &Hello::Welcome {
                    head,
                    state: "member".into(),
                },
            )
            .await
            .unwrap();
            let Hello::Refused { reason, .. } = hello::read(&mut stream).await.unwrap() else {
                panic!("expected Refused");
            };
            assert_eq!(reason, "profile");
            assert!(transport.try_next_event().is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn neither_a_partial_nor_a_refused_exchange_opens_the_link() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
        timeout(WAIT, async {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            hello::write(&mut stream, &Hello::Hello(fixture::head(0, 1)))
                .await
                .unwrap();
            assert!(matches!(
                hello::read(&mut stream).await.unwrap(),
                Hello::Welcome { .. }
            ));
            assert!(transport.try_next_event().is_none());
            hello::write(
                &mut stream,
                &Hello::Refused {
                    reason: "profile".into(),
                    detail: "refused welcome".into(),
                    facts: Default::default(),
                },
            )
            .await
            .unwrap();
            assert_eq!(
                stream.read_u8().await.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
            assert!(transport.try_next_event().is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_reset_during_confirm_requires_a_fresh_exchange() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let (identity, local) = watch::channel(fixture::head(1, 0));
        let mut transport = PeerTransport::start(listener, local, &[peer], false).unwrap();
        timeout(WAIT, async {
            let mut old = TcpStream::connect(addr).await.unwrap();
            let mut remote = fixture::head(0, 1);
            hello::write(&mut old, &Hello::Hello(remote.clone()))
                .await
                .unwrap();
            assert!(matches!(
                hello::read(&mut old).await.unwrap(),
                Hello::Welcome { .. }
            ));
            identity.send_modify(|head| head.lineage = Some([7; 16]));
            transport.reset_links();
            assert_eq!(
                old.read_u8().await.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
            assert!(transport.try_next_event().is_none());
            let mut stream = TcpStream::connect(addr).await.unwrap();
            remote.link.as_mut().unwrap().dial += 1;
            hello::write(&mut stream, &Hello::Hello(remote.clone()))
                .await
                .unwrap();
            let Hello::Welcome { head, .. } = hello::read(&mut stream).await.unwrap() else {
                panic!("expected Welcome");
            };
            assert_eq!((head.lineage, head.link.unwrap().dial), (Some([7; 16]), 2));
            hello::write(&mut stream, &Hello::Confirm).await.unwrap();
            let Some(PeerEvent::LinkUp { link, .. }) = transport.next_event().await else {
                panic!("expected LinkUp");
            };
            assert_eq!((link.generation(), link.head()), (1, &remote));
        })
        .await
        .unwrap();
    }

    /// a hello that names a member counts only when it comes from its address, and none counts while the
    /// link of that member is up
    #[tokio::test]
    async fn a_stranger_refuses_nothing() {
        for (at, from, expected) in [
            ("127.0.0.1:1", 0, vec![(0, "cluster")]),
            ("localhost:1", 0, vec![(0, "cluster")]),
            ("127.0.0.2:1", 0, vec![]),
            ("127.0.0.1:1", 7, vec![]),
        ] {
            let (logs, _capture) = capture_log();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let peer = Peer {
                id: 0,
                addr: at.into(),
            };
            let mut transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
            let wrong = async |dial| {
                let mut head = fixture::head(from, 1);
                head.cluster_name = "private".into();
                head.link.as_mut().unwrap().dial = dial;
                let mut stream = TcpStream::connect(addr).await.unwrap();
                let hello = Hello::Hello(head);
                hello::write(&mut stream, &hello).await.unwrap();
                let Hello::Refused { reason, .. } = hello::read(&mut stream).await.unwrap() else {
                    panic!("expected Refused");
                };
                // the handler drops the stream after it has counted the refusal or left it out.
                // a second refusal can have no line under the rate limit
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
                reason
            };
            timeout(WAIT, async {
                let mut dial = 1;
                let mut reason = wrong(dial).await;
                // the first exchange can race the initial hostname lookup.
                while at == "localhost:1" && transport.refused().is_empty() {
                    sleep(Duration::from_millis(10)).await;
                    dial += 1;
                    reason = wrong(dial).await;
                }
                assert_eq!(reason, if from == 0 { "cluster" } else { "unknown_id" });
                let log = std::fs::read_to_string(logs.path()).unwrap();
                assert!(log.contains(&format!("\"reason\":\"{reason}\"")));
                assert_eq!(transport.refused(), expected, "{at} {from}");
                if from != 0 {
                    return;
                }
                let mut stream = TcpStream::connect(addr).await.unwrap();
                handshake(&mut stream, dial + 1).await;
                let Some(PeerEvent::LinkUp { link: _link, .. }) = transport.next_event().await
                else {
                    panic!("missing link-up event");
                };
                assert_eq!(transport.refused(), []);
                assert_eq!(wrong(dial + 2).await, "cluster");
                assert_eq!(transport.refused(), []);
            })
            .await
            .unwrap();
        }
    }

    /// the newest attempt decides, and a refusal ages from the end of its exchange
    #[tokio::test]
    async fn an_old_refusal_does_not_come_back() {
        let (refusals, _told) = Refusals::new(Default::default());
        tokio::time::pause();
        let ended = Instant::now();
        refusals.set(0, 2, None);
        refusals.set(0, 1, Some(("cluster", ended)));
        assert_eq!(refusals.current(), []);
        tokio::time::advance(REFUSAL_LASTS - Duration::from_secs(1)).await;
        refusals.set(0, 3, Some(("cluster", ended)));
        assert_eq!(refusals.current(), [(0, "cluster")]);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(refusals.current(), []);
    }

    /// another connection has the place of the link, which leaves no pair without one
    #[tokio::test]
    async fn a_second_connection_refuses_nothing() {
        let (logs, _capture) = capture_log();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: "127.0.0.1:1".into(),
        };
        let transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
        let hello = async || {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let hello = Hello::Hello(fixture::head(0, 1));
            hello::write(&mut stream, &hello).await.unwrap();
            let reply = hello::read(&mut stream).await.unwrap();
            (stream, reply)
        };
        timeout(WAIT, async {
            // welcomed and not confirmed, so it holds the place
            let (_first, reply) = hello().await;
            assert!(matches!(reply, Hello::Welcome { .. }), "{reply:?}");
            let (_second, reply) = hello().await;
            assert!(matches!(reply, Hello::Refused { .. }), "{reply:?}");
            // the line comes after the refusal is counted or not
            while !std::fs::read_to_string(logs.path())
                .unwrap()
                .contains("\"reason\":\"have_link\"")
            {
                sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(transport.refused(), []);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_later_replacement_rechecks_the_socket_ahead_of_it() {
        let stamp = |dial| hello::Link {
            run: 42,
            dial,
            votes: 0,
        };
        let route = AcceptPeer {
            faults: watch::Sender::new(Fault {
                remote: Some(stamp(1)),
                ..Fault::default()
            }),
            serial: Default::default(),
        };
        let first = route.serial.clone().lock_owned().await;
        let (mut second, mut third) = (
            pin!(route.lock(stamp(2), false, false)),
            pin!(route.lock(stamp(3), false, false)),
        );
        let pending = |poll: Poll<_>| assert!(poll.is_pending());
        pending(std::future::poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await);
        pending(std::future::poll_fn(|cx| Poll::Ready(third.as_mut().poll(cx))).await);
        assert_eq!(route.faults.borrow().generation, 1);
        drop(first);
        let second = second.await.unwrap();
        route
            .faults
            .send_modify(|fault| fault.remote = Some(stamp(2)));
        pending(std::future::poll_fn(|cx| Poll::Ready(third.as_mut().poll(cx))).await);
        assert_eq!(route.faults.borrow().generation, 2);
        drop(second);
        timeout(WAIT, third).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_higher_dial_replaces_a_silent_link_and_the_old_dial_has_no_vote() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
        let head = fixture::head(0, 1);
        let dial = async |run_delta, dial, votes, profile| {
            let mut remote = head.clone();
            remote.profile = profile;
            let stamp = remote.link.as_mut().unwrap();
            stamp.run += run_delta;
            stamp.dial = dial;
            stamp.votes = votes;
            let mut socket = TcpStream::connect(addr).await.unwrap();
            hello::write(&mut socket, &Hello::Hello(remote))
                .await
                .unwrap();
            let reply = hello::read(&mut socket).await.unwrap();
            (socket, reply)
        };
        timeout(WAIT, async {
            let profile = || head.profile.clone();
            let (mut first, reply) = dial(0, 1, 5, profile()).await;
            assert!(matches!(reply, Hello::Welcome { .. }));
            hello::write(&mut first, &Hello::Confirm).await.unwrap();
            let Some(PeerEvent::LinkUp { link, .. }) = transport.next_event().await else {
                panic!("expected first LinkUp");
            };
            transport.heard_votes(0, head.uid, true, 9);
            let (_, wrong) = dial(0, 2, 9, "other".into()).await;
            assert!(matches!(wrong, Hello::Refused { reason, .. } if reason == "profile"));
            link.check_connected().unwrap();
            let (_, duplicate) = dial(1, 2, 0, profile()).await;
            assert!(matches!(duplicate, Hello::Refused { reason, .. } if reason == "duplicate_id"));

            let (mut second, reply) = dial(0, 2, 9, profile()).await;
            assert!(matches!(reply, Hello::Welcome { .. }));
            assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
            assert!(transport.retired(0, link.generation()));
            hello::write(&mut second, &Hello::Confirm).await.unwrap();
            assert!(matches!(
                transport.next_event().await,
                Some(PeerEvent::LinkDown { .. })
            ));
            assert!(matches!(
                transport.next_event().await,
                Some(PeerEvent::LinkUp { .. })
            ));
            // leave a handle installed until this socket ends
            drop(second);
            assert!(matches!(
                transport.next_event().await,
                Some(PeerEvent::LinkDown { .. })
            ));

            let (_, stale) = dial(0, 2, 0, "other".into()).await;
            assert!(matches!(stale, Hello::Refused { reason, .. } if reason == "have_link"));
            let (_, old_copy) = dial(1, 1, 8, profile()).await;
            let Hello::Refused { reason, facts, .. } = old_copy else {
                panic!("expected refusal for an old WAL");
            };
            assert_eq!(reason, "rolled_back");
            assert_eq!(
                facts,
                hello::Facts::RolledBack(Some(Why::Votes { had: 8, seen: 9 }))
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_held_check_has_no_votes_and_leaves_the_link_open() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = Peer {
            id: 0,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(listener, local(1), &[peer], false).unwrap();
        timeout(WAIT, async {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            handshake(&mut socket, 1).await;
            let Some(PeerEvent::LinkUp { link, .. }) = transport.next_event().await else {
                panic!("expected LinkUp");
            };
            let check = Hello::Hello(Head {
                channel: hello::CHECK.into(),
                link: None,
                ..link.head().clone()
            });
            let mut probe = TcpStream::connect(addr).await.unwrap();
            transport.heard_votes(0, link.head().uid, true, 100);
            hello::write(&mut probe, &check).await.unwrap();
            let Hello::Welcome { head, .. } = hello::read(&mut probe).await.unwrap() else {
                panic!("expected check Welcome");
            };
            assert_eq!((head.channel.as_str(), head.link), (hello::CHECK, None));
            assert_eq!(probe.read(&mut [0]).await.unwrap(), 0);
            socket.write_all(&[0, 0, 0, 1, 7]).await.unwrap();
            assert!(matches!(
                transport.next_event().await,
                Some(PeerEvent::Frame { .. })
            ));
            assert!(transport.take_refusal().is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_refusal_ends_when_no_other_one_follows() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = PeerTransport::start(listener, local(1), &[], false).unwrap();
        tokio::time::pause();
        transport.refuses(0, "cluster");
        tokio::time::advance(REFUSAL_LASTS - Duration::from_millis(1)).await;
        assert_eq!(transport.refused(), [(0, "cluster")]);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(transport.refused(), []);
    }

    fn assert_failed_without_refusal(logs: &tempfile::NamedTempFile) {
        let lines = std::fs::read_to_string(logs.path()).unwrap();
        assert!(!lines.contains("\"event\":\"peer_refused\""), "{lines}");
        assert!(
            lines
                .lines()
                .any(|line| line.contains("\"level\":\"DEBUG\"")
                    && line.contains("peer handshake failed")),
            "{lines}"
        );
    }

    #[tokio::test]
    async fn an_unanswered_hello_is_not_a_refusal() {
        let remote = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = Peer {
            id: 1,
            addr: remote.local_addr().unwrap().to_string(),
        };
        let (logs, _capture) = capture_log();
        let mut transport = PeerTransport::start(listener, local(0), &[peer], false).unwrap();
        let (mut stream, _) = timeout(WAIT, remote.accept()).await.unwrap().unwrap();
        assert!(matches!(
            hello::read(&mut stream).await.unwrap(),
            Hello::Hello(_)
        ));
        assert_eq!(
            timeout(WAIT, stream.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(transport.try_next_event().is_none());
        assert_failed_without_refusal(&logs);
    }

    #[tokio::test]
    async fn an_incoming_probe_is_not_a_refusal() {
        let (logs, _capture) = capture_log();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut transport = PeerTransport::start(listener, local(1), &[], false).unwrap();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.shutdown().await.unwrap();
        assert_eq!(
            timeout(WAIT, stream.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(transport.try_next_event().is_none());
        assert_failed_without_refusal(&logs);
    }

    #[test]
    fn admission_evicts_only_the_oldest_handshake_of_the_same_source() {
        let mut places = VecDeque::new();
        let failures = HandshakeFailures::default();
        let ip = |group: u16, host: u16| {
            source(std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, group, 0, 0, 0, host).into())
        };
        for n in 0..64 {
            let key = ip(n % 8, n);
            let known = n % 8 < 2;
            assert!(make_room(&mut places, key, known, &failures));
            places.push_back(Place {
                source: key,
                known,
                exchange: Box::pin(n),
            });
        }
        assert!(!make_room(&mut places, ip(9, 0), true, &failures));
        assert!(make_room(&mut places, ip(2, 81), false, &failures));
        let kept: Vec<_> = places.iter().map(|place| *place.exchange).collect();
        assert_eq!(kept, (0..64).filter(|&n| n != 2).collect::<Vec<_>>());
        assert_eq!(failures.limit.get(), 2);
    }

    #[test]
    fn a_full_prefix_loses_its_oldest_unknown_handshake_first() {
        let ip = source("2001:db8::1".parse().unwrap());
        let incoming = source("2001:db8::2".parse().unwrap());
        let failures = HandshakeFailures::default();
        let full = |all_known: bool| {
            (0..HANDSHAKES_PER_SOURCE)
                .map(|n| Place {
                    source: ip,
                    known: all_known || n == 0,
                    exchange: Box::pin(n),
                })
                .collect::<VecDeque<_>>()
        };
        let mut places = full(true);
        assert!(!make_room(&mut places, incoming, false, &failures));
        for known in [false, true] {
            let mut mixed = full(false);
            assert!(make_room(&mut mixed, incoming, known, &failures));
            assert_eq!((*mixed[0].exchange, *mixed[1].exchange), (0, 2));
        }
        assert!(make_room(&mut places, incoming, true, &failures));
        assert_eq!(*places[0].exchange, 1);
    }

    #[tokio::test]
    async fn a_configured_peer_can_use_a_reserved_place() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = members::Directory::default();
        routes.lock().configure_for_test(0);
        let (events, mut received) = mpsc::channel(EVENT_CAPACITY);
        let failures = Arc::new(HandshakeFailures::default());
        let admission = Admission {
            known: watch::channel(BTreeMap::from([(0, vec![addr.ip()])])).1,
            settings: LinkSettings::default(),
            failures: failures.clone(),
        };
        let server = async {
            let mut n = 0;
            // use synthetic source addresses so the test needs no loopback aliases.
            let address = |from: SocketAddr| {
                let ip = if n <= 48 {
                    std::net::Ipv4Addr::new(192, 0, 2, 1 + n / 8).into()
                } else {
                    from.ip()
                };
                n += 1;
                ip
            };
            accept_links(
                listener,
                address,
                local(1),
                routes,
                events,
                Arc::new(Refusals::new(failures.clone()).0),
                admission,
            )
            .await;
        };
        let clients = async {
            let mut ordinary = Vec::new();
            for _ in 0..48 {
                ordinary.push(TcpStream::connect(addr).await.unwrap());
            }
            let mut extra = TcpStream::connect(addr).await.unwrap();
            assert_eq!(extra.read(&mut [0]).await.unwrap(), 0);
            let mut peer = TcpStream::connect(addr).await.unwrap();
            handshake(&mut peer, 1).await;
            assert!(matches!(
                received.recv().await,
                Some(PeerEvent::LinkUp { peer: 0, .. })
            ));
            assert_eq!(failures.limit.get(), 1);
            assert_eq!(failures.timeout.get(), 0);
            for stream in ordinary {
                assert_eq!(
                    stream.try_read(&mut [0]).unwrap_err().kind(),
                    io::ErrorKind::WouldBlock
                );
            }
        };
        tokio::select! {
            () = server => panic!("listener ended"),
            result = timeout(WAIT, clients) => result.unwrap(),
        }
    }

    // use the listener's actual pending queue and a virtual clock. no socket load on the host.
    #[tokio::test(start_paused = true)]
    async fn a_delayed_peer_keeps_its_place_through_a_second_of_silent_arrivals() {
        let (mut old_peer, old) = pair().await;
        let (mut new_peer, new) = pair().await;
        let (_keep, faults) = watch::channel(Fault::default());
        let (events, mut queue) = mpsc::channel(8);
        let start = Instant::now();
        let open = |stream, peer| {
            let (events, faults) = (events.clone(), faults.clone());
            async move {
                run_link(
                    tls::plain(stream, start),
                    start,
                    (attempt(1, peer), fixture::head(peer, 1)),
                    0,
                    faults,
                    &events,
                    (LinkSettings::default(), None),
                )
                .await
            }
        };
        let mut links = JoinSet::new();
        links.spawn(open(old, 2));
        let first = queue.recv().await.unwrap();
        assert!(matches!(first, PeerEvent::LinkUp { peer: 2, .. }));
        let mut places = VecDeque::new();
        let failures = HandshakeFailures::default();
        let admit = |places: &mut VecDeque<_>, host, socket: Option<TcpStream>| {
            let known = socket.is_some();
            let source = IpAddr::from([192, 0, 2, host]);
            assert!(make_room(places, source, known, &failures));
            places.push_back(Place {
                source,
                known,
                exchange: Box::pin(async move {
                    let Some(mut socket) = socket else {
                        return std::future::pending().await;
                    };
                    sleep_until(start + Duration::from_millis(80)).await;
                    assert!(matches!(
                        hello::read(&mut socket).await.unwrap(),
                        Hello::Hello(_)
                    ));
                    welcome(&mut socket, &fixture::head(1, 0), &fixture::head(0, 1))
                        .await
                        .ok()
                        .unwrap();
                    socket
                }),
            });
        };
        admit(&mut places, 1, Some(new));
        let client = tokio::spawn(async move {
            handshake(&mut new_peer, 1).await;
            new_peer
        });
        for n in 1..=270 {
            let next = start + Duration::from_secs(1) * n / 270;
            tokio::select! {
                biased;
                socket = next_exchange(&mut places) => {
                    assert_eq!(links.len(), 1);
                    assert!(!places.iter().any(|p| p.known));
                    links.spawn(open(socket, 0));
                    sleep_until(next).await;
                }
                () = sleep_until(next) => {}
            }
            admit(&mut places, 2, None);
        }
        assert_eq!(
            (places.len(), links.len(), failures.limit.get()),
            (8, 2, 262)
        );
        let second = queue.recv().await.unwrap();
        assert!(matches!(second, PeerEvent::LinkUp { peer: 0, .. }));
        let mut new_peer = client.await.unwrap();
        for (id, stream) in [(2, &mut old_peer), (0, &mut new_peer)] {
            stream.write_all(&[0, 0, 0, 1, 7]).await.unwrap();
            assert!(
                matches!(queue.recv().await, Some(PeerEvent::Frame { peer, .. }) if peer == id)
            );
        }
    }

    #[tokio::test]
    async fn a_late_hello_does_not_restart_the_deadline_for_confirm() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = members::Directory::default();
        routes.lock().configure_for_test(0);
        let (events, mut received) = mpsc::channel(EVENT_CAPACITY);
        let failures = Arc::new(HandshakeFailures::default());
        let admission = Admission {
            known: watch::channel(BTreeMap::from([(0, vec![addr.ip()])])).1,
            settings: LinkSettings::default(),
            failures: failures.clone(),
        };
        // the listener asks for the address once it has set the deadline of the connection
        let (taken, mut begins) = mpsc::unbounded_channel();
        let address = move |from: SocketAddr| {
            taken.send(()).unwrap();
            from.ip()
        };
        let server = accept_links(
            listener,
            address,
            local(1),
            routes,
            events,
            Arc::new(Refusals::new(failures.clone()).0),
            admission,
        );
        let bytes = hello::encode(&Hello::Hello(fixture::head(0, 1))).unwrap();
        // the partial magic and the wait for confirm share the same three seconds. on a clock that stands still a
        // host that is slow takes nothing of them, and a deadline that began again shows as a wait for a timer
        let client = async {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(&MAGIC[..1]).await.unwrap();
            begins.recv().await.unwrap();
            tokio::time::advance(Duration::from_secs(2)).await;
            stream.write_all(&bytes[1..]).await.unwrap();
            assert!(matches!(
                hello::read(&mut stream).await.unwrap(),
                Hello::Welcome { .. }
            ));
            tokio::time::advance(Duration::from_millis(1100)).await;
            assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        };
        crate::testing::without_timers(async {
            tokio::select! {
                () = server => panic!("the listener ended"),
                () = client => {}
            }
        })
        .await;
        assert_eq!(failures.timeout.get(), 1);
        assert!(received.try_recv().is_err());
    }

    #[tokio::test]
    async fn bytes_of_a_partial_frame_keep_the_link_open_until_silence() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let settings = LinkSettings {
            consensus_frames: false,
            silence: Duration::from_secs(3),
            tls: None,
        };
        let mut transport = PeerTransport::open(
            Some(listener),
            local(1),
            &[Peer {
                id: 0,
                addr: addr.to_string(),
            }],
            false,
            settings.clone(),
            Default::default(),
        )
        .unwrap();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        peer.set_nodelay(true).unwrap();
        timeout(WAIT, handshake(&mut peer, 1)).await.unwrap();
        let Some(PeerEvent::LinkUp { link: _link, .. }) =
            timeout(WAIT, transport.next_event()).await.unwrap()
        else {
            panic!("missing link");
        };
        peer.write_u32(4).await.unwrap();
        for byte in b"slow" {
            sleep(settings.silence / 3).await;
            peer.write_u8(*byte).await.unwrap();
        }
        let frame = timeout(WAIT, transport.next_event()).await.unwrap();
        assert!(matches!(frame, Some(PeerEvent::Frame { payload, .. }) if &payload[..] == b"slow"));
        let then = Instant::now();
        peer.write_u8(0).await.unwrap();
        assert!(matches!(
            timeout(WAIT, transport.next_event()).await.unwrap(),
            Some(PeerEvent::LinkDown { .. })
        ));
        assert!(then.elapsed() >= settings.silence);
    }

    #[tokio::test]
    async fn a_silent_peer_releases_its_handshake_place() {
        let (logs, _capture) = capture_log();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _transport = PeerTransport::start(listener, local(1), &[], false).unwrap();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        assert_eq!(
            timeout(WAIT, stream.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_failed_without_refusal(&logs);
    }

    #[tokio::test]
    async fn a_complete_undecodable_hello_is_refused() {
        let (logs, _capture) = capture_log();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut transport = PeerTransport::start(listener, local(1), &[], false).unwrap();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"VRP8\x00\x01\xff").await.unwrap();
        let Hello::Refused { reason, .. } = hello::read(&mut stream).await.unwrap() else {
            panic!("expected a refusal of the malformed body");
        };
        assert_eq!(reason, "protocol");
        assert!(transport.try_next_event().is_none());
        let lines = std::fs::read_to_string(logs.path()).unwrap();
        assert!(
            lines.contains("\"event\":\"peer_refused\"") && lines.contains("undecodable"),
            "{lines}"
        );
    }

    #[tokio::test]
    async fn eof_before_welcome_reports_the_protocol_but_a_reset_does_not() {
        for reset in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut stream = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut other, _) = listener.accept().await.unwrap();
            let remote = async move {
                assert!(matches!(
                    hello::read(&mut other).await.unwrap(),
                    Hello::Hello(_)
                ));
                if reset {
                    rustix::net::sockopt::set_socket_linger(&other, Some(Duration::ZERO)).unwrap();
                }
            };
            let head = local(0);
            let mut serial = PeerSerial::default();
            let (refusals, _told) = Refusals::new(Default::default());
            let (result, ()) =
                tokio::join!(dial(&mut stream, 1, &head, &mut serial, &refusals), remote);
            match (reset, result) {
                (false, Err(HandshakeError::Refused("protocol", detail))) => {
                    assert_eq!(detail, NO_ANSWER)
                }
                (true, Err(HandshakeError::Io(error))) => {
                    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset)
                }
                _ => panic!("unexpected result of close with reset={reset}"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_proved_peer_gets_one_warning_per_reason_each_minute() {
        let (logs, _capture) = capture_log();
        let failures = HandshakeFailures::default();
        let start = Instant::now();
        for (at, reason) in [(0, "cluster"), (1, "level"), (11, "cluster"), (61, "level")] {
            sleep_until(start + Duration::from_secs(at)).await;
            HandshakeError::Refused(reason, "detail".into()).log(&failures, Some(1), true);
        }
        let text = std::fs::read_to_string(logs.path()).unwrap();
        assert_eq!(text.matches("\"reason\":\"cluster\"").count(), 1, "{text}");
        assert_eq!(text.matches("\"reason\":\"level\"").count(), 2, "{text}");
    }

    #[tokio::test(start_paused = true)]
    async fn unproved_handshakes_share_one_line_even_for_different_ids_and_reasons() {
        let (logs, _capture) = capture_log();
        let log = HandshakeFailures::default();
        let refuse = |peer, proved, reason| {
            HandshakeError::Refused(reason, "detail".into()).log(&log, Some(peer), proved);
        };
        refuse(1, false, "cluster");
        refuse(2, false, "profile");
        HandshakeError::Io(io::ErrorKind::TimedOut.into()).log(&log, None, false);
        refuse(1, true, "protocol");
        refuse(2, true, "cluster");
        sleep(Duration::from_secs(10)).await;
        refuse(2, false, "members");
        let text = std::fs::read_to_string(logs.path()).unwrap();
        assert_eq!(text.lines().count(), 4, "{text}");
        assert!(!text.contains("profile"));
        assert!(
            text.lines().last().unwrap().contains("\"suppressed\":2"),
            "{text}"
        );
    }

    /// dialing a peer that acknowledges with the identifier of the previous protocol: the dialer
    /// checks the echoed identifier itself, closes the connection and reports no link
    #[tokio::test]
    async fn refuses_an_older_acceptor_before_any_frame() {
        let (logs, _capture) = capture_log();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let dialer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = Peer {
            id: 1,
            addr: addr.to_string(),
        };
        let mut transport = PeerTransport::start(dialer, local(0), &[peer], false).unwrap();
        let (mut stream, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
        assert!(matches!(
            hello::read(&mut stream).await.unwrap(),
            Hello::Hello(_)
        ));
        stream.write_all(b"VRP7\x01").await.unwrap();
        let mut rest = Vec::new();
        // the old acknowledgement has an unread byte after its magic
        if let Err(error) = timeout(WAIT, stream.read_to_end(&mut rest)).await.unwrap() {
            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        }
        assert!(rest.is_empty(), "dialer sent frames to an older acceptor");
        assert!(
            timeout(Duration::from_millis(200), transport.next_event())
                .await
                .is_err(),
            "older acceptor reached the core"
        );
        assert_protocol_refusal(&logs);
    }
}
