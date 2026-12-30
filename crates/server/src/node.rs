use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval};
use valkeyraft_backend::BACKEND_BULK_LEN;
use valkeyraft_core::peers::{Life, Refusal};
use valkeyraft_core::startup::Startup;
use valkeyraft_core::{Core, Heartbeat, Msg, Output, RejectReason, own_witness, value_bytes_of};
use valkeyraft_proto::{EntryId, EntryKind, Mode, NodeId, Slot, Value};

use crate::api::{
    Applied, AppliedReplies, BlockRequest, CoreLog, Delivery, ENDED, FENCED, LEAVING, LOADING,
    LOG_FULL, NOT_PROPOSED, REMOVED, Reply, Request, Sent, StoreEvent, StoreRequest,
};
use crate::auth::Acl;
use crate::clock;
use crate::config::{Config, Peer};
use crate::drain::{Own, State};
use crate::failpoints::{Failpoint, Failpoints};
use crate::hello::{self, Head};
use crate::pinned::Boundary;
use crate::proposal::{self, ReplyPlan};
use crate::rollout::Beat;
use crate::status::{NotBorn, Queue, Stand, Status, Teller};
use crate::transport::{Arrival, MAX_FRAME_LEN, PeerEvent, PeerLink, PeerTransport};
use crate::wal::{MAX_RECORD_LEN, Wal};

mod admin;
mod arbiter;
mod blocking;
mod change;
mod cut;
mod donor;
mod drain;
mod fetch;
mod install;
mod lives;
mod order;
mod reap;
pub(crate) mod wal;

use cut::{Answer, Cut};
use fetch::Fetch;
use install::Install;

pub(crate) use admin::error_reply;
pub(crate) use wal::FORMAT as WAL_FORMAT;

const OK: Bytes = Bytes::from_static(b"+OK\r\n");
pub(crate) const REPLY_LOST: Bytes =
    Bytes::from_static(b"-CLUSTERDOWN ValkeyRaft write result unavailable\r\n");
// reserve space for message or WAL tags, slot bounds and ballot metadata around one entry
const FRAMING_RESERVE: usize = 256;
// a single persisted argument fits inside the WAL record even when replaying an older entry
const _: () = assert!(MAX_RECORD_LEN <= BACKEND_BULK_LEN);
pub(crate) const MAX_ENTRY_LEN: usize = if MAX_FRAME_LEN < MAX_RECORD_LEN {
    MAX_FRAME_LEN - FRAMING_RESERVE
} else {
    MAX_RECORD_LEN - FRAMING_RESERVE
};
const LATENCY_SAMPLES: usize = 1024;
// bound work per source so a busy queue cannot postpone a sync or timer indefinitely
const BATCH_ROUNDS: usize = 64;
const GATHER_BYTES: usize = 4 * 1024 * 1024;
const GATHER_TIME: Duration = Duration::from_millis(2);
// learned records need no sync of their own; bound how long they stay unsynced when no
// vote record syncs them first
const LEARNED_SYNC_AGE: Duration = Duration::from_secs(1);
/// a reason that lasts is told once in this time
const TOLD_AGAIN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug)]
enum ClockRefusal {
    Behind,
    Ahead,
}

struct Pending {
    reply: Option<Reply>,
    applied: Option<Applied>,
    plan: ReplyPlan,
    /// to be set with an early +OK; None: the reply waits for the apply
    early: Option<Arc<AtomicBool>>,
    retry_eval: Option<Arc<AtomicBool>>,
    full: bool,
    resp3: bool,
    boundary: Option<Boundary>,
    registration: Option<Arc<crate::pinned::Registration>>,
    proposed_at: Option<Instant>,
    write_started: Option<(Mode, Instant)>,
    /// where it stands now, from its last proposal
    slot: Option<Slot>,
    chosen: bool,
    /// the slot and the backend replies, rendered when the reply is released
    local_reply: Option<(Slot, AppliedReplies)>,
    /// wal syncs issued before this write was submitted
    syncs_at: u64,
    /// its self-accept, and its Chosen or Deliver, waited for a batch sync
    accept_held: bool,
    decision_held: bool,
    /// the waiter of an ordered pop (B2): not proposed is not an unknown outcome
    pop: Option<u64>,
}

struct PopStart {
    waiter: u64,
    deadline: Option<Instant>,
    start: oneshot::Sender<()>,
}

impl Pending {
    fn observe_reply(&mut self, status: &Status) {
        if self.slot.is_some()
            && let Some((mode, started)) = self.write_started.take()
        {
            status.writes[mode as usize].observe(started.elapsed());
        }
    }

    fn rejected(mut self, response: Bytes, status: &Status) {
        if let Some(retry) = &self.retry_eval {
            retry.store(false, Ordering::Relaxed);
        }
        // an async client that already received +OK must close if it cannot confirm application
        if let Some(reply) = self.reply.take() {
            self.observe_reply(status);
            complete(reply, self.applied, response);
        }
    }
}

/// whether the node admits sign-ins (AUTH, HELLO AUTH, the nopass automatic sign-in) after
/// its first readiness. lost with the quorum and on entry to recovery: the local ACL may then fall
/// behind the decided log. regained once the applied prefix reaches a target that a8's witness and
/// slot rules fix from heartbeats sent after the target was created, frozen so that continuing
/// traffic cannot keep moving it; a second loss of the quorum drops the target. a heartbeat counts
/// only from a peer connection opened after the target was created (review 3 M-1): the node
/// reopens every peer link when it creates the target, so heartbeats a partition or a stall kept
/// in a surviving connection never count
#[derive(Default)]
struct SignIn {
    ready: bool,
    target: Option<Startup>,
    /// per peer, the transport generation from which its heartbeats count for the target
    links: BTreeMap<NodeId, u64>,
    /// the frozen target was logged
    fixed: bool,
}

impl SignIn {
    /// whether readiness was lost (not only a target dropped)
    fn lose(&mut self, applied: Option<Slot>, why: &str) -> bool {
        let was_ready = self.ready;
        if was_ready {
            tracing::info!(?applied, "sign-in not ready: {why}");
        } else if self.target.is_some() {
            tracing::info!(?applied, "sign-in target dropped: {why}");
        }
        *self = SignIn::default();
        was_ready
    }

    /// whether sign-ins are refused and no target is collected: the caller reopens the peer links
    /// and starts one (begin)
    fn idle(&self) -> bool {
        !self.ready && self.target.is_none()
    }

    /// starts collecting a target, from heartbeats on the links of these transport generations
    fn begin(&mut self, target: Startup, links: BTreeMap<NodeId, u64>) {
        self.target = Some(target);
        self.links = links;
    }

    /// with a quorum: collects fresh witness heartbeats (heartbeat) into the target while sign-ins
    /// are not admitted, and admits them once every slot below the frozen target is applied
    fn refresh(
        &mut self,
        witness: Option<Slot>,
        backend_online: bool,
        applied: Option<Slot>,
        backend_floor: Option<Slot>,
    ) {
        let Some(target) = self.target.as_mut() else {
            return;
        };
        target.own(witness);
        let Some(slot) = target.target() else {
            return;
        };
        if !self.fixed {
            self.fixed = true;
            tracing::info!(target = slot, ?applied, "sign-in target fixed");
        }
        if backend_online && target.reached(applied, backend_floor) {
            *self = SignIn {
                ready: true,
                ..SignIn::default()
            };
            tracing::info!(target = slot, ?applied, "sign-in target reached");
        }
    }

    /// a peer that no list named when the target was created had no link then, so its first one is new
    fn comes(&mut self, peer: NodeId, generation: u64) {
        if self.target.is_some() {
            self.links.entry(peer).or_insert(generation);
        }
    }

    /// a heartbeat read on a link of this transport generation
    fn heartbeat(
        &mut self,
        peer: NodeId,
        generation: u64,
        witness: bool,
        cursor: Slot,
        accepted: Option<Slot>,
    ) {
        if let Some(target) = self.target.as_mut()
            && self.links.get(&peer).is_some_and(|&g| generation >= g)
        {
            target.heartbeat(peer, witness, cursor, accepted);
        }
    }
}

const START_BATCH: usize = 256;

/// the store waits for this prefix before it reads later deliveries from its queue
struct StartLog {
    next: Slot,
    end: Slot,
    deliveries: Vec<Delivery>,
    reply: oneshot::Sender<Vec<Delivery>>,
}

pub(crate) struct Node {
    config: Config,
    acl: Arc<Acl>,
    start: Instant,
    core: Core,
    wal: Wal,
    journal: wal::Journal,
    pub(crate) transport: PeerTransport,
    pub(crate) head: watch::Sender<Head>,
    /// whom this node works with by its table, and where each of them answers: an empty text for not known
    pub(crate) peers: watch::Sender<Vec<Peer>>,
    /// how many lists the transport got
    revision: u64,
    /// why this node is not born, as last logged
    join_told: Option<(Instant, NotBorn)>,
    /// a peer that is not born has another wal in its list for this id, and names it
    bound: Option<(NodeId, u64)>,
    links: BTreeMap<NodeId, PeerLink>,
    /// links that the core refused in this batch. each peer hears why after the sync
    given_up: Vec<(PeerLink, Refusal)>,
    /// the wal of each peer that said what is kept here for it
    reports: BTreeMap<NodeId, u64>,
    /// the last heartbeat on the link of each peer. a new link takes it away: it can have the generation of
    /// the one before
    beats: BTreeMap<NodeId, Beat>,
    failpoints: Arc<Failpoints>,
    to_store: mpsc::UnboundedSender<StoreRequest>,
    pending: BTreeMap<EntryId, Pending>,
    /// what a stop waits for. `pending` forgets a write when its client leaves
    own: Own,
    startup: Startup,
    sign_in: SignIn,
    /// the node held its peer quorum at the last check after its first readiness
    quorum_held: bool,
    backend_online: bool,
    batch_fallback: bool,
    backend_loading: bool,
    backend_floor: Option<Slot>,
    /// the cursor that stands still below the marker of the backend, and since when: `Node::backend_ahead`
    stands: Option<(Slot, u64)>,
    ready_once: bool,
    /// a quorum of peers was heard while not ready, as last logged
    startup_quorum: bool,
    applied: Option<Slot>,
    incarnation: u64,
    sequence: u64,
    last_issued: u64,
    t_eff: u64,
    clock_samples: clock::Samples,
    proposed: u64,
    chosen: u64,
    latencies: VecDeque<u64>,
    reaps: reap::Reaps,
    /// when the log said last that every owner gives way
    all_give_way: Option<Instant>,
    /// ordered writes answered after their local apply, the wal syncs issued while each one was
    /// outstanding, and the batch syncs on its own path (its accept, its decision, its reply)
    replied_writes: u64,
    lost_apply_replies: u64,
    replied_write_syncs: u64,
    replied_write_held_syncs: u64,
    /// the last flushed batch waited for a sync
    held_by_sync: bool,
    outputs: Vec<Output>,
    /// the store has a start and takes slots. until then they stay in the core
    store_started: bool,
    batch_bytes: usize,
    blocking: blocking::Registry,
    /// the store waits until every delivered slot is in the log and synced
    log_syncs: Vec<oneshot::Sender<()>>,
    /// it asks for the log, and it has a start. both rest on records, so they wait for the end of the batch too
    looks: Vec<(Vec<Slot>, oneshot::Sender<CoreLog>)>,
    start_at: Option<(Slot, u64, oneshot::Sender<Vec<Delivery>>)>,
    start_log: Option<StartLog>,
    /// it wants the log cut: the record goes with those of the batch
    cut: Option<Cut>,
    /// the log begins there, and the segments below it go one by one
    is_cut: Option<Answer>,
    /// the store has emptied its backend for a base file of a peer, and the log is to begin there
    install: Option<Install>,
    last_cut: arbiter::LastCut,
    fetch: Fetch,
    status: Arc<Status>,
    delivered: Queue,
    teller: Teller,
    parting: Vec<lives::Parting>,
    /// the core has said so (`Output::Leaving`)
    leaving: bool,
    /// the removal of this node has ended its service
    removed: bool,
    /// the writes that it lost are counted, or an earlier life had them
    counted: bool,
    orders: Vec<change::Order>,
    probes: Arc<tokio::sync::Semaphore>,
}

#[cfg(test)]
pub(crate) async fn run(
    config: Config,
    clients: crate::api::Requests,
    to_store: mpsc::UnboundedSender<StoreRequest>,
    from_store: mpsc::UnboundedReceiver<StoreEvent>,
    failpoints: Arc<Failpoints>,
    acl: Arc<Acl>,
    status: Arc<Status>,
) -> Result<()> {
    let opened = wal::open(&config, &status)?;
    let node = Node::from_wal(config, to_store, failpoints, acl, status, opened, None);
    serve(node.await?, clients, from_store).await
}

pub(crate) async fn serve(
    mut node: Node,
    mut clients: crate::api::Requests,
    mut from_store: mpsc::UnboundedReceiver<StoreEvent>,
) -> Result<()> {
    let mut tick = interval(Duration::from_millis(
        node.config
            .heartbeat_ms
            .min(node.config.suspect_ms)
            .min(node.config.lease_ms)
            .min(50),
    ));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    node.publish();
    let mut controls = Vec::new();
    let mut times = TurnTimes::new(Duration::from_millis(node.config.suspect_ms) / 2);
    while node
        .take_turn(&mut tick, &mut clients, &mut from_store, &mut controls)
        .await?
    {
        node.publish();
        // before the node leaves, so that its last turn counts
        times.ends(&node.wal);
        if node.status.drain.state() >= State::Leaving {
            return node.leave(from_store).await;
        }
    }
    Ok(())
}

/// names each turn of the actor that ends late, also in a stop
struct TurnTimes {
    slow: Duration,
    /// the end of the last turn, and what the log had written and synced by then
    last: Option<(Instant, Duration, Duration, u64)>,
    told: crate::log::Rate,
}

impl TurnTimes {
    fn new(slow: Duration) -> Self {
        Self {
            slow,
            last: None,
            told: Default::default(),
        }
    }

    fn ends(&mut self, wal: &Wal) {
        let finished = Instant::now();
        let (sync_time, write_time, syncs) = (wal.sync_time(), wal.write_time(), wal.syncs());
        let Some((previous, previous_sync_time, previous_write_time, previous_syncs)) =
            self.last.replace((finished, sync_time, write_time, syncs))
        else {
            return;
        };
        let elapsed = finished - previous;
        if elapsed >= self.slow
            && let Some(suppressed) = self.told.allow(None)
        {
            tracing::warn!(
                suppressed,
                event = "slow_turn",
                elapsed_ms = elapsed.as_millis() as u64,
                sync_ms = (sync_time - previous_sync_time).as_millis() as u64,
                write_ms = (write_time - previous_write_time).as_millis() as u64,
                syncs = syncs - previous_syncs,
                "actor stalled: if sync_ms and write_ms together are close to elapsed_ms, check the disk; otherwise check CPU scheduling or a long actor step"
            );
        }
    }
}

impl Node {
    /// what has come, up to its sync and what may follow it. false: no client can come any more
    async fn take_turn(
        &mut self,
        tick: &mut Interval,
        clients: &mut crate::api::Requests,
        from_store: &mut mpsc::UnboundedReceiver<StoreEvent>,
        controls: &mut Vec<Sent>,
    ) -> Result<bool> {
        let started = Instant::now();
        // the peers alone can fill each turn, so the store and the clients have their look in each one too
        let (mut store_due, mut clients_due) = (true, true);
        tokio::select! {
            // a tick that is due comes first. each turn can last as long as a sync, and with a random choice
            // the heartbeats would wait for several
            biased;
            _ = tick.tick() => {
                self.tick();
                self.collect_outputs();
            }
            event = self.transport.next_event(), if !self.has_no_links() => {
                self.peer(event.context("peer transport stopped")?)?;
            }
            event = from_store.recv() => {
                store_due = false;
                self.store(event.context("backend worker stopped")?)?;
            }
            event = self.fetch.event() => self.fetched(event)?,
            _ = tokio::task::yield_now(), if self.blocking.busy() || !self.outputs.is_empty()
                || self.start_log.is_some() => {}
            sent = clients.take(), if self.blocking.backlog() < clients.max_capacity() => {
                let Some(sent) = sent else { return Ok(false) };
                clients_due = false;
                self.collect_request(sent, controls)?;
            }
        }
        for _ in 0..BATCH_ROUNDS {
            let mut progress = false;
            if self.gather_more(started)
                && let Some(event) = self.transport.try_next_event()
            {
                self.peer(event)?;
                progress = true;
            }
            if (std::mem::take(&mut store_due) || self.gather_more(started))
                && let Ok(event) = from_store.try_recv()
            {
                self.store(event)?;
                progress = true;
            }
            if (std::mem::take(&mut clients_due) || self.gather_more(started))
                && self.blocking.backlog() < clients.max_capacity()
                && let Ok(sent) = clients.try_take()
            {
                self.collect_request(sent, controls)?;
                progress = true;
            }
            if !progress {
                break;
            }
        }
        self.finish_pass(controls)?;
        Ok(true)
    }

    /// the transport was stopped
    fn has_no_links(&self) -> bool {
        self.status.ended.get().is_some() || self.status.safe_to_stop.load(Ordering::Acquire)
    }

    fn gather_more(&self, started: Instant) -> bool {
        // the first large input ends the batch
        self.batch_bytes < GATHER_BYTES && started.elapsed() < GATHER_TIME
    }

    fn finish_pass(&mut self, controls: &mut Vec<Sent>) -> Result<()> {
        self.report_applied();
        // a request brings several frames from each peer. what the rounds leave would wait for another sync,
        // and the heartbeats behind it
        for _ in 0..self.transport.waiting() {
            if self.batch_bytes >= GATHER_BYTES {
                break;
            }
            if let Some(event) = self.transport.try_next_event() {
                self.peer(event)?;
            }
        }
        // a reply whose entry is chosen and applied rests on no record of this batch
        self.finish_waiters(false);
        self.flush()?;
        self.end_orders();
        self.tell_removal();
        self.refresh_readiness();
        self.finish_waiters(self.held_by_sync);
        // the flush can have installed a base file, which ends the sessions
        for request in controls.drain(..).filter_map(Sent::counts) {
            self.client(request)?;
        }
        self.index_step()
    }

    /// the node of `config`: its WAL recovered into the core, its peer transport started. there is no store
    /// beside it, so it goes on as after the start of one at slot 0
    #[cfg(test)]
    async fn open(
        config: Config,
        to_store: mpsc::UnboundedSender<StoreRequest>,
        failpoints: Arc<Failpoints>,
        acl: Arc<Acl>,
        status: Arc<Status>,
    ) -> Result<Node> {
        let opened = wal::open(&config, &status)?;
        let mut node =
            Self::from_wal(config, to_store, failpoints, acl, status, opened, None).await?;
        let (log, given) = oneshot::channel();
        node.start_store(0, 0, log)?;
        while node.start_log.is_some() {
            node.copy_start()?;
        }
        let given = given.await?;
        if !given.is_empty() {
            node.send_store(StoreRequest::Apply(given))?;
        }
        Ok(node)
    }

    pub(crate) async fn from_wal(
        config: Config,
        to_store: mpsc::UnboundedSender<StoreRequest>,
        failpoints: Arc<Failpoints>,
        acl: Arc<Acl>,
        status: Arc<Status>,
        (mut wal, mut core, mut journal): wal::Opened,
        tls: Option<watch::Receiver<Arc<crate::tls::PeerTls>>>,
    ) -> Result<Node> {
        order::tell(config.order);
        let new_log = || Own::recovered(config.node_id, &[]);
        let own = journal.own.take().unwrap_or_else(new_log);
        let recovered = lives::settle(&mut core, &mut wal, &mut journal, &config, &failpoints)
            .context("sync what the recovery made")?;
        let identity = &journal.header;
        status.wal_sync.get_or_init(|| wal.sync_histogram());
        let incarnation = identity.incarnation;
        let last_issued = identity.last_issued;
        let startup = Startup::new(
            config.node_id,
            own_witness(core.cursor(), core.max_accepted(), core.fence()),
            core.table(),
        );
        let ended = core.stopped().cloned();
        let listener = if ended.is_none() {
            Some(
                TcpListener::bind(&config.peer_addr)
                    .await
                    .context("listen for peers on peer_addr")?,
            )
        } else {
            None
        };
        let mut head = Head {
            from: config.node_id,
            to: valkeyraft_proto::NO_NODE,
            cluster_name: config.cluster_name.clone(),
            channel: hello::LINK.into(),
            epoch: None,
            digest: None,
            role: if config.arbiter { "arbiter" } else { "member" }.into(),
            uid: identity.uid,
            joined: false,
            born: false,
            first: core.life().first,
            progress: hello::Progress::default(),
            link: Some(hello::Link {
                run: wal::random_u64()?,
                dial: 0,
                votes: identity.votes,
            }),
            lineage: None,
            profile: valkeyraft_backend::PROFILE.into(),
            min_level: *crate::LEVELS.start(),
            max_level: *crate::LEVELS.end(),
            active_level: 1,
            wal_level: 1,
            initial_users: acl.peer_initial_users.filter(|_| !config.arbiter),
            reap: hello::Reap {
                interval_ms: config.reap_interval_ms,
                batch: config.reap_batch.try_into()?,
            },
            build: env!("CARGO_PKG_VERSION").into(),
        };
        // the first dial can leave before the node is made
        lives::fill(&mut head, &journal, &core, None);
        let (head, heads) = watch::channel(head);
        let transport = PeerTransport::open(
            listener,
            heads,
            // `follow` brings them, and no hello passes before it
            &[],
            config.debug_faults,
            crate::transport::LinkSettings {
                tls,
                consensus_frames: true,
                silence: Duration::from_millis(config.lease_ms) * 2,
            },
            status.handshake_failures.clone(),
        )?;
        let mut node = Node {
            start: Instant::now(),
            core,
            wal,
            journal,
            transport,
            head,
            peers: watch::Sender::default(),
            revision: 0,
            join_told: None,
            bound: None,
            links: BTreeMap::new(),
            given_up: Vec::new(),
            reports: BTreeMap::new(),
            beats: BTreeMap::new(),
            failpoints,
            to_store,
            pending: BTreeMap::new(),
            own,
            startup,
            sign_in: SignIn::default(),
            quorum_held: false,
            backend_online: false,
            batch_fallback: false,
            backend_loading: false,
            backend_floor: None,
            stands: None,
            ready_once: false,
            startup_quorum: false,
            clock_samples: clock::Samples::default(),
            applied: None,
            incarnation,
            sequence: 0,
            last_issued,
            t_eff: 0,
            proposed: 0,
            chosen: 0,
            latencies: VecDeque::new(),
            reaps: reap::Reaps::default(),
            all_give_way: None,
            replied_writes: 0,
            lost_apply_replies: 0,
            replied_write_syncs: 0,
            replied_write_held_syncs: 0,
            held_by_sync: false,
            outputs: Vec::new(),
            store_started: false,
            batch_bytes: 0,
            blocking: blocking::Registry::default(),
            log_syncs: Vec::new(),
            looks: Vec::new(),
            start_at: None,
            start_log: None,
            cut: None,
            is_cut: None,
            last_cut: arbiter::LastCut::default(),
            install: None,
            fetch: Fetch::default(),
            status,
            delivered: Queue::default(),
            teller: Teller::default(),
            parting: Vec::new(),
            leaving: false,
            removed: false,
            counted: false,
            orders: Vec::new(),
            probes: change::one_probe(),
            config,
            acl,
        };
        if let Some(first) = node.head.borrow().first {
            node.status.first.get_or_init(|| first);
        }
        let participants = node.core.participants();
        if ended.is_none() {
            node.config.check_table(&participants)?;
        }
        node.follow(&participants);
        if let Some(record) = ended {
            node.stop_voting(record);
        } else {
            node.take_outputs(recovered);
            node.counted = node.removed;
            node.collect_outputs();
            node.flush()?;
        }
        Ok(node)
    }

    /// review 1: an event of a connection the transport has retired (reset_links, isolate, a quorum loss) may
    /// still wait in the event queue. it is dropped before it changes a link, the core or the quorum, so a
    /// retired connection is never installed again and its frames never refresh a lease; a LinkDown removes
    /// only the link of its own connection
    fn live(&self, event: &PeerEvent) -> bool {
        let installed = |peer: &NodeId, generation: &u64| {
            self.links
                .get(peer)
                .is_some_and(|link| link.generation() == *generation)
        };
        match event {
            // `refused` judges it
            PeerEvent::Refused { .. } => true,
            PeerEvent::Transfer(transfer) => !self.has_left(transfer.peer),
            PeerEvent::LinkUp { peer, link } => !self.transport.retired(*peer, link.generation()),
            PeerEvent::Frame {
                peer, generation, ..
            }
            | PeerEvent::Decoded {
                peer, generation, ..
            } => installed(peer, generation) && !self.transport.retired(*peer, *generation),
            PeerEvent::LinkDown { peer, generation } => installed(peer, generation),
        }
    }

    fn peer(&mut self, event: PeerEvent) -> Result<()> {
        if self.status.ended.get().is_some() {
            return Ok(());
        }
        if let PeerEvent::Refused { peer, refusal } = event {
            // `flush` ends the log if the core does
            self.refused(peer, refusal);
            return Ok(());
        }
        let now = self.hear();
        if !self.live(&event) {
            return Ok(());
        }
        // a heartbeat in this batch may renew an expired lease. fence its pending
        // replies before the heartbeat can make those requests eligible again. the lease has to reach to the
        // time when the frame came, and not to this moment: the frame can have waited for this turn. the end
        // of a link renews nothing and proves no gap, and the heartbeats behind it can still show that
        // there was none. without them `lease_over` finds it
        if let PeerEvent::Frame { arrival, .. } | PeerEvent::Decoded { arrival, .. } = &event
            && self.ready_once
            && !self.core.has_quorum(millis(self.start, arrival.read))
        {
            self.answer_waiters(false, true);
            self.quorum_lost();
            if !self.live(&event) {
                return Ok(());
            }
        }
        match event {
            PeerEvent::Refused { .. } => unreachable!("handled before processing peer traffic"),
            PeerEvent::Transfer(transfer) => self.donate(transfer),
            PeerEvent::LinkUp { peer, link } => {
                // old or disconnected-link sends cannot be replayed into a new incarnation.
                // on_hello emits the retransmissions for this connection.
                self.outputs
                    .retain(|effect| !matches!(effect, Output::Send { to, .. } if *to == peer));
                // the table has named it since its hello
                if self.transport.other_role(&link) {
                    self.unlink(peer);
                    return Ok(());
                }
                match self.takes_life(now, peer, &link) {
                    Ok(()) => {
                        self.status.peer_build(peer, &link.head().build);
                        self.sign_in.comes(peer, link.generation());
                        self.links.insert(peer, link);
                        tracing::info!(event = "peer_up", peer, "peer link up");
                    }
                    // no fault, so nobody hears of it. the peer calls again, and after its addition it is a peer
                    Err(Refusal::UnknownId) => drop(self.links.remove(&peer)),
                    Err(refusal) => {
                        // one that it was to replace has ended
                        self.links.remove(&peer);
                        self.give_up(peer, link, refusal);
                    }
                }
            }
            PeerEvent::Frame {
                peer,
                generation,
                payload,
                arrival,
                ..
            } => {
                self.batch_bytes += payload.len();
                let Ok((msg, [])) = postcard::take_from_bytes::<Msg>(&payload) else {
                    crate::log::limited!(
                        warn,
                        Some(peer),
                        peer,
                        what = "undecodable",
                        "invalid peer frame; closing link"
                    );
                    self.unlink(peer);
                    return Ok(());
                };
                self.peer_message(now, arrival, peer, generation, msg);
            }
            PeerEvent::Decoded {
                peer,
                generation,
                bytes,
                message,
                arrival,
                ..
            } => {
                self.batch_bytes += bytes;
                self.peer_message(now, arrival, peer, generation, *message);
            }
            PeerEvent::LinkDown { peer, .. } => {
                tracing::info!(event = "peer_down", peer, "peer link down");
                self.unlink(peer);
                return Ok(());
            }
        }
        self.collect_outputs();
        Ok(())
    }

    fn tick(&mut self) {
        if self.status.ended.get().is_some() {
            return;
        }
        self.say_last_words();
        self.tell_queues();
        self.tell_newest_file();
        self.lacks_a_file();
        let now = self.hear();
        let removed_by = self.transport.take_removed();
        if removed_by
            .into_iter()
            .any(|peer| !self.has_left(peer) && self.core.may_judge(peer))
        {
            // it learns nothing more of its table, so it calls nobody. its ring can still need its votes
            self.core.on_removed(now);
            self.transport.stop_dialing();
        }
        self.core.tick_with_join(now, self.may_join());
        self.tell_join();
    }

    /// from S3 of a stop on this node writes no birth list and asks for no join. an answer that is under way counts
    /// whenever it comes: with the last one the join is whole, and the last sync covers it. the next start asks for
    /// what is left
    fn may_join(&self) -> bool {
        self.status.drain.state() < State::Settling
    }

    /// the join of this node starts again when a link ends
    fn unlink(&mut self, peer: NodeId) {
        self.links.remove(&peer);
        self.core.on_link_down(peer);
    }

    /// a3: how much room the core has on each link. what it gave out after the last flush, as a pop of
    /// `index_step`, is in no queue yet and counts too
    fn tell_queues(&mut self) {
        let mut peers: BTreeSet<_> = self.peers.borrow().iter().map(|peer| peer.id).collect();
        // a node that no table names yet has a link and stands in no list
        peers.extend(self.links.keys());
        for peer in peers {
            let queued = self.links.get(&peer).map_or(0, PeerLink::queued_bytes);
            let outputs = self.outputs.iter().map(|output| match output {
                Output::Send { to, msg, .. } if *to == peer => value_bytes_of(msg),
                _ => 0,
            });
            self.core.set_queued(peer, queued + outputs.sum::<usize>());
        }
    }

    fn collect_outputs(&mut self) {
        if self.status.ended.get().is_some() {
            return;
        }
        let outputs = self.core.drain();
        self.take_outputs(outputs);
    }

    fn take_outputs(&mut self, outputs: Vec<Output>) {
        for output in outputs {
            self.own.sees(&output);
            if let Output::ConfigChanged {
                current, pending, ..
            } = &output
            {
                self.judge_reports();
                // the jump of an arbiter ends here too, without `installs`: when `open_rings` skips that, its
                // target is at or below the new base. so it is reached, and nobody reads at an arbiter
                let targets = [Some(&mut self.startup), self.sign_in.target.as_mut()];
                for target in targets.into_iter().flatten() {
                    target.open_rings((current, pending.as_ref()));
                }
            }
            if let Output::Refused { peer, refusal } = output {
                // at once: a new link of the peer can come in the same batch
                if let Some(link) = self.links.remove(&peer) {
                    self.give_up(peer, link, refusal);
                }
            } else if let Output::ProposeRejected { id, reason } = output {
                // the core refused before proposing. retire it now, before the fence path
                // can report this request as a proposed write with an unknown outcome.
                self.reaps.refused(id);
                if let Some(pending) = self.pending.remove(&id) {
                    let pop = pending.pop;
                    pending.rejected(
                        Bytes::from_static(match reason {
                            RejectReason::Removed => REMOVED,
                            _ if pop.is_some() => NOT_PROPOSED,
                            RejectReason::Fenced if self.leaving => LEAVING,
                            RejectReason::Fenced | RejectReason::Arbiter => FENCED,
                            RejectReason::LogFull(_) => {
                                self.status.brake.refused.add(1);
                                LOG_FULL
                            }
                            RejectReason::Joining | RejectReason::Settling => LOADING,
                        }),
                        &self.status,
                    );
                }
            } else if let Output::OtherTable { peer, epoch } = output {
                tracing::error!(
                    event = "other_table",
                    peer,
                    epoch,
                    "the peer has another table of members of this epoch: one of the two nodes has a wrong list or a defect"
                );
                if let Some(link) = self.links.remove(&peer) {
                    self.give_up(peer, link, Refusal::OtherTable { epoch });
                }
            } else {
                match &output {
                    Output::Leaving => self.leaving = true,
                    Output::LeaveEnded => self.leave_ended(),
                    Output::ConfigDecided { id, verdict, .. } => self.decided(*id, verdict),
                    _ => {}
                }
                self.outputs.push(output);
            }
        }
        self.is_removed();
    }

    fn peer_message(
        &mut self,
        now: u64,
        arrival: Arrival,
        peer: NodeId,
        generation: u64,
        message: Msg,
    ) {
        if self.parts(peer) {
            return;
        }
        // the difference of two clocks takes the time when the frame was here. the lower bound of the lease
        // would make the clock of the peer look too fast, and the present time too slow
        let beat = match &message {
            Msg::Heartbeat(beat) => Some(beat.clone()),
            _ => None,
        };
        let linked = self.links.contains_key(&peer);
        let leaves = message == Msg::Leaving;
        if leaves {
            tracing::info!(event = "peer_down", peer, "the peer stops as planned");
            self.status.left(peer);
        } else if beat.is_none() {
            // a heartbeat names its wal, so it counts when the core has taken it
            self.status.heard(peer, arrival.came.into_std());
        }
        if let Msg::LeaveRefused { id, reason } = message {
            self.does_not_leave(peer, id, reason);
        }
        let came = millis(self.start, arrival.came);
        self.core.on_message_at(now, came, peer, message);
        if leaves {
            // the link ends here with it, so what its reader still tells is dropped as that of a retired one
            self.unlink(peer);
        }
        self.collect_outputs();
        // the core ends the link of a heartbeat from another wal than the one of the hello and of the table
        if let Some(beat) = beat
            && linked == self.links.contains_key(&peer)
        {
            self.take_beat(arrival, peer, generation, beat);
        }
    }

    fn take_beat(&mut self, arrival: Arrival, peer: NodeId, generation: u64, said: Heartbeat) {
        let Heartbeat {
            cursor,
            accepted,
            witness,
            ..
        } = said;
        self.status.heard(peer, arrival.came.into_std());
        self.transport
            .heard_votes(peer, said.uid, said.joined, said.votes);
        let beat = Beat {
            // as the lease counts it: a frame that waited for its turn is not fresh
            at: self.status.at(arrival.came.into_std()),
            ready: said.ready,
            hears_all: said.hears_all,
            joined: said.joined,
            born: said.born,
            durable: said.durable,
            fsync: said.fsync,
            gives_way: said.gives_way,
        };
        self.beats.insert(peer, beat);
        self.fetch.heard(peer, cursor);
        self.status.donor.heard(peer, cursor, arrival.came);
        // a log of another history has joined too, and it can be the first one that a new node hears
        if self.core.same_history(peer) {
            self.startup.heartbeat(peer, witness, cursor, accepted);
            self.sign_in
                .heartbeat(peer, generation, witness, cursor, accepted);
        }
        self.status.heartbeat(peer, cursor, witness);
        let read = self.status.at(arrival.read.into_std()) / 1000;
        if let Some(sample) = self.clock_samples.add(peer, said.wall_ms, read) {
            self.status.peer_clock(peer, sample);
        }
    }

    fn flush(&mut self) -> Result<()> {
        let syncs = self.wal.syncs();
        self.ends()?;
        if self.status.ended.get().is_some() {
            // the store gets no answer from a log that is given up. it waits until the stop
            self.looks.clear();
            self.cancel_start();
            self.cut = None;
            self.is_cut = None;
            self.install = None;
            self.outputs.clear();
            self.flush_log(self.wal.syncs() > syncs)?;
            self.blocking.wake();
            self.batch_bytes = 0;
            return Ok(());
        }
        // before a record of the table is written, so the same directory starts with a correct file
        wal::check_kind(&self.config, &self.core)?;
        if !self.looks.is_empty() || self.start_at.is_some() {
            // what the core holds goes into the answers, so its records go into this batch
            self.collect_outputs();
        }
        if self.config.arbiter {
            self.cut_votes();
        } else if let Some(cut) = self.cut_log() {
            self.is_cut = Some(cut);
        }
        let installed = self.install_base();
        // outputs the core marked early (a round-0 Propose under a durable reservation, a
        // decision that rests on no unsynced vote of this node) are acted on before the batch's
        // records are durable; everything else waits for the sync. the store gets an early Deliver only
        // behind the write of the records: a killed node would find its backend ahead of its log, and when
        // the peers have cut theirs, nothing proves such a marker (a11)
        let (early, output): (Vec<Output>, Vec<Output>) = std::mem::take(&mut self.outputs)
            .into_iter()
            .partition(Output::early);
        let mut deliveries = Vec::new();
        for effect in early {
            self.effect(effect, &mut deliveries, false)?;
        }
        let written = self.journal.write(&mut self.wal, &output)?;
        if !deliveries.is_empty() {
            self.apply_early(std::mem::take(&mut deliveries))?;
        }
        let votes = self.journal.sync(
            &mut self.wal,
            &self.config,
            &output,
            &self.failpoints,
            &written,
        )?;
        self.say(votes);
        // after the sync, and before the sends below, which can go to a new peer
        let last = output.iter().rev().find_map(|output| match output {
            Output::ConfigChanged { participants, .. } => Some(participants),
            _ => None,
        });
        if let Some(participants) = last {
            self.follow(participants);
        } else if output.iter().any(|o| matches!(o, Output::Remember(_))) {
            self.name_peers();
        }
        for (link, refusal) in self.given_up.drain(..) {
            link.refuse(&refusal);
        }
        if output.iter().any(|o| matches!(o, Output::Lineage(_))) {
            self.reset_links("lineage recorded");
        }
        let answers = self.core.synced();
        ensure!(
            !self.outputs.iter().any(|o| matches!(o, Output::Persist(_))),
            "a record is still pending at the WAL checkpoint"
        );
        self.journal
            .after_batch(&mut self.wal, &self.config, &self.core, &self.failpoints)?;
        let held = self.wal.syncs() > syncs;
        for point in cuts(&output, votes > 0) {
            self.failpoints.hit(point);
        }
        for effect in output {
            self.effect(effect, &mut deliveries, held)?;
        }
        if !deliveries.is_empty() {
            self.send_store(StoreRequest::Apply(deliveries))?;
        }
        if let Some(installed) = installed {
            self.installed(installed);
        }
        self.flush_log(held)?;
        // each record of the last drain is written above, and nothing drained the core since
        if self.wal.is_durable() {
            self.core.wal_durable();
        }
        if let Some(cut) = self.is_cut.take_if(|_| !self.journal.removes()) {
            cut.tell();
        }
        for (slots, reply) in std::mem::take(&mut self.looks) {
            let _ = reply.send(self.core_log(&slots));
        }
        if let Some((next, t_eff, log)) = self.start_at.take() {
            // the outputs from here on carry what the answer does not
            self.start_store(next, t_eff, log)?;
        } else if self.start_log.is_some() {
            self.copy_start()?;
        }
        if answers {
            // a node that joins waits for them
            self.collect_outputs();
        }
        self.tell_queues();
        self.blocking.wake();
        self.held_by_sync = held;
        self.batch_bytes = 0;
        Ok(())
    }

    fn apply_early(&self, deliveries: Vec<Delivery>) -> Result<()> {
        // a noop moves no marker
        let entry = |d: &&Delivery| matches!(d.value, Value::Entry(_));
        let last = deliveries.iter().rfind(entry).map(|d| d.slot);
        self.send_store(StoreRequest::Apply(deliveries))?;
        if let Some(slot) = last {
            let applied = || self.status.has_applied(slot);
            self.failpoints
                .hit_when(Failpoint::AfterEarlyApply, applied);
        }
        Ok(())
    }

    /// a prior sync of this turn also covers a request from the store
    fn flush_log(&mut self, held: bool) -> Result<()> {
        if self.log_syncs.is_empty() {
            self.wal.sync_older_than(LEARNED_SYNC_AGE)
        } else if !held {
            self.wal.make_durable()
        } else {
            Ok(())
        }
        .context("sync the log at the end of a batch")?;
        for done in self.log_syncs.drain(..) {
            // a store that stopped waiting no longer flushes
            let _ = done.send(());
        }
        Ok(())
    }

    /// one output of a flushed batch; held: it waited for this batch's sync
    fn effect(&mut self, effect: Output, deliveries: &mut Vec<Delivery>, held: bool) -> Result<()> {
        match effect {
            Output::ViewChanged { view } => {
                self.status.view_changes.add(1);
                tracing::info!(event = "view", ?view, "view changed");
            }
            Output::Remember(record) => {
                tracing::info!(event = "birth", "recorded: {}", lives::recorded(&record));
            }
            Output::TwoValues { peer, slot } => {
                tracing::error!(
                    event = "two_values",
                    peer,
                    slot,
                    "the peer proposed two values for one slot: one of its two logs is an older copy"
                );
            }
            Output::Persist(_)
            // `flush` opens the links again after it, and brings the new list
            | Output::Lineage(_)
            | Output::ConfigChanged { .. }
            // `take_outputs` acted on these
            | Output::Refused { .. }
            | Output::OtherTable { .. }
            | Output::ProposeRejected { .. }
            | Output::ConfigDecided { .. }
            | Output::Leaving
            | Output::LeaveEnded => {}
            Output::NeedBase { lowest, donors } => self.needs_a_base(lowest, &donors),
            Output::Send { to, msg, .. } => self.send_peer(to, msg)?,
            Output::Deliver { slot, value, .. } => {
                if let Value::Control { kind, body } = &value {
                    ensure!(
                        *kind == valkeyraft_proto::CONTROL_LEVEL,
                        "unknown control kind {kind} at slot {slot}"
                    );
                    let (level, left) = postcard::take_from_bytes::<u16>(body)
                        .with_context(|| format!("invalid control kind {kind} at slot {slot}"))?;
                    ensure!(
                        left.is_empty(),
                        "trailing bytes in control kind {kind} at slot {slot}"
                    );
                    ensure!(
                        level <= *crate::LEVELS.end(),
                        "control level {level} exceeds build maximum {} at slot {slot}",
                        crate::LEVELS.end()
                    );
                }
                if !self.store_started {
                    return Ok(());
                }
                let (reply_resp3, boundary, registration) = match &value {
                    Value::Entry(entry) => {
                        if entry.ts_ms > self.status.wall_ms().saturating_add(self.config.max_skew_ms) {
                            crate::log::limited!(warn,
                                Some(entry.id.origin),
                                slot,
                                origin = entry.id.origin,
                                ts_ms = entry.ts_ms,
                                "delivered entry is ahead of local wall clock"
                            );
                        }
                        let (reply, boundary, registration) = self
                            .pending
                            .get_mut(&entry.id)
                            .map_or((None, None, None), |p| {
                                p.decision_held |= held;
                                let reply =
                                    p.reply.as_ref().filter(|r| !r.is_closed()).map(|_| p.resp3);
                                (reply, p.boundary.take(), p.registration.take())
                            });
                        let reply =
                            reply.or_else(|| self.reaps.awaits_report(entry.id).then_some(false));
                        (reply, boundary, registration)
                    }
                    Value::Noop | Value::Config(_) | Value::Control { .. } => (None, None, None),
                };
                self.blocking.delivered(&value);
                deliveries.push(Delivery {
                    slot,
                    value,
                    reply_resp3,
                    boundary,
                    registration,
                });
            }
            Output::Proposed { id, slot } => {
                self.proposed += 1;
                self.reaps.placed(id, slot);
                if let Some(pending) = self.pending.get_mut(&id) {
                    pending.slot = Some(slot);
                    pending.proposed_at = Some(Instant::now());
                    pending.accept_held |= held;
                    // an install of this turn has passed the slot: `lose_writes` answers, and nobody knows
                    if slot >= self.core.base()
                        && let Some(early) = &pending.early
                        && let Some(reply) = pending.reply.take()
                    {
                        early.store(true, Ordering::Relaxed);
                        pending.observe_reply(&self.status);
                        drop(reply.send(OK));
                        self.own.acknowledges(id);
                    }
                }
            }
            Output::Chosen { id, .. } => {
                self.chosen += 1;
                if let Some(pending) = self.pending.get_mut(&id) {
                    pending.chosen = true;
                    pending.decision_held |= held;
                    if let Some(started) = pending.proposed_at {
                        let took = started.elapsed();
                        self.status.commit.observe(took);
                        if self.latencies.len() == LATENCY_SAMPLES {
                            self.latencies.pop_front();
                        }
                        self.latencies.push_back(took.as_micros() as u64);
                    }
                }
            }
        }
        Ok(())
    }

    fn send_peer(&mut self, peer: NodeId, mut msg: Msg) -> Result<()> {
        if let Msg::Heartbeat(beat) = &mut msg {
            self.vouch(beat);
        }
        let Some(link) = self.links.get_mut(&peer) else {
            return Ok(());
        };
        let sent = match msg {
            Msg::Heartbeat(mut beat) => {
                let head = self.head.borrow();
                beat.votes = head.link.expect("link head").votes;
                beat.uid = head.uid;
                (beat.joined, beat.born) = (head.joined, head.born);
                link.try_heartbeat(beat, Arc::clone(&self.status.wall))
            }
            mut msg => {
                if let Msg::Entries { entries, .. } = &mut msg {
                    limit_entries(entries, MAX_ENTRY_LEN)?;
                }
                link.try_message(msg)
            }
        };
        if let Err(error) = sent {
            ensure!(
                error.kind() != io::ErrorKind::InvalidInput,
                "peer frame cannot be encoded: {error}"
            );
            tracing::warn!(event = "peer_down", peer, %error, "peer send failed; closing link");
            self.unlink(peer);
        }
        Ok(())
    }

    /// a6: one heartbeat for the applied prefix of this pass, before replies or a change of store state
    fn report_applied(&mut self) {
        if let Some(slot) = self.applied
            && self.core.peer_applied(self.config.node_id) < Some(slot)
        {
            self.core.on_local_applied(slot);
            self.collect_outputs();
        }
    }

    fn store(&mut self, event: StoreEvent) -> Result<()> {
        if !matches!(event, StoreEvent::Applied { .. }) {
            self.report_applied();
        }
        match event {
            StoreEvent::Online { marker } => {
                self.backend_online = true;
                self.delivered.replay_end = self.core.cursor();
                self.backend_floor = marker;
                self.blocking.wake_all();
            }
            StoreEvent::Recovering => {
                self.backend_online = false;
                self.tell_newest_file();
                self.lose_sign_in("backend recovering");
            }
            StoreEvent::Recovered => {
                self.backend_online = true;
                // a backend that agrees with the log holds nothing above it, and the marker of before can be gone
                // with its process
                if self.status.backend_confirmed.load(Ordering::Acquire) {
                    self.backend_floor = None;
                }
                self.delivered.replay_end = self.core.cursor();
                self.blocking.wake_all();
            }
            StoreEvent::BatchFallback(active) => self.batch_fallback = active,
            StoreEvent::Loading(loading) => self.backend_loading = loading,
            StoreEvent::Waiting => {
                self.cancel_start();
                self.backend_online = false;
                self.store_started = false;
                self.tell_newest_file();
                // the wait has no bound, and the replies of these writes are lost with the flush
                self.lose_writes(None);
            }
            StoreEvent::SyncLog(done) => {
                self.log_syncs.push(done);
            }
            StoreEvent::Look { slots, reply } => self.looks.push((slots, reply)),
            StoreEvent::Cut {
                config,
                t_eff,
                reply,
            } => {
                self.cut = Some(Cut {
                    config,
                    t_eff,
                    reply,
                });
            }
            StoreEvent::Install {
                config,
                t_eff,
                reply,
            } => {
                self.install = Some(Install {
                    config,
                    t_eff,
                    reply,
                });
            }
            StoreEvent::ConfigAt { slot, reply } => {
                let _ = reply.send(self.core.config_at(slot));
            }
            StoreEvent::Started { next, t_eff, log } => self.start_at = Some((next, t_eff, log)),
            StoreEvent::Applied {
                slot,
                id,
                replies,
                t_eff,
            } => {
                ensure!(
                    slot == self.applied.map_or(0, |prev| prev + 1) && slot < self.core.cursor(),
                    "backend reported non-contiguous applied slot {slot}"
                );
                self.applied = Some(slot);
                self.t_eff = self.t_eff.max(t_eff);
                if let Some(id) = id {
                    self.reaps.applied(id, replies.as_ref(), t_eff);
                    self.applied_entry(id, slot, replies);
                }
            }
        }
        Ok(())
    }

    fn core_log(&self, slots: &[Slot]) -> CoreLog {
        let at = |slot: &Slot| Some((*slot, self.core.stamp_at(*slot)?));
        CoreLog {
            base: self.core.base(),
            base_t_eff: self.core.base_t_eff(),
            cursor: self.core.cursor(),
            at: slots.iter().filter_map(at).collect(),
            bases: self.journal.bases.clone().zip(self.journal.header.lineage),
        }
    }

    /// the backend holds every slot below `next`, so they count as applied (decisions C9). what was applied
    /// before stays so: the store does not report it again
    fn start_store(
        &mut self,
        next: Slot,
        t_eff: u64,
        log: oneshot::Sender<Vec<Delivery>>,
    ) -> Result<()> {
        ensure!(
            (self.core.base()..=self.core.cursor()).contains(&next),
            "the store starts at slot {next}, and the log is that of slots {}..{}",
            self.core.base(),
            self.core.cursor(),
        );
        self.lose_writes(Some(next));
        if next > self.applied.map_or(0, |applied| applied + 1) {
            self.applied = Some(next - 1);
            self.core.on_local_applied(next - 1);
        }
        self.t_eff = self.t_eff.max(t_eff);
        self.store_started = true;
        // freeze the end after the flush. new slots go to the ordinary queue even while the store
        // waits for the prefix. allocate once so that no turn has to move the earlier batches.
        let end = self.core.cursor();
        self.start_log = Some(StartLog {
            next,
            end,
            deliveries: Vec::with_capacity((end - next) as usize),
            reply: log,
        });
        self.collect_outputs();
        self.copy_start()
    }

    fn cancel_start(&mut self) {
        self.start_at = None;
        if let Some(start) = self.start_log.take() {
            drop(start.reply);
            tokio::task::spawn_blocking(move || drop(start.deliveries));
        }
    }

    fn copy_start(&mut self) -> Result<()> {
        let mut start = self.start_log.take().expect("the store awaits its log");
        if start.reply.is_closed() {
            tokio::task::spawn_blocking(move || drop(start.deliveries));
            return Ok(());
        }
        let count = START_BATCH.min((start.end - start.next) as usize);
        let values: Vec<_> = self
            .core
            .decided(start.next)
            .take(count)
            .map(|(slot, value)| (slot, value.clone()))
            .collect();
        for (slot, value) in values {
            let early = false;
            let effect = Output::Deliver { slot, value, early };
            self.effect(effect, &mut start.deliveries, false)?;
            start.next += 1;
        }
        if start.next < start.end {
            self.start_log = Some(start);
        } else if let Err(unused) = start.reply.send(start.deliveries) {
            tokio::task::spawn_blocking(move || drop(unused));
        }
        Ok(())
    }

    /// gives up the own writes below this slot, or all of them: nobody will learn their replies, and a
    /// second proposal could apply them twice (decisions C9)
    fn lose_writes(&mut self, below: Option<Slot>) {
        let given_up = |_: &EntryId, pending: &mut Pending| {
            below.is_none_or(|below| pending.slot.is_some_and(|slot| slot < below))
        };
        if let Some(start) = below {
            // also those whose waiter was answered before
            self.reaps.passed(start);
        }
        let mut lost = 0u64;
        for (_, pending) in self.pending.extract_if(.., given_up) {
            let waits = pending.reply.as_ref().is_some_and(|r| !r.is_closed());
            lost += u64::from(waits);
            pending.rejected(REPLY_LOST, &self.status);
        }
        self.lost_apply_replies += lost;
        if lost != 0 {
            tracing::warn!(lost, "original apply replies unavailable");
        }
    }

    fn applied_entry(&mut self, id: EntryId, slot: Slot, replies: Option<AppliedReplies>) {
        let Some(pending) = self.pending.get_mut(&id) else {
            return;
        };
        if let Some(applied) = pending.applied.take() {
            // a blind write acknowledged at proposal needs only its applied slot for WAIT.
            let wrote = pending.plan.writes
                && (pending.reply.is_none()
                    || matches!(&replies, Some(AppliedReplies::Backend(_))));
            let _ = applied.send(wrote.then_some(slot));
        }
        if pending
            .reply
            .as_ref()
            .is_none_or(oneshot::Sender::is_closed)
        {
            self.pending.remove(&id);
            return;
        }
        let Some(replies) = replies else {
            self.lost_apply_replies += 1;
            crate::log::limited!(warn, None, slot, "original apply reply unavailable");
            self.pending
                .remove(&id)
                .expect("pending reply")
                .rejected(REPLY_LOST, &self.status);
            return;
        };
        if let Some(waiter) = pending.pop {
            if blocking::took(&replies) {
                // B2: the next waiter of its keys goes now, though a full-mode reply still waits for
                // the other nodes
                self.blocking.applied_pop(waiter);
            } else {
                // nothing changed that another node could lack: the waiter goes on at once
                pending.full = false;
            }
        }
        pending.local_reply = Some((slot, replies));
    }

    fn collect_request(&mut self, sent: Sent, controls: &mut Vec<Sent>) -> Result<()> {
        // each client has at most one outstanding request. serve reads and controls
        // against the committed batch, after deliveries are queued for the store.
        // an ordered command joins the batch this pass flushes. when the lease has run out and a heartbeat can
        // still wait, the command waits for it to the end of the pass
        let ordered = matches!(
            sent.request,
            Request::Submit { .. }
                | Request::Prepared { .. }
                | Request::Blocking(BlockRequest::Pop { .. })
        );
        if ordered && (self.core.has_quorum(self.now_ms()) || self.lease_over()) {
            sent.counts().map_or(Ok(()), |request| self.client(request))
        } else {
            controls.push(sent);
            Ok(())
        }
    }

    fn client(&mut self, request: Request) -> Result<()> {
        let rejection = self.admission();
        match request {
            Request::Check(reply) => drop(reply.send(rejection.unwrap_or(OK))),
            Request::CheckWrite(reply) => {
                let refused = rejection.or_else(|| self.brake());
                drop(reply.send(refused.unwrap_or(OK)));
            }
            Request::Info(reply) => drop(reply.send(self.info())),
            Request::Members(reply) => drop(reply.send(self.members())),
            Request::Probe { op, reply } => drop(reply.send(self.probe(&op))),
            Request::Change { op, reply } => self.change(op, reply),
            Request::Blocking(request) => {
                let immediate = matches!(
                    request,
                    BlockRequest::Reads { .. } | BlockRequest::Replicas { .. }
                );
                if !immediate
                    && (self.blocking.busy()
                        || matches!(
                            request,
                            BlockRequest::Register { .. } | BlockRequest::Remove(_)
                        ))
                {
                    self.blocking.enqueue(request);
                } else {
                    self.begin_blocking(request, rejection)?;
                }
            }
            Request::ReapTurn {
                failed_passes,
                reply,
            } => {
                self.reaps.failed_passes = failed_passes;
                // a stopped reaper no longer needs the answer
                let _ = reply.send(self.reap_turn());
            }
            Request::Debug(_, reply) if !self.ready_once => {
                drop(reply.send(Bytes::from_static(LOADING)));
            }
            Request::Backup(label, by, reply) => return self.backup(label, by, reply),
            Request::Debug(args, reply) => {
                if let Some(to) = self.asks_for_a_take(&args) {
                    return self.send_store(StoreRequest::Take(to, reply));
                }
                let response = match self.debug(&args) {
                    Ok(()) => OK,
                    Err(error) => error_reply(&error.to_string()),
                };
                drop(reply.send(response));
            }
            Request::Read {
                db,
                resp3,
                argv,
                reply,
            } => {
                if let Some(response) = rejection {
                    drop(reply.send(response));
                } else if !reply.is_closed() {
                    self.send_store(StoreRequest::Read {
                        db,
                        resp3,
                        argv,
                        reply,
                    })?;
                }
            }
            Request::AclRead {
                db,
                argv,
                reply,
                sign_in,
            } => {
                let refused = if !sign_in && self.status.ended.get().is_some() {
                    Some(Bytes::from_static(ENDED))
                } else if sign_in {
                    rejection
                        .or_else(|| (!self.sign_in.ready).then_some(Bytes::from_static(LOADING)))
                } else {
                    (!self.backend_online).then_some(Bytes::from_static(LOADING))
                };
                if let Some(response) = refused {
                    drop(reply.send(response));
                } else if !reply.is_closed() {
                    self.send_store(StoreRequest::Read {
                        db,
                        resp3: false,
                        argv,
                        reply,
                    })?;
                }
            }
            Request::Watch { db, keys, reply } => {
                if let Some(response) = rejection {
                    drop(reply.send(Err(response)));
                } else if !reply.is_closed() {
                    self.send_store(StoreRequest::Watch { db, keys, reply })?;
                }
            }
            Request::Broken { watch, reply } => {
                if self.status.ended.get().is_some() {
                    let _ = reply.send(true);
                } else {
                    self.send_store(StoreRequest::Broken { watch, reply })?;
                }
            }
            Request::Fence {
                open,
                script,
                reply,
            } => {
                if let Some(response) = rejection {
                    drop(reply.send(Err(response)));
                } else if !reply.is_closed() {
                    self.send_store(StoreRequest::Fence {
                        open,
                        script,
                        reply,
                        read_generation: self.acl.subscribers.read_generation(),
                    })?;
                }
            }
            Request::Redirect { target, reply } => {
                if let Some(response) = rejection {
                    drop(reply.send(Err(response)));
                } else if !reply.is_closed() {
                    self.send_store(StoreRequest::Redirect { target, reply })?;
                }
            }
            request @ (Request::Submit { .. } | Request::Prepared { .. }) => {
                self.submit(request, rejection, None)?;
            }
        }
        Ok(())
    }

    fn submit(
        &mut self,
        request: Request,
        rejection: Option<Bytes>,
        pop: Option<PopStart>,
    ) -> Result<()> {
        let arrived = Instant::now();
        let (request, guard) = match request {
            Request::Prepared {
                generation,
                retry,
                request,
            } => (*request, Some((generation, retry))),
            request => (request, None),
        };
        let Request::Submit {
            db,
            resp3,
            mode,
            kind,
            commands,
            watch,
            reply,
            applied,
            early,
            retry_eval,
            boundary,
            candidates,
            registration,
            read_admission,
        } = request
        else {
            unreachable!("a submission")
        };
        let rejection = if kind == EntryKind::Reap {
            rejection.or_else(|| self.reap_refusal(db))
        } else {
            // no entry of a client gets to the core another way
            rejection.or_else(|| self.brake())
        };
        if let Some(response) = rejection {
            complete(reply, Some(applied), response);
            return Ok(());
        }
        if reply.is_closed() {
            return Ok(());
        }
        let stale = |acl: &Acl| {
            guard.as_ref().is_some_and(|(generation, retry)| {
                let changed = acl.generation() != *generation;
                if changed {
                    retry.store(true, Ordering::Release);
                }
                changed
            })
        };
        if stale(&self.acl) {
            complete(reply, Some(applied), Bytes::new());
            return Ok(());
        }
        let wall = self.status.wall_ms();
        if let Some(refusal) = self.clock_refusal(wall) {
            let response = match refusal {
                ClockRefusal::Behind => {
                    self.status.clock_behind.add(1);
                    "local clock is behind applied log time"
                }
                ClockRefusal::Ahead => {
                    self.status.clock_ahead.add(1);
                    "local clock is ahead of the cluster"
                }
            };
            complete(reply, Some(applied), error_reply(response));
            return Ok(());
        }
        let mark_read = || -> Result<()> {
            if let Some(admission) = &read_admission {
                ensure!(
                    admission
                        .set(self.acl.subscribers.read_generation())
                        .is_ok(),
                    "tracked read already admitted"
                );
            }
            Ok(())
        };
        if guard.is_none() {
            mark_read()?;
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("entry sequence exhausted")?;
        let id = EntryId {
            origin: self.config.node_id,
            incarnation: self.incarnation,
            seq: self.sequence,
        };
        let ts_ms = wall.max(self.last_issued).max(self.t_eff);
        let (mut entry, plan) = match proposal::prepare(id, ts_ms, db, mode, kind, commands) {
            Ok(prepared) => prepared,
            Err(error) => {
                complete(reply, Some(applied), error_reply(&error));
                return Ok(());
            }
        };
        entry.watch = watch;
        let mut entry_bytes = postcard::experimental::serialized_size(&entry)?;
        if entry_bytes > MAX_ENTRY_LEN {
            complete(
                reply,
                Some(applied),
                error_reply("ordered command exceeds the entry size limit"),
            );
            return Ok(());
        }
        if stale(&self.acl) {
            complete(reply, Some(applied), Bytes::new());
            return Ok(());
        }
        if guard.is_some() {
            mark_read()?;
        }
        let pop = if let Some(PopStart {
            waiter,
            deadline,
            start,
        }) = pop
        {
            if deadline.is_some_and(|limit| Instant::now() >= limit) {
                complete(reply, Some(applied), Bytes::from_static(NOT_PROPOSED));
                return Ok(());
            }
            if start.send(()).is_err() {
                return Ok(());
            }
            Some(waiter)
        } else {
            None
        };
        entry_bytes += plan.add_candidates(&mut entry, candidates, MAX_ENTRY_LEN - entry_bytes);
        self.batch_bytes += entry_bytes;
        self.last_issued = ts_ms;
        let early_ack = mode == Mode::Async && kind != EntryKind::Barrier && plan.blind_ok;
        let effective_mode = if mode == Mode::Async && !early_ack {
            Mode::Quorum
        } else {
            mode
        };
        let write_started = plan.writes.then_some((effective_mode, arrived));
        self.pending.insert(
            id,
            Pending {
                reply: Some(reply),
                applied: Some(applied),
                early: early_ack.then_some(early),
                full: mode == Mode::Full && kind != EntryKind::Barrier,
                plan,
                resp3,
                boundary,
                registration,
                proposed_at: None,
                write_started,
                slot: None,
                retry_eval,
                chosen: false,
                local_reply: None,
                syncs_at: self.wal.syncs(),
                accept_held: false,
                decision_held: false,
                pop,
            },
        );
        if kind == EntryKind::Reap {
            self.reaps.proposed(id, db);
        }
        self.own.proposes(id);
        let now = self.hear();
        self.core.propose(now, entry);
        self.collect_outputs();
        Ok(())
    }

    fn send_store(&self, request: StoreRequest) -> Result<()> {
        self.to_store
            .send(request)
            .map_err(|_| anyhow::anyhow!("backend worker stopped"))
    }

    fn now_ms(&self) -> u64 {
        millis(self.start, Instant::now())
    }

    /// the present time for a call of the core, which judges the view by it. the core first hears when the
    /// last frame of each peer came, because that frame can still wait for this node
    fn hear(&mut self) -> u64 {
        for (&peer, link) in &self.links {
            if !self.transport.retired(peer, link.generation())
                && let Some(came) = link.heard()
            {
                self.core.heard(peer, millis(self.start, came));
            }
        }
        self.now_ms()
    }

    /// the lease has ended. while an event waits that can renew it, only `peer` can tell. it can wait with the
    /// reader of its link too: the queue is empty and has told all up to the time when the last one was quiet
    fn lease_over(&self) -> bool {
        let quiet = self.links.values().map(PeerLink::quiet).min();
        let told = quiet.map_or(u64::MAX, |at| millis(self.start, at));
        self.transport.waiting() == 0 && !self.core.has_quorum(told.min(self.now_ms()))
    }

    fn clock_refusal(&self, wall: u64) -> Option<ClockRefusal> {
        let skew = self.config.max_skew_ms;
        if wall.saturating_add(skew) < self.t_eff {
            return Some(ClockRefusal::Behind);
        }
        let now = self.status.now();
        let agrees = self.clock_samples.agrees(
            self.config.node_id,
            wall,
            now / 1000,
            skew,
            self.core.table(),
            |peer| self.status.peer_inside_lease(peer, now),
        );
        (!agrees).then_some(ClockRefusal::Ahead)
    }

    fn refresh_readiness(&mut self) {
        if self.status.ended.get().is_some() {
            return;
        }
        let core = &self.core;
        self.startup.own(own_witness(
            core.cursor(),
            core.max_accepted(),
            core.fence(),
        ));
        let arbiter = self.config.arbiter;
        if !self.ready_once
            && (self.backend_online || arbiter)
            && self.stand() == Stand::Voter
            && self.journal.joined
            && self.journal.born
            && self.core.has_quorum(self.now_ms())
            && self.startup.reached(self.done(), self.backend_floor)
        {
            self.ready_once = true;
            self.delivered.replay_end = self.core.cursor();
            if arbiter {
                tracing::info!(event = "ready", "ready: this arbiter votes");
            } else {
                self.quorum_held = true;
                self.sign_in.ready = true;
                tracing::info!(event = "ready", applied = ?self.applied, "ready: admitting clients");
            }
        }
        // nobody signs in at an arbiter, and what waits in its links is no answer to a client
        if self.ready_once && !arbiter {
            self.refresh_sign_in();
        }
        // before readiness RING INFO needs a sign-in that cannot happen: the log shows
        // when an unready node hears a quorum of peers, or loses it
        let quorum = self.core.has_quorum(self.now_ms());
        self.transport.set_quorum(quorum);
        if !self.ready_once && quorum != self.startup_quorum {
            self.startup_quorum = quorum;
            if quorum {
                tracing::info!(event = "not_ready", applied = ?self.applied, "not ready: peer quorum reached");
            } else {
                tracing::info!(event = "not_ready", applied = ?self.applied, "not ready: peer quorum lost");
            }
        }
    }

    /// the highest slot with which this node has nothing more to do: an arbiter applies none
    fn done(&self) -> Option<Slot> {
        if self.config.arbiter {
            self.core.cursor().checked_sub(1)
        } else {
            self.applied
        }
    }

    /// drops sign-in readiness and any target fixed since the quorum came back
    fn lose_sign_in(&mut self, why: &'static str) {
        if self.sign_in.lose(self.applied, why) {
            // a password check in flight proves nothing now
            self.acl.sign_in_lost();
        }
    }

    /// the quorum is lost after the first readiness: sign-in readiness goes, and on the loss itself
    /// every peer link is closed, so what a silent partition left queued in a surviving connection
    /// is never delivered
    fn quorum_lost(&mut self) {
        self.lose_sign_in("peer quorum lost");
        if std::mem::take(&mut self.quorum_held) {
            self.acl.subscribers.quorum_lost();
            self.reset_links("peer quorum lost");
        }
    }

    /// closes every peer link; the transport reopens them. the generations of the new links
    fn reset_links(&mut self, why: &str) -> BTreeMap<NodeId, u64> {
        for peer in std::mem::take(&mut self.links).into_keys() {
            self.core.on_link_down(peer);
        }
        tracing::info!("peer links reopened: {why}");
        self.transport.reset_links()
    }

    fn refresh_sign_in(&mut self) {
        if !self.core.has_quorum(self.now_ms()) {
            if self.lease_over() {
                self.quorum_lost();
            }
            return;
        }
        self.quorum_held = true;
        let core = &self.core;
        let witness = own_witness(core.cursor(), core.max_accepted(), core.fence());
        if self.sign_in.idle() {
            // m-1: only connections opened from now on carry evidence for the target
            let links = self.reset_links("sign-in target created");
            let target = Startup::new(self.config.node_id, witness, self.core.table());
            self.sign_in.begin(target, links);
        }
        self.sign_in.refresh(
            witness,
            self.backend_online,
            self.applied,
            self.backend_floor,
        );
    }

    fn admission(&self) -> Option<Bytes> {
        // from S3 of a stop on nothing new is proposed
        let settles = self.status.drain.state() >= State::Settling;
        let stand = self.stand();
        let opens = stand == Stand::Voter && self.ready_once && self.backend_online;
        if self.status.ended.get().is_some() {
            Some(Bytes::from_static(FENCED))
        } else if stand == Stand::Removed {
            Some(Bytes::from_static(REMOVED))
        } else if stand == Stand::Leaving {
            Some(Bytes::from_static(LEAVING))
        } else if settles || !opens {
            Some(Bytes::from_static(LOADING))
        } else if !self.core.has_quorum(self.now_ms()) {
            Some(Bytes::from_static(FENCED))
        } else {
            self.core.behind(self.now_ms()).map(crate::api::behind)
        }
    }

    /// after_sync: called after a flush whose batch was synced
    fn finish_waiters(&mut self, after_sync: bool) {
        let fenced = self.ready_once && !self.core.has_quorum(self.now_ms());
        // no reply goes out on a lease that has run out, and none is refused before the queue has told
        if !fenced || self.lease_over() {
            self.answer_waiters(after_sync, fenced);
        }
    }

    fn answer_waiters(&mut self, after_sync: bool, fenced: bool) {
        // a removed node has no quorum any more, and the end of its removal is still to come
        if fenced && !self.removed {
            self.end_all_orders();
        }
        let core = &self.core;
        let me = self.config.node_id;
        let syncs = self.wal.syncs();
        let (mut replied, mut waited, mut held) = (0, 0, 0);
        self.pending.retain(|_, pending| {
            if pending.reply.as_ref().is_none_or(Reply::is_closed)
                && pending
                    .applied
                    .as_ref()
                    .is_none_or(oneshot::Sender::is_closed)
            {
                return false;
            }
            if fenced {
                if let Some(retry) = &pending.retry_eval {
                    retry.store(false, Ordering::Relaxed);
                }
                if let Some(reply) = pending.reply.take() {
                    pending.observe_reply(&self.status);
                    complete(reply, pending.applied.take(), Bytes::from_static(FENCED));
                }
                return false;
            }
            if self.backend_online
                && pending.chosen
                && let Some((slot, _)) = &pending.local_reply
                && (!pending.full || blocking::everywhere(core, *slot))
            {
                if let Some(reply) = pending.reply.take() {
                    let (slot, replies) = pending.local_reply.take().expect("reply ready");
                    if !matches!(replies, AppliedReplies::ScriptRejected(valkeyraft_backend::ScriptRejection::RetryEval)) {
                        pending.observe_reply(&self.status);
                    }
                    // WAIT inside MULTI counts the nodes that applied the slot by now (B2)
                    let response = match replies {
                        AppliedReplies::ScriptRejected(reason) => match reason {
                            valkeyraft_backend::ScriptRejection::RetryEval => {
                                if let Some(retry) = &pending.retry_eval {
                                    retry.store(true, Ordering::Relaxed);
                                }
                                error_reply("script registry changed before apply")
                            }
                            valkeyraft_backend::ScriptRejection::MissingSha => {
                                Bytes::from_static(valkeyraft_proto::script::NOSCRIPT)
                            }
                            valkeyraft_backend::ScriptRejection::ConflictingBody => {
                                error_reply("different script source under the same SHA1")
                            }
                            valkeyraft_backend::ScriptRejection::RegistryLimit => {
                                error_reply("script entry exceeds registry capacity")
                            }
                        },
                        AppliedReplies::WatchAborted => {
                            Bytes::from_static(if pending.resp3 { b"_\r\n" } else { b"*-1\r\n" })
                        }
                        AppliedReplies::Backend(replies) => {
                            match pending
                                .plan
                                .render(&replies, blocking::replicas(core, me, Some(slot)))
                            {
                                Ok(response) => response,
                                Err(error) => {
                                    self.lost_apply_replies += 1;
                                    crate::log::limited!(error, None, slot, %error, "invalid local reply");
                                    REPLY_LOST
                                }
                            }
                        }
                    };
                    drop(reply.send(response));
                    replied += 1;
                    waited += syncs - pending.syncs_at;
                    held += u64::from(pending.accept_held)
                        + u64::from(pending.decision_held)
                        + u64::from(after_sync);
                }
                return false;
            }
            true
        });
        self.replied_writes += replied;
        self.replied_write_syncs += waited;
        self.replied_write_held_syncs += held;
    }
}

fn complete(reply: Reply, applied: Option<Applied>, response: Bytes) {
    if let Some(applied) = applied {
        // this request has no remaining dependency on an applied entry
        let _ = applied.send(None);
    }
    drop(reply.send(response));
}

/// the failpoints of a batch's non-early outputs. both sit at the batch's durability boundary
/// (a vote record written, synced with fsync=always): after its early outputs, so an early
/// Propose may already have reached peers, and before every other output, among them the owner's
/// Accepted vote for its new slot and the Proposed reply. a batch of learned records only has no
/// such boundary and hits neither
fn cuts(output: &[Output], vote: bool) -> Vec<Failpoint> {
    let proposed = output
        .iter()
        .any(|effect| matches!(effect, Output::Proposed { .. }));
    match (vote, proposed) {
        (false, _) => Vec::new(),
        (true, false) => vec![Failpoint::AfterWalBeforeSend],
        (true, true) => vec![
            Failpoint::AfterWalBeforeSend,
            Failpoint::AfterProposePersist,
        ],
    }
}

fn limit_entries(entries: &mut Vec<(Slot, Value)>, limit: usize) -> Result<()> {
    let mut size = 0;
    for (index, entry) in entries.iter().enumerate() {
        size += postcard::experimental::serialized_size(entry)?;
        // the receiver fetches the remaining prefix from its advanced cursor
        if index > 0 && size > limit {
            entries.truncate(index);
            break;
        }
    }
    Ok(())
}

/// a time in the ms of the core, which counts from `start`
fn millis(start: Instant, at: Instant) -> u64 {
    at.saturating_duration_since(start).as_millis() as u64
}

pub(crate) fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Read;
    use std::sync::Arc;
    use std::time::Duration;

    use super::wal;
    /// a log that has joined is born too
    fn persist(wal: &mut crate::wal::Wal, output: &[Output]) -> anyhow::Result<bool> {
        let joined = |effect: &Output| matches!(effect, Output::Persist(WalRecord::Joined { .. }));
        let joined = output.iter().any(joined);
        let lineage = joined.then_some(Output::Lineage([1; 16]));
        let born = joined.then_some(Output::Persist(WalRecord::Born));
        let all: Vec<Output> = lineage
            .into_iter()
            .chain(output.iter().cloned())
            .chain(born)
            .collect();
        Ok(wal::persist(wal, &all)? > 0)
    }
    use super::{
        AppliedReplies, Arrival, BlockRequest, ClockRefusal, Delivery, Failpoint, Failpoints,
        Instant, LOADING, MAX_ENTRY_LEN, MAX_FRAME_LEN, MAX_RECORD_LEN, NOT_PROPOSED, Node, OK,
        PopStart, REPLY_LOST, Reply, Request, SignIn, Startup, StoreEvent, StoreRequest, cuts,
        limit_entries, own_witness, run, serve,
    };
    use crate::api::{AGAIN, FENCED, FirstRead, Grant, Keys, ReadBatch};
    use crate::auth::Acl;
    use crate::config::{Config, Fsync, Peer};
    use crate::hello::{self, Head, Hello};
    use crate::status::tests::{begun, status_since};
    use crate::status::{Reason, Status};
    use crate::testing::WAIT;
    use crate::transport::PeerEvent;
    use crate::wal::Wal;
    use crate::wal::tests::{piped_wal, until_free};
    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{sleep, timeout};
    use valkeyraft_cmd::spop::{Candidates, asks};
    use valkeyraft_cmd::{Command, KeyType};
    use valkeyraft_core::config::{Birth, ConfigState};
    use valkeyraft_core::peers::{Life, PeerRecord, Refusal, Why};
    use valkeyraft_core::{
        Ballot, Core, CoreConfig, Heartbeat, Msg, Output, Skip, WalRecord, value_bytes_of,
        witnessed,
    };
    use valkeyraft_proto::{Entry, EntryId, EntryKind, Mode, NodeId, Slot, Value};

    /// C8 and C14: a client makes a store take a file by a debug command of a node with `debug_faults` only, and
    /// a backup on each node with a `backup_dir`
    #[tokio::test]
    async fn only_a_node_for_tests_passes_a_take_on() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, mut store) = mpsc::unbounded_channel();
        node.to_store = to_store;
        for (debug_faults, args, told) in [
            (false, &["TAKE"][..], "-ERR RING DEBUG is disabled\r\n"),
            (
                true,
                &["TAKE", "1"],
                "-ERR RING DEBUG TAKE takes no argument\r\n",
            ),
            (true, &["take"], ""),
        ] {
            node.config.debug_faults = debug_faults;
            let args = args.iter().map(|arg| Bytes::from_static(arg.as_bytes()));
            let (reply, mut answer) = oneshot::channel();
            node.client(Request::Debug(args.collect(), reply)).unwrap();
            let passed = matches!(store.try_recv(), Ok(StoreRequest::Take(..)));
            assert_eq!(passed, told.is_empty());
            assert!(passed || answer.try_recv().unwrap() == told);
        }
        let by = crate::api::Asker {
            user: "a".into(),
            addr: ([127, 0, 0, 1], 1).into(),
        };
        for backup_dir in [None, Some(dir.path().to_owned())] {
            node.config.lifecycle.backup_dir = backup_dir.clone();
            let (reply, mut answer) = oneshot::channel();
            node.client(Request::Backup("a".into(), by.clone(), reply))
                .unwrap();
            match store.try_recv() {
                Ok(StoreRequest::Take(
                    crate::api::TakeTo::Backup {
                        dir,
                        label,
                        by: told,
                    },
                    _,
                )) => {
                    assert_eq!((Some(dir), label.as_str()), (backup_dir, "a"));
                    assert_eq!(told, by);
                }
                _ => {
                    let told = answer.try_recv().unwrap();
                    assert!(
                        backup_dir.is_none()
                            && told.starts_with(b"-ERR there is no backup: set backup_dir")
                    );
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn slow_turn_reports_the_gap_and_its_wal_syncs() {
        use std::future::{Future, poll_fn};
        use std::pin::pin;
        use std::task::Poll;
        use tokio::time::{advance, pause, resume};

        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.config.debug_faults = true;
        node.config.suspect_ms = 600;
        let status = Arc::clone(&node.status);

        let rotated_count = node.wal.syncs() + 2;
        node.wal.rotate(&[], &node.failpoints).unwrap();
        assert_eq!(node.wal.syncs(), rotated_count);
        node.publish();

        let log = tempfile::NamedTempFile::new().unwrap();
        // tracing checks interest across threads when two dispatchers exist.
        let _second = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
        let _capture = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .json()
                .with_writer(log.reopen().unwrap())
                .finish(),
        );
        let warnings = || {
            std::fs::read_to_string(log.path())
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .map(|line| line["fields"].clone())
                .filter(|fields| fields["event"] == "slow_turn")
                .collect::<Vec<_>>()
        };
        let sample = |suffix: &str| {
            let prefix = format!("valkeyraft_wal_sync_seconds_{suffix} ");
            crate::metrics::text(&status)
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .unwrap()
                .parse::<f64>()
                .unwrap()
        };
        assert_eq!(sample("count"), rotated_count as f64);
        let (clients, requests) = crate::api::clients(1);
        let stall = || {
            let (send, reply) = oneshot::channel();
            clients
                .try_send(Request::Debug(vec!["STALL".into(), "400".into()], send))
                .unwrap();
            reply
        };
        let (store, events) = mpsc::unbounded_channel();
        let mut actor = pin!(super::serve(node, requests, events));
        let mut poll_actor = async || {
            assert!(
                poll_fn(|cx| Poll::Ready(actor.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
        };

        resume();
        let mut first = stall();
        poll_actor().await;
        assert_eq!(first.try_recv().unwrap(), OK);
        assert!(warnings().is_empty(), "{:?}", warnings());
        pause();
        for _ in 0..40 {
            sleep(Duration::from_millis(50)).await;
            poll_actor().await;
        }
        assert!(warnings().is_empty(), "{:?}", warnings());

        resume();
        for _ in 0..2 {
            let mut reply = stall();
            poll_actor().await;
            assert_eq!(reply.try_recv().unwrap(), OK);
        }
        let stalled = warnings();
        assert_eq!(stalled.len(), 1, "{stalled:?}");
        assert!(stalled[0]["elapsed_ms"].as_u64().unwrap() >= 400);
        assert_eq!(stalled[0]["sync_ms"], 0);
        assert_eq!(stalled[0]["write_ms"], 0);
        assert_eq!(stalled[0]["syncs"], 0);
        assert_eq!(stalled[0]["suppressed"], 0);

        pause();
        advance(Duration::from_secs(10)).await;
        poll_actor().await;
        let starved = warnings();
        assert_eq!(starved.len(), 2, "{starved:?}");
        assert!(starved[1]["elapsed_ms"].as_u64().unwrap() >= 10_000);
        assert_eq!(starved[1]["suppressed"], 1);

        // let the rate limit expire while the actor keeps serving.
        for _ in 0..200 {
            sleep(Duration::from_millis(50)).await;
            poll_actor().await;
        }
        assert_eq!(warnings(), starved);
        let count = sample("count");
        let sum = sample("sum");

        resume();
        crate::wal::tests::NEXT_SYNC_DELAY.set(Some(Duration::from_millis(400)));
        let (done, mut synced) = oneshot::channel();
        store.send(StoreEvent::SyncLog(done)).unwrap();
        poll_actor().await;
        synced.try_recv().unwrap();
        let slow = warnings();
        assert_eq!(slow.len(), 3, "{slow:?}");
        let elapsed = slow[2]["elapsed_ms"].as_u64().unwrap();
        let sync = slow[2]["sync_ms"].as_u64().unwrap();
        assert!(sync >= 400 && sync >= elapsed / 2, "{slow:?}");
        assert_eq!(slow[2]["syncs"], 1);
        assert_eq!(sample("count"), count + 1.0);
        assert!(sample("sum") - sum >= 0.4);

        // a stop: the turns between S4 and S6 have their times too
        pause();
        for _ in 0..200 {
            sleep(Duration::from_millis(50)).await;
            poll_actor().await;
        }
        assert_eq!(warnings(), slow);
        status.drain.set(super::State::StoreStop);
        for _ in 0..3 {
            sleep(Duration::from_millis(50)).await;
            poll_actor().await;
        }
        assert!(status.drain.links_closed.load(super::Ordering::Acquire));
        resume();
        crate::wal::tests::NEXT_SYNC_DELAY.set(Some(Duration::from_millis(400)));
        let (done, mut synced) = oneshot::channel();
        store.send(StoreEvent::SyncLog(done)).unwrap();
        poll_actor().await;
        synced.try_recv().unwrap();
        let stop = warnings();
        assert_eq!(stop.len(), 4, "{stop:?}");
        assert!(stop[3]["sync_ms"].as_u64().unwrap() >= 400, "{stop:?}");
        assert_eq!(stop[3]["syncs"], 1);
        assert_eq!(sample("count"), count + 2.0);
        assert_eq!(status.wal_syncs.get() as f64, sample("count"));
    }

    /// one submission and its receive pass through the actors, with the peer links held in memory
    pub(super) async fn profile_proposal(
        kind: EntryKind,
        commands: Vec<Command>,
    ) -> (Duration, Duration) {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (store, _backend) = mpsc::unbounded_channel();
        node.to_store = store;
        node.flush().unwrap();
        let (one, mut read_one) = crate::transport::tests::buffered_link();
        let (two, mut read_two) = crate::transport::tests::buffered_link();
        node.links.extend([(1, one), (2, two)]);
        let (reply, _answer) = oneshot::channel();
        let (applied, _slot) = oneshot::channel();
        let request = Request::Submit {
            db: 0,
            resp3: false,
            mode: Mode::Quorum,
            kind,
            commands,
            watch: vec![],
            reply,
            applied,
            early: Arc::default(),
            retry_eval: None,
            candidates: Default::default(),
            boundary: None,
            registration: None,
            read_admission: None,
        };
        let mut controls = Vec::new();
        let began = std::time::Instant::now();
        node.collect_request(request.into(), &mut controls).unwrap();
        node.finish_pass(&mut controls).unwrap();
        let elapsed = began.elapsed();
        assert_eq!(node.proposed, 1, "proposal admitted");
        let payload = read_one().expect("the proposal for node 1");
        assert_eq!(read_two().expect("the proposal for node 2"), payload);

        let dir = tempfile::tempdir().unwrap();
        let peers = [0, 2].map(|id| Peer {
            id,
            addr: peer.local_addr().unwrap().to_string(),
        });
        let mut config = node_config(&dir, peers.into());
        config.node_id = 1;
        let (store, _backend) = mpsc::unbounded_channel();
        let status = Arc::new(Status::new(&config));
        let mut receiver = Node::open(
            config,
            store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        )
        .await
        .unwrap();
        let beats = [0, 2].map(|remote| (remote, heartbeat(remote, None, true)));
        joins(&mut receiver, &beats);
        receiver.ready_once = true;
        receiver.store(StoreEvent::Online { marker: None }).unwrap();
        receiver.flush().unwrap();
        let (origin, mut votes) = crate::transport::tests::buffered_link();
        let (other, _other_votes) = crate::transport::tests::buffered_link();
        receiver.links.extend([(0, origin), (2, other)]);
        let event = crate::transport::frame_event(0, 0, payload, true, super::Arrival::now(), None)
            .await
            .unwrap();
        let began = std::time::Instant::now();
        receiver.peer(event).unwrap();
        receiver.finish_pass(&mut controls).unwrap();
        let received = began.elapsed();
        assert!(
            receiver.core.max_accepted().is_some() && votes().is_some(),
            "accepted and queued vote"
        );
        (elapsed, received)
    }

    /// sign-in readiness is lost with the quorum; the target is fixed only from witness
    /// heartbeats heard after the quorum returned (none before the node starts collecting count),
    /// frozen, reached once every slot below it is applied with the backend online, and dropped by
    /// a second loss before it is reached. review 3 M-1: a heartbeat counts only from a link of the
    /// generation the transport gave when the target was created, so one queued in an older
    /// connection does not
    #[test]
    fn sign_in_readiness_follows_a_target_fixed_after_the_quorum_returns() {
        let links = |g: u64| BTreeMap::from([(1, g), (2, g)]);
        assert!(
            !SignIn::default().lose(None, "test"),
            "dropping nothing reports no loss"
        );
        let mut sign_in = SignIn {
            ready: true,
            ..SignIn::default()
        };
        assert!(!sign_in.idle());
        assert!(sign_in.lose(Some(9), "test"));
        assert!(!sign_in.ready && sign_in.target.is_none() && sign_in.idle());
        // a heartbeat while nothing is collected (the quorum is still lost) is not evidence
        sign_in.heartbeat(1, 5, true, 100, None);
        sign_in.refresh(Some(10), true, Some(9), None);
        assert!(sign_in.target.is_none(), "refresh starts no target");
        // the quorum is back: collecting, with this node's own witness, from generation 3 on
        sign_in.begin(startup(Some(10), 3), links(3));
        sign_in.refresh(Some(10), true, Some(9), None);
        assert!(!sign_in.ready && !sign_in.idle());
        assert_eq!(sign_in.target.as_ref().and_then(Startup::target), None);
        sign_in.heartbeat(1, 3, false, 50, None);
        sign_in.refresh(Some(10), true, Some(9), None);
        assert_eq!(
            sign_in.target.as_ref().and_then(Startup::target),
            None,
            "a non-witness does not count"
        );
        sign_in.heartbeat(2, 2, true, 5, None);
        sign_in.heartbeat(3, 9, true, 5, None);
        assert_eq!(
            sign_in.target.as_ref().and_then(Startup::target),
            None,
            "an older connection, or a peer without a generation, does not count"
        );
        sign_in.heartbeat(2, 3, true, 20, Some(24));
        assert_eq!(sign_in.target.as_ref().and_then(Startup::target), Some(25));
        // frozen: later heartbeats do not move it
        sign_in.heartbeat(1, 4, true, 40, None);
        sign_in.refresh(Some(30), true, Some(23), None);
        assert_eq!(sign_in.target.as_ref().and_then(Startup::target), Some(25));
        assert!(!sign_in.ready);
        sign_in.refresh(Some(30), false, Some(24), None);
        assert!(!sign_in.ready, "the backend is offline");
        sign_in.refresh(Some(30), true, Some(24), None);
        assert!(sign_in.ready && sign_in.target.is_none() && !sign_in.idle());

        // a second loss before the target is reached drops it; the next one is fixed afresh
        assert!(sign_in.lose(Some(24), "test"));
        sign_in.begin(startup(Some(30), 3), links(5));
        sign_in.refresh(Some(30), true, Some(24), None);
        sign_in.heartbeat(1, 5, true, 40, None);
        assert_eq!(sign_in.target.as_ref().and_then(Startup::target), Some(40));
        assert!(
            !sign_in.lose(Some(24), "test"),
            "not ready: no loss to report"
        );
        assert!(sign_in.target.is_none() && sign_in.links.is_empty());
        sign_in.begin(startup(Some(30), 3), links(6));
        sign_in.refresh(Some(30), true, Some(24), None);
        sign_in.heartbeat(1, 5, true, 99, None);
        sign_in.heartbeat(2, 6, true, 31, None);
        sign_in.refresh(Some(30), true, Some(30), None);
        assert!(sign_in.ready, "the new target is 31");
    }

    /// of node 0 in a static ring
    fn startup(local: Option<Slot>, nodes: u8) -> Startup {
        Startup::new(0, local, (&ConfigState::genesis(nodes), None))
    }

    /// the links of a target are those of the peers when it was created. one that comes later has only new ones
    #[test]
    fn a_peer_that_comes_after_the_question_answers_it_too() {
        let mut sign_in = SignIn::default();
        sign_in.comes(3, 7);
        sign_in.begin(startup(Some(0), 5), BTreeMap::from([(1, 4)]));
        sign_in.comes(1, 9);
        sign_in.comes(3, 8);
        sign_in.comes(3, 9);
        for (peer, generation, target) in
            [(1, 3, None), (3, 7, None), (1, 4, None), (3, 8, Some(6))]
        {
            sign_in.heartbeat(peer, generation, true, 6, None);
            assert_eq!(sign_in.target.as_ref().unwrap().target(), target, "{peer}");
        }
    }

    #[test]
    fn startup_watermark_is_inclusive_and_tracks_ahead_backend() {
        let mut empty = startup(Some(0), 3);
        assert!(!empty.reached(None, None));
        empty.heartbeat(1, true, 0, None);
        assert!(empty.reached(None, None));
        assert!(!empty.reached(None, Some(0)));
        assert!(empty.reached(Some(0), Some(0)));

        let mut nonempty = startup(Some(1), 5);
        nonempty.heartbeat(1, true, 0, None);
        nonempty.heartbeat(1, true, 50, None);
        assert!(!nonempty.reached(Some(0), None));
        nonempty.heartbeat(2, true, 1, None);
        assert!(!nonempty.reached(None, None));
        assert!(nonempty.reached(Some(0), None));
        nonempty.heartbeat(3, true, 50, None);
        assert!(nonempty.reached(Some(0), None));
    }

    /// learned records are not synced before delivery, so after a crash the backend
    /// marker can be ahead of every cursor; the node stays loading until it relearned the gap
    #[test]
    fn startup_target_covers_a_backend_marker_ahead_of_the_recovered_log() {
        let mut startup = startup(Some(0), 3);
        startup.heartbeat(1, true, 2, None);
        assert!(!startup.reached(Some(1), Some(10)));
        assert!(!startup.reached(Some(9), Some(10)));
        assert!(startup.reached(Some(10), Some(10)));
        assert!(startup.reached(Some(1), None));
    }

    /// with learned records lost everywhere, every cursor of the startup majority can be
    /// below an acknowledged slot; a durable accept of it, here or at a first-heartbeat peer,
    /// keeps the target above it
    #[test]
    fn startup_target_covers_the_accepted_slots_of_the_startup_majority() {
        let mut own = startup(Some(witnessed(0, Some(4))), 3);
        own.heartbeat(2, true, 0, None);
        assert!(!own.reached(Some(3), None));
        assert!(own.reached(Some(4), None));

        let mut peer = startup(Some(0), 3);
        peer.heartbeat(2, true, 0, Some(7));
        assert!(!peer.reached(Some(6), None));
        assert!(peer.reached(Some(7), None));

        // a later heartbeat does not move a frozen target, and only the first one of a peer counts
        let mut frozen = startup(Some(witnessed(0, Some(1))), 5);
        frozen.heartbeat(1, true, 0, Some(2));
        frozen.heartbeat(1, true, 0, Some(40));
        frozen.heartbeat(3, true, 0, None);
        frozen.heartbeat(4, true, 0, Some(90));
        assert!(frozen.reached(Some(2), None));
    }

    /// a node recovered without Joined, or joined with its own witness below its fence, may
    /// have lost what it accepted before a wal loss; it is no witness until it reaches the fence
    #[test]
    fn a_node_counts_itself_only_from_its_fence_on() {
        assert_eq!(own_witness(3, Some(9), None), None);
        assert_eq!(own_witness(0, None, Some(1)), None);
        assert_eq!(own_witness(0, None, Some(0)), Some(0));
        assert_eq!(own_witness(1, None, Some(1)), Some(1));
        assert_eq!(own_witness(0, Some(4), Some(5)), Some(5));
        assert_eq!(own_witness(0, Some(4), Some(6)), None);
    }

    /// without its own witness the target waits for a majority of the other nodes
    #[test]
    fn a_node_without_a_witness_waits_for_a_majority_of_the_others() {
        let mut three = startup(None, 3);
        three.heartbeat(1, true, 0, None);
        three.heartbeat(1, true, 0, None);
        assert!(!three.reached(Some(100), None));
        three.heartbeat(2, true, 0, Some(0));
        assert!(!three.reached(None, None));
        assert!(three.reached(Some(0), None));

        let mut five = startup(None, 5);
        five.heartbeat(1, true, 0, None);
        five.heartbeat(2, true, 0, None);
        assert!(!five.reached(Some(100), None));
        five.heartbeat(4, true, 3, None);
        assert!(!five.reached(Some(1), None));
        assert!(five.reached(Some(2), None));
    }

    /// a peer that is joining, or below its fence after a wal loss, reports a cursor and an
    /// accepted frontier that can miss an acknowledged slot; only its heartbeats as a witness count
    #[test]
    fn only_heartbeats_of_witnesses_count() {
        let mut three = startup(Some(0), 3);
        three.heartbeat(1, false, 0, None);
        assert!(!three.reached(Some(100), None));
        // the first heartbeat of the same peer as a witness counts
        three.heartbeat(1, true, 0, Some(0));
        assert!(!three.reached(None, None));
        assert!(three.reached(Some(0), None));

        let mut five = startup(Some(0), 5);
        five.heartbeat(1, false, 9, None);
        five.heartbeat(2, true, 0, Some(3));
        five.heartbeat(3, false, 0, None);
        assert!(!five.reached(Some(100), None));
        five.heartbeat(4, true, 1, None);
        assert!(!five.reached(Some(2), None));
        assert!(five.reached(Some(3), None));

        let mut alone = startup(None, 3);
        alone.heartbeat(1, false, 0, None);
        alone.heartbeat(2, true, 0, Some(5));
        assert!(!alone.reached(Some(100), None));
    }

    pub(super) fn entry(seq: u64, cmd: &[&'static str]) -> Entry {
        Entry {
            id: EntryId {
                origin: 0,
                incarnation: 1,
                seq,
            },
            ts_ms: 0,
            seed: 0,
            db: 0,
            mode: Mode::Quorum,
            kind: EntryKind::Cmd,
            keys: Vec::new(),
            cmds: vec![
                cmd.iter()
                    .map(|arg| Bytes::from_static(arg.as_bytes()))
                    .collect(),
            ],
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        }
    }

    /// at the batch split of flush: an early Propose may leave before both
    /// failpoints, which sit at the sync of the self-accept, and the owner's Accepted vote leaves
    /// only after them. a batch of learned records crosses no durability boundary
    #[test]
    fn both_cuts_land_between_an_early_propose_and_the_owners_vote() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), Fsync::Always, |_| Ok(())).unwrap();
        let mut core = Core::recover(
            CoreConfig::new(0, 3),
            None,
            [WalRecord::joined(0, 0), WalRecord::Born],
        );
        core.on_message(1, 1, heartbeat(1, None, true));
        core.propose(1, entry(1, &["SET", "k", "1"]));
        core.drain();
        core.synced();
        core.propose(2, entry(2, &["SET", "k", "2"]));
        let (early, rest): (Vec<Output>, Vec<Output>) =
            core.drain().into_iter().partition(Output::early);
        let slot = match early.as_slice() {
            [
                Output::Send {
                    msg:
                        Msg::Propose {
                            slot, skip_from, ..
                        },
                    ..
                },
                ..,
            ] if slot == skip_from => *slot,
            other => panic!("expected an early proposal first: {other:?}"),
        };
        assert!(early.iter().all(|effect| matches!(
            effect,
            Output::Send { msg: Msg::Propose { slot: s, .. }, .. } if *s == slot
        )));
        let vote = persist(&mut wal, &rest).unwrap();
        assert_eq!(wal.syncs(), 1, "the self-accept is synced at the cut");
        assert_eq!(
            cuts(&rest, vote),
            [
                Failpoint::AfterWalBeforeSend,
                Failpoint::AfterProposePersist
            ]
        );
        assert!(rest.iter().any(|effect| matches!(
            effect,
            Output::Send { msg: Msg::Accepted { slot: s, ballot, .. }, .. }
                if *s == slot && *ballot == Ballot::implicit(0)
        )));

        core.on_message(
            3,
            1,
            Msg::Entries {
                entries: vec![(1, Value::Noop)],
                noops: Vec::new(),
            },
        );
        let learned: Vec<Output> = core.drain();
        assert!(!persist(&mut wal, &learned).unwrap());
        assert_eq!(wal.syncs(), 1);
        assert!(cuts(&learned, false).is_empty());
    }

    async fn ask(clients: &crate::api::Clients, request: impl FnOnce(Reply) -> Request) -> Bytes {
        let (reply, response) = oneshot::channel();
        clients.send(request(reply)).await.unwrap();
        timeout(WAIT, response).await.unwrap().unwrap()
    }

    async fn info(clients: &crate::api::Clients) -> String {
        String::from_utf8(ask(clients, Request::Info).await.to_vec()).unwrap()
    }

    async fn get(clients: &crate::api::Clients, key: &'static str) -> Bytes {
        ask(clients, |reply| Request::Read {
            db: 0,
            resp3: false,
            argv: vec![
                Bytes::from_static(b"GET"),
                Bytes::from_static(key.as_bytes()),
            ],
            reply,
        })
        .await
    }

    async fn acl_read(clients: &crate::api::Clients, sign_in: bool) -> Bytes {
        ask(clients, |reply| Request::AclRead {
            db: 0,
            argv: [b"ACL".as_slice(), b"GETUSER", b"vr:default"]
                .map(Bytes::from_static)
                .to_vec(),
            reply,
            sign_in,
        })
        .await
    }

    async fn wait_info(clients: &crate::api::Clients, field: &str) {
        timeout(WAIT, async {
            while !info(clients).await.contains(field) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("RING INFO never showed {field}"));
    }

    /// node 1 sends this heartbeat alone and node 0 has handled it. one of the two gives
    /// no vote below its fence, so node 0 has no lease (r7)
    async fn until_heard(clients: &crate::api::Clients, stream: &mut TcpStream, msg: &Msg) {
        let Msg::Heartbeat(beat) = msg else {
            panic!("no heartbeat: {msg:?}");
        };
        let mut beat = beat.clone();
        // RING INFO shows it
        beat.applied = Some(0);
        send_msg(stream, &Msg::Heartbeat(beat)).await;
        wait_info(clients, "peer_applied_1:0\r\n").await;
        assert!(info(clients).await.contains("fenced:1"));
    }

    /// nothing reads it, so it says only that its sender runs
    const NO_RULE: Msg = Msg::LeaveRefused {
        id: valkeyraft_proto::ChangeId {
            origin: 0,
            incarnation: 0,
            seq: 0,
        },
        reason: valkeyraft_core::LeaveRefusal::Pending,
    };

    pub(super) async fn send_msg(stream: &mut TcpStream, msg: &Msg) {
        let payload = postcard::to_allocvec(msg).unwrap();
        stream.write_u32(payload.len() as u32).await.unwrap();
        stream.write_all(&payload).await.unwrap();
    }

    pub(super) async fn read_msg(stream: &mut TcpStream) -> Msg {
        let frame = async {
            let mut payload = vec![0; stream.read_u32().await.unwrap() as usize];
            stream.read_exact(&mut payload).await.unwrap();
            payload
        };
        postcard::from_bytes(&timeout(WAIT, frame).await.unwrap()).unwrap()
    }

    fn node_config(dir: &tempfile::TempDir, peers: Vec<Peer>) -> Config {
        Config {
            cluster_name: "test".into(),
            node_id: 0,
            arbiter: false,
            first_arbiter: None,
            arbiter_backlog_max_mb: 1024,
            client_addr: String::new(),
            peer_addr: "127.0.0.1:0".into(),
            backend_addr: String::new(),
            wal_dir: dir.path().to_path_buf(),
            admin_addr: None,
            control_socket: None,
            fsync: Fsync::Always,
            default_mode: Mode::Quorum,
            apply_reaps: Default::default(),
            debug_faults: false,
            peer_tls: None,
            client_tls: None,
            allow_insecure: Default::default(),
            heartbeat_ms: 50,
            // a peer of a test sends a heartbeat now and then, and a busy host can hold the next one back
            suspect_ms: 60_000,
            lease_ms: 60_000,
            max_skew_ms: 2000,
            max_clients: 256,
            log_format: Default::default(),
            read_pool: 1,
            subscriber_memory_mb: 0,
            drain_delay_ms: 0,
            drain_timeout_ms: 8000,
            request_memory_mb: 512,
            reap_interval_ms: 0,
            reap_batch: 256,
            order: Default::default(),
            password_file: None,
            password_env: None,
            peer_addrs: Default::default(),
            seeds: Vec::new(),
            join: false,
            lifecycle: Default::default(),
            peers,
            members: Vec::new(),
        }
    }

    #[tokio::test]
    async fn sync_log_before_a_flush_survives_power_loss_in_both_modes() {
        use crate::wal::power::Disk;
        // while it serves, and in S4 of a stop
        let ways = [Fsync::Never, Fsync::Always].map(|mode| [(mode, false), (mode, true)]);
        for (mode, leaves) in ways.into_iter().flatten() {
            let root = Disk::start();
            let peers = [1, 2].map(|id| Peer {
                id,
                addr: format!("127.0.0.1:710{id}"),
            });
            let mut config = node_config(&root, peers.into());
            config.fsync = mode;
            let (send, _store) = mpsc::unbounded_channel();
            let mut node = Node::open(
                config.clone(),
                send,
                Arc::new(Failpoints::new(false)),
                Arc::new(Acl::open()),
                Arc::new(Status::new(&config)),
            )
            .await
            .unwrap();
            let record = WalRecord::Decided {
                values: vec![(0, Value::Noop)],
            };
            wal::persist(&mut node.wal, &[Output::Persist(record)]).unwrap();
            let before = node.wal.syncs();
            let (done, synced) = oneshot::channel();
            if leaves {
                let (events, from_store) = mpsc::unbounded_channel();
                events.send(StoreEvent::SyncLog(done)).ok().unwrap();
                node.status.drain.set(super::State::Leaving);
                let left = tokio::spawn(node.leave(from_store));
                synced.await.unwrap();
                left.abort();
                assert!(left.await.unwrap_err().is_cancelled());
            } else {
                node.store(StoreEvent::SyncLog(done)).unwrap();
                node.flush().unwrap();
                synced.await.unwrap();
                assert_eq!(node.wal.syncs(), before + 1);
                drop(node);
            }
            let disk = Disk::lose_power();
            config.wal_dir = disk.path().to_path_buf();
            let (_, core, _) = wal::open(&config, &Status::new(&config)).unwrap();
            assert_eq!(core.cursor(), 1);
        }
    }

    /// an in-memory stand-in for the backend, fed by the actor's Apply requests
    fn spawn_backend(
        mut store: mpsc::UnboundedReceiver<StoreRequest>,
        events: mpsc::UnboundedSender<StoreEvent>,
    ) -> tokio::task::JoinHandle<()> {
        let (log, given) = oneshot::channel();
        let (next, t_eff) = (0, 0);
        let started = StoreEvent::Started { next, t_eff, log };
        events.send(started).unwrap();
        events.send(StoreEvent::Online { marker: None }).unwrap();
        tokio::spawn(async move {
            let mut data = BTreeMap::new();
            let mut given = given.await.ok().map(StoreRequest::Apply);
            while let Some(request) = match given.take() {
                Some(given) => Some(given),
                None => store.recv().await,
            } {
                match request {
                    StoreRequest::Apply(deliveries) => {
                        for Delivery { slot, value, .. } in deliveries {
                            let id = match value {
                                Value::Entry(entry) => {
                                    for cmd in &entry.cmds {
                                        data.insert(cmd[1].clone(), cmd[2].clone());
                                    }
                                    Some(entry.id)
                                }
                                _ => None,
                            };
                            let replies = id.map(|_| AppliedReplies::Backend(vec![OK]));
                            let applied = StoreEvent::Applied {
                                slot,
                                id,
                                replies,
                                t_eff: 0,
                            };
                            events.send(applied).unwrap();
                        }
                    }
                    StoreRequest::Reads { .. } => unreachable!("no test reads several keys"),
                    StoreRequest::Read { argv, reply, .. } => {
                        let response = data.get(&argv[1]).map_or_else(
                            || Bytes::from_static(b"$-1\r\n"),
                            |value: &Bytes| {
                                let text = String::from_utf8_lossy(value);
                                Bytes::from(format!("${}\r\n{text}\r\n", value.len()))
                            },
                        );
                        drop(reply.send(response));
                    }
                    StoreRequest::Watch { .. } | StoreRequest::Broken { .. } => {
                        panic!("unexpected WATCH request")
                    }
                    StoreRequest::Fence { .. } => panic!("unexpected fence request"),
                    StoreRequest::Redirect { .. } => panic!("unexpected redirect request"),
                    StoreRequest::Scanner { .. } => panic!("unexpected scanner request"),
                    StoreRequest::Take(..)
                    | StoreRequest::TakeForPeer { .. }
                    | StoreRequest::LookAtFiles
                    | StoreRequest::Stands(_)
                    | StoreRequest::Install { .. }
                    | StoreRequest::SessionsEnded => panic!("unexpected request for a base file"),
                }
            }
        })
    }

    /// accepts the node's dial of peer id and answers its handshake as a log of the same standing
    pub(super) async fn accept_peer(listener: &TcpListener, id: u8) -> TcpStream {
        welcome_as(listener, id, |_| ()).await
    }

    pub(super) async fn welcome_as(
        listener: &TcpListener,
        id: u8,
        change: impl FnOnce(&mut Head),
    ) -> TcpStream {
        let (link, answer) = offers(listener, id, change).await;
        assert_eq!(answer, Hello::Confirm);
        link
    }

    pub(super) fn change(expects: u32, op: valkeyraft_proto::Op) -> Value {
        let id = valkeyraft_proto::ChangeId {
            origin: 1,
            incarnation: 1,
            seq: expects.into(),
        };
        Value::Config(valkeyraft_proto::ConfigChange { id, expects, op })
    }

    /// the hello of peer `id` with this change, and what the node says to it
    pub(super) async fn offers(
        listener: &TcpListener,
        id: u8,
        change: impl FnOnce(&mut Head),
    ) -> (TcpStream, Hello) {
        let (mut link, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
        let Hello::Hello(mut head) = hello::read(&mut link).await.unwrap() else {
            panic!("expected Hello")
        };
        assert_eq!(head.to, u16::from(id));
        head.to = head.from;
        head.from = u16::from(id);
        head.uid = u64::from(id);
        change(&mut head);
        head.build = format!("build of\n{id}");
        hello::write(
            &mut link,
            &Hello::Welcome {
                head,
                state: "member".into(),
            },
        )
        .await
        .unwrap();
        let answer = hello::read(&mut link).await.unwrap();
        (link, answer)
    }

    #[tokio::test]
    async fn a_join_shows_only_synced_votes() {
        let dir = tempfile::tempdir().unwrap();
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = node_config(
            &dir,
            vec![
                Peer {
                    id: 1,
                    addr: a.local_addr().unwrap().to_string(),
                },
                Peer {
                    id: 2,
                    addr: b.local_addr().unwrap().to_string(),
                },
            ],
        );
        wal::tests::seed_identity(&config);
        let (send, _store) = mpsc::unbounded_channel();
        let status = Arc::new(Status::new(&config));
        let mut node = Node::open(
            config.clone(),
            send,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status.clone(),
        )
        .await
        .unwrap();
        assert_eq!(node.head.borrow().uid, 7);
        let (mut one, mut two) = tokio::join!(accept_peer(&a, 1), accept_peer(&b, 2));
        install_next_link(&mut node).await;
        install_next_link(&mut node).await;
        node.publish();
        let shown = |status: &Status| {
            let all: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
            ["uid", "lineage", "born", "votes", "fence"].map(|name| all[name].clone())
        };
        let null = serde_json::Value::Null;
        let before = [
            "0000000000000007".into(),
            null.clone(),
            false.into(),
            0.into(),
            null,
        ];
        assert_eq!(shown(&status), before);
        // a reader that goes on over the join finds the state before it or the one after it
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let (reads, read) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut seen = Vec::new();
            while matches!(
                stopped.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ) {
                let now = shown(&status);
                if seen.last() != Some(&now) {
                    seen.push(now);
                }
                let _ = reads.send(());
            }
            seen
        });
        read.recv_timeout(WAIT).unwrap();
        node.tick();
        node.collect_outputs();
        node.flush().unwrap();
        for link in [&mut one, &mut two] {
            answer_join(link).await;
            let event = next_event(&mut node).await;
            node.peer(event).unwrap();
        }
        assert_eq!(node.head.borrow().link.unwrap().votes, 0);
        node.collect_outputs();
        node.flush().unwrap();
        node.publish();
        // the second one of these began after the publish
        while read.try_recv().is_ok() {}
        (0..2).for_each(|_| read.recv_timeout(WAIT).unwrap());
        stop.send(()).unwrap();
        let seen = reader.join().unwrap();
        let head = node.head.borrow().clone();
        assert!(head.joined && head.link.unwrap().votes > 0);
        let lineage = node.core.birth().unwrap().lineage("test");
        assert_eq!(head.lineage, Some(lineage));
        let after = [
            "0000000000000007".into(),
            format!("{:032x}", u128::from_be_bytes(lineage)).into(),
            head.born.into(),
            head.link.unwrap().votes.into(),
            node.core.fence().into(),
        ];
        assert_eq!(seen, [before, after]);
        drop(node);
        until_free(&config.wal_dir);
        let (_, _, disk) = wal::open(&config, &Status::new(&config)).unwrap();
        assert_eq!(disk.header.lineage, head.lineage);
        assert_eq!(disk.header.votes, head.link.unwrap().votes);
    }

    pub(super) fn heartbeat(peer: NodeId, accepted: Option<u64>, witness: bool) -> Msg {
        Msg::Heartbeat(Heartbeat {
            uid: peer.into(),
            max_seen: accepted,
            accepted,
            witness,
            joined: witness,
            fence: witness.then_some(0),
            born: witness,
            wall_ms: super::wall_ms(),
            ..Heartbeat::default()
        })
    }

    /// the other nodes, with one log each for ever, open their links
    pub(super) fn meets(
        node: &mut Node,
        peers: &[NodeId],
        lineage: Option<valkeyraft_proto::Lineage>,
    ) {
        for &peer in peers {
            let life = Life {
                uid: peer.into(),
                joined: lineage.is_some(),
                born: lineage.is_some(),
                first: node.core.life().first,
                lineage,
            };
            node.core.on_hello(node.now_ms(), peer, life).unwrap();
        }
    }

    /// the birth of this node with the other ones, which then say these words on open links
    pub(super) fn joins(node: &mut Node, beats: &[(NodeId, Msg)]) {
        let now = node.now_ms();
        let peers: Vec<NodeId> = beats.iter().map(|(peer, _)| *peer).collect();
        meets(node, &peers, None);
        node.core.tick(now);
        node.collect_outputs();
        let birth = asked(node).expect("a question");
        let birth = birth.lineage(&node.config.cluster_name);
        for &peer in &peers {
            node.core.on_message(now, peer, Msg::JoinAck { birth });
        }
        meets(node, &peers, Some(birth));
        for (peer, beat) in beats {
            node.core.on_message(now, *peer, beat.clone());
        }
        assert!(node.core.life().born);
        node.collect_outputs();
    }

    /// the peer reads up to the question of the node and answers it
    async fn answer_join(stream: &mut TcpStream) {
        let ask = timeout(WAIT, async {
            loop {
                let mut frame = vec![0; stream.read_u32().await.unwrap() as usize];
                stream.read_exact(&mut frame).await.unwrap();
                if let Msg::Join { birth } = postcard::from_bytes(&frame).unwrap() {
                    return birth;
                }
            }
        });
        let birth = ask.await.expect("a question").lineage("test");
        send_msg(stream, &Msg::JoinAck { birth }).await;
    }

    pub(super) fn asked(node: &Node) -> Option<Birth> {
        node.outputs.iter().find_map(|out| match out {
            Output::Send {
                msg: Msg::Join { birth },
                ..
            } => Some(birth.clone()),
            _ => None,
        })
    }

    /// a12: the process ends after each step of a join. nobody was asked before the log says so, the join goes
    /// on with the same list from any of them, and `Joined` stands beside its lineage or not at all
    #[tokio::test]
    async fn a_join_begins_again_after_a_crash_at_each_step() {
        for step in 0..=5 {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let config = peer_test_config(&dir, &peer).await;
            let mut node = open(config.clone()).await;
            let uid = node.head.borrow().uid;
            let mut birth = None;
            for next in 1..=step {
                match next {
                    // every condition holds, and the list waits for its write
                    1 => {
                        meets(&mut node, &[1, 2], None);
                        node.tick();
                        node.collect_outputs();
                        birth = asked(&node);
                        assert!(birth.is_some());
                    }
                    2 | 5 => node.flush().unwrap(),
                    3 | 4 => {
                        let birth = birth.as_ref().unwrap().lineage("test");
                        let answer = Msg::JoinAck { birth };
                        node.core.on_message(node.now_ms(), next - 2, answer);
                        node.collect_outputs();
                        assert_eq!(node.core.fence().is_some(), next == 4);
                    }
                    _ => unreachable!(),
                }
            }
            drop(node);
            until_free(&config.wal_dir);

            let mut node = open(config).await;
            assert_eq!(node.head.borrow().uid, uid);
            let written = birth.as_ref().filter(|_| step >= 2);
            assert_eq!(node.core.birth(), written, "step {step}");
            node.publish();
            let shown: serde_json::Value = serde_json::from_str(&node.status.json()).unwrap();
            assert_eq!(shown["birth"].is_object(), step >= 2, "step {step}");
            let head = node.head.borrow().clone();
            assert_eq!(head.joined, step == 5);
            assert_eq!(head.lineage.is_some(), step == 5);
            if step < 5 {
                assert_eq!(node.core.fence(), None);
                meets(&mut node, &[1, 2], None);
                node.tick();
                node.collect_outputs();
                let list = |out: &Output| matches!(out, Output::Remember(PeerRecord::Birth(_)));
                assert_eq!(node.outputs.iter().any(list), step < 2, "one for each log");
                assert!(asked(&node).is_some());
            } else {
                assert_eq!(node.core.fence(), Some(0));
            }
        }
    }

    /// a stop asks for no join from S3 on. what was asked before it can end in it, and is whole then
    #[tokio::test]
    async fn no_question_for_a_join_from_s3_on() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = peer_test_config(&dir, &peer).await;
        let mut node = open(config.clone()).await;
        meets(&mut node, &[1, 2], None);
        node.status.drain.set(super::State::Settling);
        node.tick();
        node.collect_outputs();
        assert_eq!(asked(&node), None);
        assert_eq!(node.core.birth(), None);

        node.status.drain.set(super::State::Closing);
        node.tick();
        node.collect_outputs();
        let birth = asked(&node).unwrap().lineage("test");
        node.flush().unwrap();
        node.status.drain.set(super::State::Settling);
        for peer in [1, 2] {
            let answer = Msg::JoinAck { birth };
            node.peer_message(node.now_ms(), Arrival::now(), peer, 0, answer);
        }
        node.collect_outputs();
        node.flush().unwrap();
        assert_eq!(node.core.fence(), Some(0));
        drop(node);
        until_free(&config.wal_dir);
        assert_eq!(open(config).await.core.fence(), Some(0));
    }

    /// a12 at the peer: its answer leaves after the sync of its own list, in the same pass
    #[tokio::test]
    async fn the_answer_to_a_join_leaves_after_its_record() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = peer_test_config(&dir, &peer).await;
        for flushed in [false, true] {
            let mut node = open(config.clone()).await;
            assert_eq!(node.core.birth(), None);
            let birth = Birth {
                first: node.core.life().first.unwrap(),
                uids: vec![(0, node.head.borrow().uid), (1, 1), (2, 2)],
            };
            meets(&mut node, &[1, 2], None);
            let question = Msg::Join {
                birth: birth.clone(),
            };
            node.core.on_message(node.now_ms(), 1, question);
            node.collect_outputs();
            let answered = |node: &Node| {
                let answer = |out: &Output| {
                    matches!(
                        out,
                        Output::Send {
                            to: 1,
                            msg: Msg::JoinAck { .. },
                            ..
                        }
                    )
                };
                node.outputs.iter().any(answer)
            };
            assert!(!answered(&node));
            if flushed {
                node.flush().unwrap();
                assert!(answered(&node));
            }
            drop(node);
            until_free(&config.wal_dir);
            let (_, core, _) = wal::open(&config, &Status::new(&config)).unwrap();
            assert_eq!(core.birth(), flushed.then_some(&birth));
            until_free(&config.wal_dir);
        }
    }

    /// the node closes its links itself, and the core knows that what came over them ended with them
    #[tokio::test]
    async fn a_reset_of_the_links_ends_what_the_peers_said_on_them() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.sign_in.ready = true;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        let beat = Msg::Heartbeat(Heartbeat {
            uid: 1,
            born: true,
            joined: true,
            fence: Some(0),
            applied: Some(3),
            ..Heartbeat::default()
        });
        send_msg(&mut link, &beat).await;
        let event = next_event(&mut node).await;
        node.peer(event).unwrap();
        assert_eq!(node.core.peer_applied(1), Some(3));
        node.reset_links("test");
        assert_eq!(node.core.peer_applied(1), None);
        // the lease outlives the break
        assert!(node.core.has_quorum(node.now_ms()));
    }

    /// a12: a voter id belongs to one log. another one with the id of node 1 gets no link and hears nothing, and
    /// the named one still has its place
    #[tokio::test]
    async fn another_log_of_a_peer_gets_no_link() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        // else the first pass reopens the links
        node.sign_in.ready = true;
        let empty = |head: &mut Head| {
            (head.uid, head.joined, head.born, head.lineage) = (77, false, false, None);
        };
        let (_other, answer) = offers(&peer, 1, empty).await;
        let Hello::Refused { reason, facts, .. } = answer else {
            panic!("another log has a link")
        };
        assert_eq!(reason, "lost_log");
        let lineage = node.head.borrow().lineage;
        let named = Some(1);
        assert_eq!(facts, hello::Facts::LostLog { named, lineage });
        let _named = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        assert!(node.links.contains_key(&1));
    }

    /// review 1: reset_links retires the connections, but a LinkUp and a heartbeat read on one of
    /// them can already wait in the event queue. dispatched after the reset they install no link and
    /// refresh no lease (core last_heard, so the quorum); a LinkDown of the retired connection does
    /// not tear down the link of the new one, whose frames count
    #[tokio::test]
    async fn events_of_a_retired_connection_change_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = joined_node(&dir, &peer).await;
        let beat = heartbeat(1, None, true);

        // queued, not yet dispatched: the old connection's LinkUp and a heartbeat read on it
        let mut old = accept_peer(&peer, 1).await;
        let link_up = next_event(&mut node).await;
        send_msg(&mut old, &beat).await;
        let frame = next_event(&mut node).await;
        assert!(matches!(frame, PeerEvent::Frame { generation: 0, .. }));
        send_msg(
            &mut old,
            &Msg::Propose {
                ring: 0,
                slot: 1,
                skip_from: 0,
                value: value(128 * 1024),
            },
        )
        .await;
        let decoded = next_event(&mut node).await;
        assert!(matches!(decoded, PeerEvent::Decoded { generation: 0, .. }));
        node.reset_links("test");
        node.peer(link_up).unwrap();
        assert!(node.links.is_empty(), "a retired link was installed");
        node.peer(frame).unwrap();
        node.peer(decoded).unwrap();
        assert!(node.core.max_accepted().is_none());
        assert!(
            !node.core.has_quorum(node.now_ms()),
            "a retired heartbeat refreshed the lease"
        );

        // the new connection; the old one's LinkDown leaves its link alone
        let mut new = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        assert_eq!(node.links.get(&1).map(|l| l.generation()), Some(1));
        node.peer(PeerEvent::LinkDown {
            peer: 1,
            generation: 0,
        })
        .unwrap();
        assert!(
            node.links.contains_key(&1),
            "a retired LinkDown closed the new link"
        );
        send_msg(&mut new, &beat).await;
        let frame = next_event(&mut node).await;
        node.peer(frame).unwrap();
        assert!(
            node.core.has_quorum(node.now_ms()),
            "the live heartbeat counts"
        );
        node.peer(PeerEvent::LinkDown {
            peer: 1,
            generation: 1,
        })
        .unwrap();
        assert!(node.links.is_empty());
    }

    #[tokio::test]
    async fn a_frame_without_a_rule_is_ignored_and_a_run_of_noops_counts() {
        for body_len in [1, 128 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = peer_test_node(&dir, &peer).await;
            let mut stream = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            // a message that has no rule as a whole is ignored, and the link stays
            send_msg(&mut stream, &NO_RULE).await;
            let frame = next_event(&mut node).await;
            node.peer(frame).unwrap();
            assert!(node.links.contains_key(&1));

            let control = Value::Control {
                kind: 1,
                body: Bytes::from(vec![1; body_len]),
            };
            let msg = Msg::Entries {
                entries: vec![(0, control)],
                noops: Vec::new(),
            };
            send_msg(&mut stream, &msg).await;
            let frame = next_event(&mut node).await;
            assert_eq!(
                matches!(frame, PeerEvent::Decoded { .. }),
                body_len >= crate::transport::LARGE_FRAME
            );
            node.peer(frame).unwrap();
            assert!(node.links.contains_key(&1));
            assert_eq!(node.core.cursor(), 1);
            send_msg(
                &mut stream,
                &Msg::Entries {
                    entries: vec![],
                    noops: vec![(1, 2)],
                },
            )
            .await;
            let frame = next_event(&mut node).await;
            node.peer(frame).unwrap();
            assert!(node.links.contains_key(&1));
            assert_eq!(node.core.cursor(), 2);
        }
    }

    #[tokio::test]
    async fn both_frame_sizes_preserve_the_control_and_keep_the_other_guards() {
        for size in [1, 256 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = peer_test_node(&dir, &peer).await;
            let mut stream = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            let value = Value::Control {
                kind: 77,
                body: vec![1; size].into(),
            };
            for noops in [vec![], vec![(3, 4)]] {
                send_msg(
                    &mut stream,
                    &Msg::Entries {
                        entries: vec![(1, value.clone())],
                        noops,
                    },
                )
                .await;
                let event = next_event(&mut node).await;
                assert_eq!(
                    matches!(event, PeerEvent::Decoded { .. }),
                    size >= crate::transport::LARGE_FRAME
                );
                node.peer(event).unwrap();
                assert!(node.links.contains_key(&1));
                assert_eq!(node.core.max_seen(), Some(1));
                assert_eq!(node.core.cursor(), 0);
            }
            let (send, mut received) = mpsc::unbounded_channel();
            node.to_store = send;
            node.core.on_message(
                0,
                1,
                Msg::Entries {
                    entries: vec![
                        (0, Value::Noop),
                        (2, Value::Entry(entry(1, &["SET", "later", "v"]).into())),
                    ],
                    noops: vec![],
                },
            );
            node.collect_outputs();
            let error = node.flush().unwrap_err().to_string();
            assert!(
                error.contains("unknown control kind 77 at slot 1"),
                "{error}"
            );
            while let Ok(StoreRequest::Apply(deliveries)) = received.try_recv() {
                assert!(deliveries.iter().all(|d| d.slot < 1));
            }
        }
    }

    /// review 1, the reviewer's path: a LinkUp queued from a connection open before the quorum loss renews
    /// nothing. the pass that has emptied the queue finds the loss and closes that link too
    #[tokio::test]
    async fn a_link_up_queued_before_a_quorum_loss_leaves_no_link() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let _old = accept_peer(&peer, 1).await;
        let link_up = next_event(&mut node).await;
        lose_quorum(&mut node);
        node.peer(link_up).unwrap();
        node.finish_pass(&mut Vec::new()).unwrap();
        assert!(node.links.is_empty() && !node.quorum_held);
    }

    /// the same for a heartbeat read on a link installed before the loss
    #[tokio::test]
    async fn a_heartbeat_queued_before_a_quorum_loss_refreshes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        send_msg(&mut link, &heartbeat(1, None, true)).await;
        let frame = next_event(&mut node).await;
        lose_quorum(&mut node);
        node.peer(frame).unwrap();
        assert!(node.links.is_empty(), "the loss closed the link");
        assert!(
            !node.core.has_quorum(node.now_ms()),
            "a heartbeat of a link retired by the loss refreshed the lease"
        );
    }

    /// r7: this node stood still, and a heartbeat waited for it. the lease reaches from the last one to the
    /// arrival of this one, so nothing is lost, and from there on it lasts as long as if nobody had waited.
    /// a gap that is longer than the lease is a loss, also when it lies in the past
    #[tokio::test]
    async fn a_heartbeat_that_waited_renews_the_lease_from_its_arrival() {
        for (last, held) in [(240_000, true), (239_999, false)] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = joined_node(&dir, &peer).await;
            assert_eq!(node.config.lease_ms, 60_000);
            let mut link = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            node.start -= Duration::from_secs(600);
            node.core.on_message(last, 1, heartbeat(1, None, true));
            node.ready_once = true;
            node.quorum_held = true;
            send_msg(&mut link, &heartbeat(1, None, true)).await;
            let mut frame = next_event(&mut node).await;
            let PeerEvent::Frame { arrival, .. } = &mut frame else {
                panic!("expected a frame");
            };
            arrival.came = node.start + Duration::from_millis(299_990);
            arrival.read = node.start + Duration::from_millis(300_000);
            node.peer(frame).unwrap();
            assert_eq!(node.links.contains_key(&1), held);
            assert_eq!(node.core.has_quorum(359_990), held);
            assert!(!node.core.has_quorum(359_991));
        }
    }

    /// a15: a turn waits for the disk. meanwhile the tick comes due, and a proposal of the peer, the store and
    /// a client wait too. the next turn starts with the tick, so its heartbeat goes out before the vote on
    /// that proposal. a choice by chance takes the tick first in one of five turns
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tick_that_is_due_comes_before_all_that_waits() {
        for _ in 0..8 {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = joined_node(&dir, &peer).await;
            let (to_store, _backend) = mpsc::unbounded_channel();
            node.to_store = to_store;
            let mut link = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            // the record of the peer's life needs a sync, which no pipe has
            node.flush().unwrap();
            let (mut disk, slow) = piped_wal(Fsync::Never);
            node.wal = slow;
            let propose = |slot, bytes| Msg::Propose {
                ring: 0,
                slot,
                skip_from: slot,
                value: value(bytes),
            };
            // more than the pipe holds
            send_msg(&mut link, &propose(1, 100 * 1024)).await;
            while node.transport.waiting() == 0 {
                sleep(Duration::from_millis(1)).await;
            }
            let (events, from_store) = mpsc::unbounded_channel();
            let (requests, clients) = crate::api::clients(1);
            let actor = tokio::spawn(serve(node, clients, from_store));
            tokio::task::block_in_place(|| disk.read_exact(&mut [0])).unwrap();
            // from here on the first turn takes nothing more
            send_msg(&mut link, &propose(4, 8)).await;
            events.send(StoreEvent::Loading(false)).unwrap();
            let (reply, _answer) = oneshot::channel();
            requests.try_send(Request::Check(reply)).unwrap();
            sleep(Duration::from_millis(100)).await;
            std::thread::spawn(move || std::io::copy(&mut disk, &mut std::io::sink()));

            let mut beats = 0;
            loop {
                match read_msg(&mut link).await {
                    Msg::Heartbeat(_) => beats += 1,
                    Msg::Accepted { slot: 1, .. } => beats = 0,
                    Msg::Accepted { slot: 4, .. } => break,
                    _ => {}
                }
            }
            assert!(
                beats > 0,
                "the vote on slot 4 went out before the heartbeat"
            );
            actor.abort();
        }
    }

    /// r7: a heartbeat waits behind more frames than the rounds of a pass take. the pass takes it too, unless its
    /// bytes are used up
    #[tokio::test]
    async fn a_pass_leaves_no_heartbeat_behind_a_backlog() {
        for (gathered, taken) in [(0, true), (super::GATHER_BYTES, false)] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = joined_node(&dir, &peer).await;
            let mut link = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            let backlog = 3 * super::BATCH_ROUNDS;
            for _ in 0..backlog {
                send_msg(&mut link, &NO_RULE).await;
            }
            send_msg(&mut link, &heartbeat(1, None, true)).await;
            while node.transport.waiting() <= backlog {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            node.batch_bytes = gathered;
            node.finish_pass(&mut Vec::new()).unwrap();
            assert_eq!(node.transport.waiting() == 0, taken);
            assert_eq!(node.core.has_quorum(node.now_ms()), taken);
        }
    }

    /// the peers fill each turn, the one of a tick too. the store, with a request for a sync, and a client have
    /// their look in each turn all the same
    #[tokio::test]
    async fn a_stream_of_the_peers_leaves_a_look_for_the_store_and_the_clients() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = joined_node(&dir, &peer).await;
        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        // the transport decodes no more large ones ahead
        const FRAMES: usize = 2;
        for _ in 0..FRAMES {
            let entries = vec![(0, value(super::GATHER_BYTES))];
            let noops = Vec::new();
            send_msg(&mut link, &Msg::Entries { entries, noops }).await;
        }
        while node.transport.waiting() < FRAMES {
            sleep(Duration::from_millis(1)).await;
        }
        let (events, mut from_store) = mpsc::unbounded_channel();
        let (requests, mut clients) = crate::api::clients(1);
        let mut controls = Vec::new();
        // the first tick is due at once, the second one never
        let mut tick = super::interval(Duration::from_secs(600));
        for taken in [1, 2] {
            let (done, mut synced) = oneshot::channel();
            events.send(StoreEvent::SyncLog(done)).unwrap();
            let (reply, mut answer) = oneshot::channel();
            requests.try_send(Request::Check(reply)).unwrap();
            let turn = node.take_turn(&mut tick, &mut clients, &mut from_store, &mut controls);
            assert!(turn.await.unwrap());
            assert_eq!(node.transport.waiting(), FRAMES - taken);
            synced.try_recv().unwrap();
            answer.try_recv().unwrap();
        }
    }

    /// a node whose lease of the word of node 1 ended 100 ms ago, a write of it that waits, and the next
    /// heartbeat of node 1 as if it had come `ago` ms before now
    async fn expired(
        dir: &tempfile::TempDir,
        peer: &TcpListener,
        ago: u64,
    ) -> (Node, oneshot::Receiver<Bytes>, PeerEvent, TcpStream) {
        let mut node = serving_node(dir, peer).await;
        let (request, response, _notified) = set_request();
        node.client(request).unwrap();
        node.quorum_held = true;
        let mut link = accept_peer(peer, 1).await;
        install_next_link(&mut node).await;
        node.start -= Duration::from_secs(600);
        let now = node.now_ms();
        let lease = node.config.lease_ms;
        let word = heartbeat(1, None, true);
        node.core
            .on_message_at(now, now - lease - 100, 1, word.clone());
        send_msg(&mut link, &word).await;
        let mut beat = next_event(&mut node).await;
        let PeerEvent::Frame { arrival, .. } = &mut beat else {
            panic!("expected a frame: {beat:?}");
        };
        let at = node.start + Duration::from_millis(now - ago);
        (arrival.came, arrival.read) = (at, at);
        assert!(!node.core.has_quorum(node.now_ms()));
        (node, response, beat, link)
    }

    /// r7: a link ends, or an event of an old one waits, while the heartbeat that proves the lease waits too. the
    /// order in the queue changes nothing, and neither hides a real gap
    #[tokio::test]
    async fn the_end_of_a_link_is_no_gap_of_the_lease() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for (ago, held) in [(200, true), (50, false)] {
            for down_first in [true, false] {
                for (ends, old) in [(1, 1), (2, 0)] {
                    let (mut node, mut response, beat, _link) = expired(&dir, &peer, ago).await;
                    let generation = node.links[&1].generation().wrapping_sub(old);
                    let down = PeerEvent::LinkDown {
                        peer: ends,
                        generation,
                    };
                    let events = if down_first {
                        [down, beat]
                    } else {
                        [beat, down]
                    };
                    for event in events {
                        node.peer(event).unwrap();
                    }
                    let what = format!("{ago} {down_first} {ends}");
                    assert_eq!(node.core.has_quorum(node.now_ms()), held, "{what}");
                    assert_eq!(node.quorum_held, held, "{what}");
                    match held {
                        true => assert!(response.try_recv().is_err(), "{what}"),
                        false => assert_eq!(response.try_recv().unwrap(), FENCED, "{what}"),
                    }
                    let wal = node.config.wal_dir.clone();
                    drop(node);
                    until_free(&wal);
                    std::fs::remove_dir_all(&wal).unwrap();
                }
            }
        }
    }

    /// r6, r7: `Leaving` ends the lease of a node that hears nobody else, although a heartbeat came right before
    /// and another one waits behind. the next link to a node that is still in S4 brings nothing back, before
    /// something is heard on it
    #[tokio::test]
    async fn a_peer_that_leaves_is_silent_until_its_next_life_speaks() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = joined_node(&dir, &peer).await;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        let beat = heartbeat(1, None, true);
        for msg in [&beat, &Msg::Leaving, &beat] {
            send_msg(&mut link, msg).await;
        }
        while node.transport.waiting() < 3 {
            sleep(Duration::from_millis(1)).await;
        }
        let heard = |node: &Node| {
            let view = node.core.view().contains(&1);
            let contact = node.status.members().1[0].contact;
            let clock = node.status.peer_inside_lease(1, node.status.now());
            [
                view,
                node.core.has_quorum(node.now_ms()),
                contact.is_some(),
                clock,
            ]
        };
        let event = next_event(&mut node).await;
        node.peer(event).unwrap();
        assert_eq!(heard(&node), [true; 4]);
        for _ in 0..2 {
            let event = next_event(&mut node).await;
            node.peer(event).unwrap();
            node.tick();
            assert_eq!(heard(&node), [false; 4]);
        }
        assert!(node.links.is_empty());

        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        node.tick();
        assert!(node.links.contains_key(&1));
        assert_eq!(heard(&node), [false; 4]);
        // it stops again before it has said anything else. that frame is no sign of life where it waits either
        send_msg(&mut link, &Msg::Leaving).await;
        while node.transport.waiting() < 1 {
            sleep(Duration::from_millis(1)).await;
        }
        node.tick();
        assert_eq!(heard(&node), [false; 4]);
        let event = next_event(&mut node).await;
        node.peer(event).unwrap();
        assert_eq!(heard(&node), [false; 4]);

        let mut link = welcome_as(&peer, 1, |head| (head.joined, head.born) = (true, true)).await;
        install_next_link(&mut node).await;
        send_msg(&mut link, &beat).await;
        let event = next_event(&mut node).await;
        node.peer(event).unwrap();
        assert_eq!(heard(&node), [true; 4]);
    }

    /// r6: the hello of a node without a log waited for longer than suspect_ms. it is no sign of life now
    #[tokio::test]
    async fn a_hello_counts_from_the_answer_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&dir, &peer).await;
        config.suspect_ms = 200;
        let mut node = open(config).await;
        node.tick();
        let _link = welcome_as(&peer, 1, |head| (head.joined, head.born) = (false, false)).await;
        let link_up = next_event(&mut node).await;
        std::thread::sleep(Duration::from_millis(250));
        node.peer(link_up).unwrap();
        assert!(node.links.contains_key(&1) && !node.core.view().contains(&1));
    }

    /// r7: the queue of the actor is full, and the heartbeat that proves the lease waits with the reader of its
    /// link. the actor empties the queue before the reader can go on
    #[tokio::test]
    async fn a_reader_with_a_frame_in_hand_tells_before_a_loss_of_the_lease_is_declared() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        node.start -= Duration::from_secs(600);
        let word = heartbeat(1, None, true);
        let room = node.transport.room();
        // the reader has the last one of them in hand, and the heartbeat is still in the socket
        for _ in 0..=room {
            send_msg(&mut link, &NO_RULE).await;
        }
        send_msg(&mut link, &word).await;
        while node.transport.waiting() < room {
            sleep(Duration::from_millis(1)).await;
        }
        // the reader has seen the heartbeat, and nothing after it
        sleep(Duration::from_millis(100)).await;
        let last = node.now_ms();
        let lease = node.config.lease_ms;
        node.core.on_message_at(last, last - lease + 1000, 1, word);
        let (request, mut response, _notified) = set_request();
        node.client(request).unwrap();
        node.quorum_held = true;
        // the lease ends after the request, however long this thread stood still between them
        node.start -= Duration::from_millis(1010);

        let mut controls = Vec::new();
        let (request, mut late, _notified) = set_request();
        node.collect_request(request.into(), &mut controls).unwrap();
        node.finish_pass(&mut Vec::new()).unwrap();
        assert_eq!(node.transport.waiting(), 0);
        assert!(!node.core.has_quorum(node.now_ms()));
        assert!(response.try_recv().is_err() && node.quorum_held);
        for _ in 0..2 {
            let event = next_event(&mut node).await;
            node.peer(event).unwrap();
        }
        // the command that came in between was not refused either
        node.finish_pass(&mut controls).unwrap();
        assert!(node.core.has_quorum(node.now_ms()) && node.quorum_held);
        assert!(response.try_recv().is_err() && late.try_recv().is_err());

        // nothing comes any more. the reader says so, and then the loss is real
        let word = heartbeat(1, None, true);
        let now = node.now_ms();
        node.start -= Duration::from_secs(600);
        node.core.on_message_at(now, now, 1, word);
        sleep(Duration::from_millis(100)).await;
        node.finish_pass(&mut Vec::new()).unwrap();
        assert_eq!(response.try_recv().unwrap(), FENCED);
        assert_eq!(late.try_recv().unwrap(), FENCED);
        assert!(!node.quorum_held);
    }

    /// r7: the lease has run out while an event waits. a reply that is ready is neither sent nor refused before
    /// the queue is empty, and no client is admitted
    #[tokio::test]
    async fn the_queue_tells_before_a_loss_of_the_lease_is_declared() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (request, mut response, _notified) = set_request();
        node.client(request).unwrap();
        for pending in node.pending.values_mut() {
            pending.chosen = true;
            pending.local_reply = Some((0, AppliedReplies::Backend(vec![OK])));
        }
        node.quorum_held = true;
        node.start -= Duration::from_secs(600);
        let _link = accept_peer(&peer, 1).await;
        while node.transport.waiting() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        node.finish_waiters(false);
        node.refresh_readiness();
        assert!(response.try_recv().is_err() && node.quorum_held);
        assert_eq!(node.admission().unwrap(), FENCED);

        node.finish_pass(&mut Vec::new()).unwrap();
        assert_eq!(response.try_recv().unwrap(), FENCED);
        assert!(!node.quorum_held);
    }

    /// r6: the frames that wait for this node keep their sender in its view
    #[tokio::test]
    async fn a_frame_that_waits_keeps_its_sender_in_the_view() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        node.tick();
        node.start -= Duration::from_secs(600);
        node.tick();
        assert!(!node.core.view().contains(&1));
        send_msg(&mut link, &heartbeat(1, None, true)).await;
        while node.transport.waiting() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        node.tick();
        assert!(node.core.view().contains(&1));
    }

    #[tokio::test]
    async fn a_pop_refused_by_the_core_is_retired_before_fencing_replies() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        // the peers still supply clock samples but no longer count towards the voting lease
        let now = node.now_ms();
        for peer in [1, 2] {
            node.peer_message(now, Arrival::now(), peer, 0, heartbeat(peer, None, false));
        }
        assert!(!node.core.has_quorum(now));
        let (start, started) = oneshot::channel();
        let (reply, response) = oneshot::channel();
        let (applied, slot) = oneshot::channel();
        // the lease was lost after the earlier node admission check
        node.submit(
            Request::Submit {
                db: 0,
                resp3: false,
                mode: Mode::Quorum,
                kind: EntryKind::Cmd,
                commands: vec![Command::new(
                    ["BLPOP", "k", "0"].map(Bytes::from).to_vec(),
                    0,
                )],
                watch: vec![],
                reply,
                applied,
                early: Arc::default(),
                retry_eval: None,
                boundary: None,
                candidates: Default::default(),
                registration: None,
                read_admission: None,
            },
            None,
            Some(PopStart {
                waiter: 1,
                deadline: None,
                start,
            }),
        )
        .unwrap();
        assert!(started.await.is_ok());
        node.finish_waiters(false);
        assert_eq!(response.await.unwrap(), NOT_PROPOSED);
        assert_eq!(slot.await.unwrap(), None);
        assert!(node.pending.is_empty());
        assert!(
            crate::metrics::text(&node.status)
                .contains("valkeyraft_write_seconds_count{mode=\"quorum\"} 0\n")
        );
    }

    #[tokio::test]
    async fn a_permission_change_during_preparation_requires_a_new_judgment() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let (reply, response) = oneshot::channel();
        let (applied, slot) = oneshot::channel();
        let retry = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let request = Request::Submit {
            db: 0,
            resp3: false,
            mode: Mode::Quorum,
            kind: EntryKind::Cmd,
            commands: vec![Command::Plain(["SET", "k", "v"].map(Bytes::from).to_vec())],
            watch: vec![],
            reply,
            applied,
            early: Arc::default(),
            retry_eval: None,
            candidates: Default::default(),
            boundary: None,
            registration: None,
            read_admission: None,
        };
        let seq = node.sequence;
        node.submit(
            Request::Prepared {
                generation: node.acl.generation().wrapping_sub(1),
                retry: retry.clone(),
                request: Box::new(request),
            },
            None,
            None,
        )
        .unwrap();
        assert!(response.await.unwrap().is_empty());
        assert_eq!(slot.await.unwrap(), None);
        assert!(retry.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(node.sequence, seq);
        assert!(node.pending.is_empty());
    }

    /// the channel to the store wakes it inside of `send`, so it looks before the actor goes on
    struct LooksAtTheLog {
        requests: std::sync::Mutex<mpsc::UnboundedReceiver<StoreRequest>>,
        config: Config,
        /// each request with its slots: whether a start at that moment knows the decision
        seen: std::sync::Mutex<Vec<Vec<(Slot, bool)>>>,
    }

    impl std::task::Wake for LooksAtTheLog {
        fn wake(self: Arc<Self>) {
            let waker = Arc::clone(&self).into();
            let mut context = std::task::Context::from_waker(&waker);
            let mut requests = self.requests.lock().unwrap();
            while let std::task::Poll::Ready(Some(request)) = requests.poll_recv(&mut context) {
                let StoreRequest::Apply(deliveries) = request else {
                    continue;
                };
                let core = self.starts();
                let decided: BTreeMap<_, _> = core.decided(core.base()).collect();
                let known = |d: &Delivery| (d.slot, decided.get(&d.slot) == Some(&&d.value));
                let slots = deliveries.iter().map(known).collect();
                self.seen.lock().unwrap().push(slots);
            }
        }
    }

    impl LooksAtTheLog {
        /// from the files as a killed node leaves them
        fn starts(&self) -> Core {
            let copy = tempfile::tempdir().unwrap();
            let config = Config {
                wal_dir: copy.path().join("wal"),
                ..self.config.clone()
            };
            for part in ["log", "bases"] {
                let to = config.wal_dir.join(part);
                std::fs::create_dir_all(&to).unwrap();
                for file in std::fs::read_dir(self.config.wal_dir.join(part)).unwrap() {
                    let file = file.unwrap();
                    std::fs::copy(file.path(), to.join(file.file_name())).unwrap();
                }
            }
            wal::open(&config, &Status::new(&config)).unwrap().1
        }
    }

    fn decides(node: &mut Node, entries: Vec<(Slot, Value)>) {
        let noops = Vec::new();
        node.core
            .on_message(node.now_ms(), 1, Msg::Entries { entries, noops });
        node.collect_outputs();
    }

    fn early_deliveries(node: &Node) -> Vec<bool> {
        let early = |output: &Output| match output {
            Output::Deliver { early, .. } => Some(*early),
            _ => None,
        };
        node.outputs.iter().filter_map(early).collect()
    }

    /// A11: at the moment when the store gets a slot, a start of this node would know its decision
    #[tokio::test]
    async fn the_store_gets_no_slot_before_the_log_has_its_decision() {
        let mut both = Vec::new();
        for fsync in [Fsync::Always, Fsync::Never] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = peer_test_config(&dir, &peer).await;
            config.fsync = fsync;
            let mut node = serves(open(config.clone()).await);
            let (to_store, requests) = mpsc::unbounded_channel();
            node.to_store = to_store;
            let store = Arc::new(LooksAtTheLog {
                requests: requests.into(),
                config,
                seen: Default::default(),
            });
            std::task::Wake::wake(Arc::clone(&store));

            let set = |seq| Value::Entry(entry(seq, &["SET", "k", "v"]).into());
            for slots in [0..2, 2..3] {
                let count = slots.clone().count();
                decides(&mut node, slots.map(|slot| (slot, set(slot))).collect());
                assert_eq!(early_deliveries(&node), vec![true; count]);
                node.flush().unwrap();
            }
            // the vote of this node is in the batch too, so this one waits for the sync
            let syncs = node.wal.syncs();
            let propose = Msg::Propose {
                ring: 0,
                slot: 4,
                skip_from: 4,
                value: set(4),
            };
            node.core.on_message(node.now_ms(), 1, propose);
            decides(&mut node, vec![(3, Value::Noop), (4, set(4))]);
            assert!(early_deliveries(&node).contains(&false));
            node.flush().unwrap();
            let synced = u64::from(fsync == Fsync::Always);
            assert_eq!(node.wal.syncs(), syncs + synced);

            both.push((fsync, store.seen.lock().unwrap().concat()));
        }
        let known: Vec<_> = (0..5).map(|slot| (slot, true)).collect();
        assert_eq!(
            both,
            [(Fsync::Always, known.clone()), (Fsync::Never, known)]
        );
    }

    /// A11: a batch that the log did not take reaches no backend
    #[tokio::test]
    async fn the_store_gets_nothing_of_a_batch_that_the_log_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, mut store) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let bad = tempfile::tempdir().unwrap();
        node.wal = bad_wal(&bad);
        decides(&mut node, vec![(0, Value::Noop)]);
        assert_eq!(early_deliveries(&node), [true]);
        assert!(node.flush().is_err());
        assert!(store.try_recv().is_err());
    }

    /// A9: before a flush the store asks for a durable log, and learned records are
    /// written without a sync of their own (A11)
    #[tokio::test]
    async fn a_sync_request_is_answered_once_learned_records_are_durable() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let learned = || Output::Persist(WalRecord::Decided { values: Vec::new() });
        // one sync does for the request and for the votes of the same turn
        for votes in [false, true] {
            persist(&mut node.wal, &[learned()]).unwrap();
            let syncs = node.wal.syncs();
            let (done, mut synced) = oneshot::channel();
            node.store(StoreEvent::SyncLog(done)).unwrap();
            assert!(synced.try_recv().is_err());
            if votes {
                node.outputs.push(learned());
                node.outputs
                    .push(Output::Persist(WalRecord::NextOwnSlot(64)));
            }
            node.flush().unwrap();
            assert_eq!(node.wal.syncs(), syncs + 1);
            synced.try_recv().unwrap();
        }
    }

    /// A15: a turn has one sync at most, also one in which an open of the store asks for the log or has its start
    #[tokio::test]
    async fn the_questions_of_an_open_add_no_sync_to_a_turn() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let (reply, mut looked) = oneshot::channel();
        let (log, mut given) = oneshot::channel();
        let (slots, next, t_eff) = (Vec::new(), 0, 0);
        let look = StoreEvent::Look { slots, reply };
        for question in [look, StoreEvent::Started { next, t_eff, log }] {
            let syncs = node.wal.syncs();
            let vote = || Output::Persist(WalRecord::NextOwnSlot(64));
            node.outputs.push(vote());
            node.store(question).unwrap();
            node.outputs.push(vote());
            node.flush().unwrap();
            assert_eq!(node.wal.syncs(), syncs + 1);
        }
        looked.try_recv().unwrap();
        given.try_recv().unwrap();
    }

    /// a log that is given up answers no question of an open, before or after the record, and no output of the
    /// turn leaves. the store waits until the stop
    #[tokio::test]
    async fn a_rolled_back_log_answers_no_open() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let open = |node: &mut Node| {
            let (reply, looked) = oneshot::channel();
            let (log, given) = oneshot::channel();
            let (slots, next, t_eff) = (Vec::new(), 0, 0);
            node.store(StoreEvent::Look { slots, reply }).unwrap();
            node.store(StoreEvent::Started { next, t_eff, log })
                .unwrap();
            (looked, given)
        };
        let closed = oneshot::error::TryRecvError::Closed;
        let (mut looked, mut given) = open(&mut node);
        node.outputs
            .push(Output::Persist(WalRecord::NextOwnSlot(64)));
        let why = Why::Votes { had: 4, seen: 8 };
        node.refused(1, Refusal::RolledBack(why));
        for _ in 0..2 {
            node.flush().unwrap();
            assert_eq!(looked.try_recv().err(), Some(closed.clone()));
            assert_eq!(given.try_recv().err(), Some(closed.clone()));
            assert!(node.outputs.is_empty());
            (looked, given) = open(&mut node);
        }
    }

    /// A9: a running node whose store starts to wait answers LOADING, and the writes it
    /// has not answered get an error now rather than after a wait without a bound. RING INFO counts the
    /// clients that lost a reply, beside the load that the store can wait for
    #[tokio::test]
    async fn a_waiting_store_ends_the_outstanding_writes() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;

        let mut submit = || {
            let (request, response, notified) = set_request();
            node.client(request).unwrap();
            (response, notified)
        };
        let (mut response, mut notified) = submit();
        drop(submit());
        assert_eq!(node.pending.len(), 2);
        node.store(StoreEvent::Loading(true)).unwrap();
        node.store(StoreEvent::Waiting).unwrap();
        assert_eq!(response.try_recv().unwrap(), REPLY_LOST);
        notified.try_recv().unwrap();
        assert!(node.pending.is_empty());
        assert_eq!(node.admission(), Some(Bytes::from_static(LOADING)));
        let info = String::from_utf8(node.info().to_vec()).unwrap();
        for line in ["backend_loading:1", "lost_apply_replies_total:1"] {
            assert!(info.contains(&format!("\r\n{line}\r\n")), "{info}");
        }
    }

    /// C9: a store is judged by what the core holds, and begins where it says. every slot below that counts as
    /// applied, and until then, and in a wait, it gets none
    #[tokio::test]
    async fn a_store_begins_where_it_says() {
        let dir = tempfile::tempdir().unwrap();
        let peers = [1, 2].map(|id| Peer {
            id,
            addr: "127.0.0.1:9".into(),
        });
        let config = node_config(&dir, peers.into());
        let opened = wal::open(&config, &Status::new(&config)).unwrap();
        let (mut node_wal, _, mut journal) = opened;
        let at = |ts_ms| {
            let set = entry(1, &["SET", "k", "v"]);
            Value::Entry(Entry { ts_ms, ..set }.into())
        };
        let values = [at(10), at(20), at(15), Value::Noop, at(30), at(25)];
        let records = [
            WalRecord::joined(0, 0),
            WalRecord::Decided {
                values: (0..).zip(values).collect(),
            },
            WalRecord::Base {
                base: 2,
                t_eff: Some(20),
                config: None,
            },
        ];
        let points = Failpoints::new(false);
        let lineage = [7; 16];
        let output: Vec<_> = std::iter::once(Output::Lineage(lineage))
            .chain(records.map(Output::Persist))
            .collect();
        journal
            .commit(&mut node_wal, &config, &output, &points)
            .unwrap();
        drop((node_wal, journal));
        until_free(&config.wal_dir);
        let base_dir = config.base_dir();
        let status = Arc::new(Status::new(&config));
        let opened = wal::open(&config, &status).unwrap();
        let (to_store, mut store) = mpsc::unbounded_channel();
        let acl = Acl::open();
        let node = Node::from_wal(
            config,
            to_store,
            points.into(),
            acl.into(),
            status,
            opened,
            None,
        );
        let mut node = node.await.unwrap();

        let (reply, mut log) = oneshot::channel();
        let slots = vec![1, 2, 3, 5, 9];
        node.store(StoreEvent::Look { slots, reply }).unwrap();
        assert!(log.try_recv().is_err(), "before the end of the batch");
        node.flush().unwrap();
        let log = log.try_recv().unwrap();
        assert_eq!((log.base, log.base_t_eff, log.cursor), (2, Some(20), 6));
        let found = [(2, (true, 15)), (3, (false, 15)), (5, (true, 30))];
        assert_eq!(log.at, BTreeMap::from(found));
        let (bases, of) = log.bases.unwrap();
        assert_eq!(of, lineage);
        std::fs::write(base_dir.join("00000000000000000004.vrbase"), "damaged").unwrap();
        let expected = crate::basefile::Expected {
            cluster_name: "test".into(),
            lineage: of,
            levels: crate::LEVELS,
            profile: valkeyraft_backend::PROFILE.into(),
        };
        assert!(bases.candidates(&expected).unwrap().is_empty());
        assert!(base_dir.join("00000000000000000004.bad").exists());

        let start = |next| {
            let (log, given) = oneshot::channel();
            (
                StoreEvent::Started {
                    next,
                    t_eff: 1 << 60,
                    log,
                },
                given,
            )
        };
        for next in [1, 7] {
            node.store(start(next).0).unwrap();
            assert!(node.flush().is_err(), "slot {next}");
        }
        for next in [4, 2] {
            assert!(!node.store_started && store.try_recv().is_err());
            let (started, mut given) = start(next);
            node.store(started).unwrap();
            node.flush().unwrap();
            let given = given.try_recv().unwrap();
            let slots: Vec<_> = given.iter().map(|delivery| delivery.slot).collect();
            assert_eq!(slots, Vec::from_iter(next..6));
            // what was applied once stays so
            assert_eq!((node.applied, node.t_eff), (Some(3), 1 << 60));
            node.store(StoreEvent::Waiting).unwrap();
        }
    }

    /// A14: a store that starts above slot 0 answers for no own write below its start. they are found by the
    /// slot of their last proposal, and the others wait on
    #[tokio::test]
    async fn the_own_writes_below_a_start_are_found_by_their_slot() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let mut write = || {
            let (reply, response) = oneshot::channel();
            node.client(Request::Submit {
                db: 0,
                resp3: false,
                mode: Mode::Quorum,
                kind: EntryKind::Cmd,
                commands: vec![Command::Plain(["SET", "k", "v"].map(Bytes::from).to_vec())],
                watch: Vec::new(),
                reply,
                applied: oneshot::channel().0,
                early: Arc::default(),
                retry_eval: None,
                boundary: None,
                candidates: Default::default(),
                registration: None,
                read_admission: None,
            })
            .unwrap();
            response
        };
        let mut replies = [write(), write(), write(), write()];
        let ids: Vec<_> = node.pending.keys().copied().collect();
        node.pending.get_mut(&ids[3]).unwrap().slot = None;
        let began = node.pending[&ids[2]].write_started;
        // the third was proposed below the start first, and then again above it
        for (at, slot) in [(0, 3), (1, 9), (2, 3), (2, 12)] {
            let proposed = Output::Proposed { id: ids[at], slot };
            node.effect(proposed, &mut Vec::new(), false).unwrap();
        }
        node.lose_writes(Some(9));
        assert_eq!(replies[0].try_recv().unwrap(), REPLY_LOST);
        for reply in &mut replies[1..] {
            assert_eq!(reply.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        }
        assert!(node.pending.keys().eq(&ids[1..]));
        assert_eq!(node.lost_apply_replies, 1);
        assert_eq!(node.pending[&ids[2]].write_started, began);
        assert!(
            crate::metrics::text(&node.status)
                .contains("valkeyraft_write_seconds_count{mode=\"quorum\"} 1\n")
        );
        node.lose_writes(None);
        assert!(
            crate::metrics::text(&node.status)
                .contains("valkeyraft_write_seconds_count{mode=\"quorum\"} 3\n")
        );
    }

    #[tokio::test]
    async fn delivery_captures_live_client_and_local_reap_replies() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;

        let (reply, response) = oneshot::channel();
        let (applied, _notified) = oneshot::channel();
        let commands = vec![["INCR", "k"].map(Bytes::from).to_vec()];
        node.client(Request::Submit {
            db: 0,
            resp3: true,
            mode: Mode::Quorum,
            kind: EntryKind::Cmd,
            commands: commands.iter().cloned().map(Command::Plain).collect(),
            read_admission: None,
            registration: None,
            watch: Vec::new(),
            reply,
            applied,
            early: Arc::default(),
            retry_eval: None,
            boundary: None,
            candidates: Default::default(),
        })
        .unwrap();
        let id = *node.pending.keys().next().unwrap();
        let entry = Entry {
            id,
            ts_ms: 1,
            seed: 0,
            db: 0,
            kind: EntryKind::Cmd,
            mode: Mode::Quorum,
            keys: vec![Bytes::from_static(b"k")],
            cmds: commands,
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        };
        let deliver = |node: &mut Node, entry: Entry, expected| {
            let mut deliveries = Vec::new();
            node.effect(
                Output::Deliver {
                    slot: 0,
                    value: Value::Entry(entry.into()),
                    early: true,
                },
                &mut deliveries,
                false,
            )
            .unwrap();
            assert_eq!(deliveries[0].reply_resp3, expected);
        };
        deliver(&mut node, entry.clone(), Some(true));
        drop(response);
        deliver(&mut node, entry.clone(), None);
        node.applied_entry(id, 0, None);
        assert_eq!(node.lost_apply_replies, 0);
        assert!(!node.pending.contains_key(&id));
        let reap = Entry {
            kind: EntryKind::Reap,
            cmds: Vec::new(),
            ..entry
        };
        deliver(&mut node, reap.clone(), None);
        node.reaps.proposed(id, 0);
        deliver(&mut node, reap, Some(false));
    }

    fn block(node: &mut Node, request: BlockRequest) {
        let mut controls = Vec::new();
        node.collect_request(Request::Blocking(request).into(), &mut controls)
            .unwrap();
        node.finish_pass(&mut controls).unwrap();
    }

    /// registers a waiter of one key and takes its first turn, which a reader gets without a grant
    fn wait(
        node: &mut Node,
        id: u64,
        key: &'static str,
        key_type: KeyType,
    ) -> mpsc::UnboundedReceiver<Grant> {
        let (grant, mut turns) = mpsc::unbounded_channel();
        let register = BlockRequest::Register {
            id,
            db: 0,
            keys: vec![Bytes::from_static(key.as_bytes())],
            key_type,
            grant,
            first_read: None,
        };
        block(node, register);
        assert_eq!(turns.try_recv().is_ok(), key_type != KeyType::Stream);
        turns
    }

    fn only(key: &'static str) -> Keys {
        Keys::Of([Bytes::from(key)].into())
    }

    fn pop(
        node: &mut Node,
        id: u64,
    ) -> (
        oneshot::Receiver<Bytes>,
        oneshot::Receiver<Option<Slot>>,
        oneshot::Receiver<()>,
    ) {
        let judged = node.acl.generation();
        pop_with(node, id, judged, None)
    }

    /// BLPOP k of waiter id: its reply, its applied slot and what tells the client that it started
    fn pop_with(
        node: &mut Node,
        id: u64,
        judged: u64,
        deadline: Option<tokio::time::Instant>,
    ) -> (
        oneshot::Receiver<Bytes>,
        oneshot::Receiver<Option<Slot>>,
        oneshot::Receiver<()>,
    ) {
        let (start, started) = oneshot::channel();
        let (reply, response) = oneshot::channel();
        let (applied, slot) = oneshot::channel();
        let request = BlockRequest::Pop {
            id,
            judged,
            ahead: Vec::new(),
            deadline,
            db: 0,
            resp3: false,
            mode: Mode::Quorum,
            command: Command::new(["BLPOP", "k", "0"].map(Bytes::from).to_vec(), 0),
            boundary: None,
            start,
            reply,
            applied,
        };
        block(node, request);
        (response, slot, started)
    }

    /// the answer to the reads of a turn, when the node refuses them at once
    fn refused_reads(node: &mut Node) -> Bytes {
        let (reply, mut frames) = oneshot::channel();
        let batch = ReadBatch {
            reads: vec![(false, ["TYPE", "k"].map(Bytes::from).to_vec())],
            first_room: None,
            pin: None,
            reply,
        };
        block(node, BlockRequest::Reads { db: 0, batch });
        frames.try_recv().unwrap().unwrap_err()
    }

    /// a transaction was admitted before its client made it ready. it is judged again when it arrives:
    /// nothing is proposed for a client that is gone by then, or without a quorum
    #[tokio::test]
    async fn a_prepared_transaction_is_proposed_only_for_its_client_and_with_a_quorum() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let transaction = |node: &mut Node, left: bool| {
            let (reply, response) = oneshot::channel();
            let response = (!left).then_some(response);
            node.client(Request::Submit {
                db: 0,
                resp3: false,
                mode: Mode::Quorum,
                kind: EntryKind::Txn,
                commands: vec![Command::new(
                    ["BLPOP", "k", "1"].map(Bytes::from).to_vec(),
                    0,
                )],
                watch: Vec::new(),
                reply,
                applied: oneshot::channel().0,
                early: Arc::default(),
                retry_eval: None,
                boundary: None,
                candidates: Default::default(),
                registration: None,
                read_admission: None,
            })
            .unwrap();
            response
        };
        transaction(&mut node, true);
        assert!(node.pending.is_empty(), "its client is gone");
        transaction(&mut node, false);
        assert_eq!(node.pending.len(), 1, "admitted");
        // a node that hears no peer
        let dir = tempfile::tempdir().unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        lose_quorum(&mut node);
        node.store(StoreEvent::Online { marker: None }).unwrap();
        let mut response = transaction(&mut node, false).unwrap();
        assert_eq!(response.try_recv().unwrap(), FENCED);
        assert!(node.pending.is_empty(), "no quorum");
    }

    /// a pop is proposed only for permissions that still hold and before its deadline: the node looks at
    /// both in the pass that would propose it
    #[tokio::test]
    async fn an_outdated_pop_is_not_proposed() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let mut turns = wait(&mut node, 1, "k", KeyType::List);
        let judged = node.acl.generation();
        node.acl.changed();
        let (mut answer, ..) = pop_with(&mut node, 1, judged, None);
        assert_eq!(answer.try_recv().unwrap(), AGAIN);
        assert_eq!(turns.try_recv().unwrap().written, Keys::All, "a new turn");
        let judged = node.acl.generation();
        let (mut answer, _, mut started) =
            pop_with(&mut node, 1, judged, Some(tokio::time::Instant::now()));
        assert_eq!(answer.try_recv().unwrap(), NOT_PROPOSED);
        assert!(started.try_recv().is_err());
        assert!(node.pending.is_empty());
        let (..) = pop_with(&mut node, 1, judged, None);
        assert_eq!(node.pending.len(), 1);
    }

    /// a write marks only keys somebody waits on at its delivery. the actor delivers, hands the entries to
    /// its store and wakes in one step, so a waiter that registers beside a write is either there before
    /// it, and woken after the store has it, or reads behind it
    #[tokio::test]
    async fn a_waiter_that_registers_beside_a_write_misses_nothing() {
        for early in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let (to_store, mut store) = mpsc::unbounded_channel();
            node.to_store = to_store;
            // more keys than one pass marks
            let mut written = entry(1, &["MSET"]);
            written.keys = (0..5_000).map(|i| Bytes::from(format!("k{i}"))).collect();
            written.keys.extend(["before", "after"].map(Bytes::from));
            let delivery = Output::Deliver {
                slot: 0,
                value: Value::Entry(written.into()),
                early,
            };

            let mut before = wait(&mut node, 1, "before", KeyType::List);
            block(&mut node, BlockRequest::EndTurn(1));
            assert!(before.try_recv().is_err(), "the store has no entry yet");
            node.outputs.push(delivery);
            node.flush().unwrap();
            assert_eq!(before.try_recv().unwrap().written, only("before"));

            let mut after = wait(&mut node, 2, "after", KeyType::List);
            let (reply, _frames) = oneshot::channel();
            let batch = ReadBatch {
                reads: vec![(false, ["TYPE", "after"].map(Bytes::from).to_vec())],
                first_room: None,
                pin: None,
                reply,
            };
            block(&mut node, BlockRequest::Reads { db: 0, batch });
            assert!(matches!(store.try_recv(), Ok(StoreRequest::Apply(_))));
            assert!(matches!(store.try_recv(), Ok(StoreRequest::Reads { .. })));
            assert!(after.try_recv().is_err(), "it reads what was written");
        }
    }

    #[tokio::test]
    async fn an_early_ack_keeps_the_applied_slot_without_capturing_a_reply() {
        for applied_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let (reply, mut response) = oneshot::channel();
            let (applied, mut notified) = oneshot::channel();
            node.client(Request::Submit {
                db: 0,
                resp3: false,
                mode: Mode::Async,
                kind: EntryKind::Cmd,
                commands: vec![Command::Plain(["SET", "k", "v"].map(Bytes::from).to_vec())],
                watch: Vec::new(),
                reply,
                applied,
                early: Arc::default(),
                retry_eval: None,
                boundary: None,
                candidates: Default::default(),
                registration: None,
                read_admission: None,
            })
            .unwrap();
            let id = *node.pending.keys().next().unwrap();
            node.effect(Output::Proposed { id, slot: 3 }, &mut Vec::new(), false)
                .unwrap();
            assert_eq!(response.try_recv().unwrap(), OK);
            assert_eq!(
                notified.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            );
            if applied_first {
                node.applied_entry(id, 3, None);
                assert_eq!(notified.try_recv().unwrap(), Some(3));
            } else {
                node.store(StoreEvent::Waiting).unwrap();
                assert_eq!(
                    notified.try_recv(),
                    Err(oneshot::error::TryRecvError::Closed)
                );
            }
            assert!(node.pending.is_empty());
            assert_eq!(node.lost_apply_replies, 0);
            let metrics = crate::metrics::text(&node.status);
            assert!(metrics.contains("valkeyraft_write_seconds_count{mode=\"async\"} 1\n"));
        }
    }

    #[tokio::test]
    async fn a_served_pop_with_a_lost_apply_reply_is_reported_once() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let _turns = wait(&mut node, 1, "k", KeyType::List);
        let (mut reply, mut applied, mut started) = pop(&mut node, 1);
        started.try_recv().unwrap();
        let id = *node.pending.keys().next().unwrap();
        node.applied_entry(id, 0, None);
        assert_eq!(reply.try_recv().unwrap(), REPLY_LOST);
        assert_eq!(applied.try_recv().unwrap(), None);
        node.store(StoreEvent::Waiting).unwrap();
        assert_eq!(node.lost_apply_replies, 1);
    }

    /// B2 beside A9: a store that waits for the log keeps the waiters. the proposed pop of one ends with
    /// the other writes and its key goes to the next; no check or pop is let through meanwhile. once
    /// the backend is back, after a wait or a recovery, every waiter checks its keys again
    #[tokio::test]
    async fn a_waiting_store_keeps_the_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;

        let _first = wait(&mut node, 1, "k", KeyType::List);
        let mut second = wait(&mut node, 2, "k", KeyType::List);
        block(&mut node, BlockRequest::EndTurn(2));
        let (mut response, mut slot, _started) = pop(&mut node, 1);
        assert_eq!(node.pending.len(), 1, "proposed");

        node.store(StoreEvent::Waiting).unwrap();
        assert_eq!(response.try_recv().unwrap(), REPLY_LOST);
        assert_eq!(slot.try_recv().unwrap(), None);
        assert_eq!(node.lost_apply_replies, 1);
        block(&mut node, BlockRequest::Remove(1));
        assert_eq!(second.try_recv().unwrap().written, only("k"), "its key now");
        assert_eq!(refused_reads(&mut node), LOADING);
        let (mut response, ..) = pop(&mut node, 2);
        assert_eq!(response.try_recv().unwrap(), NOT_PROPOSED);

        for back in [StoreEvent::Online { marker: None }, StoreEvent::Recovered] {
            block(&mut node, BlockRequest::EndTurn(2));
            assert!(second.try_recv().is_err(), "it sleeps");
            node.store(back).unwrap();
            assert_eq!(second.try_recv().unwrap().written, Keys::All);
        }
    }

    /// a pop is admitted before it registers, so it can register while the node waits for its log or
    /// recovers: it is told to try again, and has its turn once the backend is back, or leaves its key
    /// to the next when it times out before. an XREAD is admitted with its registration: it is refused
    /// then and leaves nothing behind, and one that waited already has its turn like the pops
    #[tokio::test]
    async fn a_waiter_that_registers_without_a_backend_is_served_once_it_is_back() {
        for (gone, back) in [
            (StoreEvent::Waiting, StoreEvent::Online { marker: None }),
            (StoreEvent::Recovering, StoreEvent::Recovered),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let mut reader = wait(&mut node, 1, "s", KeyType::Stream);
            block(&mut node, BlockRequest::EndTurn(1));

            node.store(gone).unwrap();
            let _timed = wait(&mut node, 2, "k", KeyType::List);
            let mut parked = wait(&mut node, 3, "k", KeyType::List);
            block(&mut node, BlockRequest::EndTurn(3));
            assert_eq!(refused_reads(&mut node), LOADING);
            let (mut response, ..) = pop(&mut node, 2);
            assert_eq!(response.try_recv().unwrap(), NOT_PROPOSED);
            assert!(parked.try_recv().is_err(), "it sleeps behind the owner");
            block(&mut node, BlockRequest::Remove(2));
            assert_eq!(parked.try_recv().unwrap().written, only("k"), "its key now");
            block(&mut node, BlockRequest::EndTurn(3));

            let (grant, late) = mpsc::unbounded_channel();
            let (admission, mut status) = oneshot::channel();
            let (reply, mut frames) = oneshot::channel();
            let register = BlockRequest::Register {
                id: 4,
                db: 0,
                keys: vec![Bytes::from_static(b"s")],
                key_type: KeyType::Stream,
                grant,
                first_read: Some(FirstRead {
                    admission,
                    batch: ReadBatch {
                        first_room: None,
                        reads: vec![(
                            false,
                            ["XREAD", "STREAMS", "s", "0"].map(Bytes::from).to_vec(),
                        )],
                        pin: None,
                        reply,
                    },
                }),
            };
            block(&mut node, register);
            assert_eq!(status.try_recv().unwrap(), LOADING);
            assert!(frames.try_recv().is_err(), "never read");
            assert!(
                node.blocking.busy(),
                "the rejected read has keys to discard"
            );

            node.store(back).unwrap();
            assert_eq!(reader.try_recv().unwrap().written, Keys::All);
            assert!(late.is_closed(), "never registered");
            assert_eq!(parked.try_recv().unwrap().written, Keys::All);
            let (mut response, _slot, mut started) = pop(&mut node, 3);
            assert!(response.try_recv().is_err());
            assert_eq!(started.try_recv(), Err(oneshot::error::TryRecvError::Empty));
            assert!(
                node.pending.is_empty(),
                "the discard ran before the queued pop"
            );
            assert!(node.blocking.busy());
            let mut controls = Vec::new();
            node.finish_pass(&mut controls).unwrap();
            started.try_recv().unwrap();
            assert_eq!(node.pending.len(), 1, "proposed");
            assert!(!node.blocking.busy());
            assert!(
                !node.outputs.is_empty(),
                "the proposal schedules its own flush"
            );
            node.finish_pass(&mut controls).unwrap();
            assert!(node.outputs.is_empty());
        }
    }

    /// what a SPOP brings from the backend takes no entry over the limit that the command alone keeps
    #[tokio::test]
    async fn candidates_stay_within_the_entry_limit() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let members = vec![Bytes::from(vec![b'm'; 300]); 4];
        // the rest of the entry takes about 1200 bytes, and the candidates as many again
        for (value, fits) in [
            (MAX_ENTRY_LEN - 10_000, true),
            (MAX_ENTRY_LEN - 2_000, false),
        ] {
            let set = vec!["SET".into(), "k".into(), vec![b'v'; value].into()];
            let spop = ["SPOP", "s"].map(Bytes::from).to_vec();
            let commands = vec![set, spop];
            let mut candidates = Candidates::default();
            candidates.add(&asks(&commands)[0], members.len(), members.clone());
            let (reply, mut response) = oneshot::channel();
            node.batch_bytes = 0;
            node.client(Request::Submit {
                db: 0,
                resp3: false,
                mode: Mode::Quorum,
                kind: EntryKind::Txn,
                commands: commands.into_iter().map(Command::Plain).collect(),
                watch: Vec::new(),
                reply,
                applied: oneshot::channel().0,
                early: Arc::default(),
                retry_eval: None,
                boundary: None,
                candidates,
                registration: None,
                read_admission: None,
            })
            .unwrap();
            assert!(response.try_recv().is_err(), "refused at {value}");
            let proposed = node.batch_bytes - value;
            assert!(node.batch_bytes <= MAX_ENTRY_LEN);
            assert_eq!(proposed > 2_000, fits, "{proposed} bytes besides the value");
        }
    }

    pub(super) fn set_request() -> (
        Request,
        oneshot::Receiver<Bytes>,
        oneshot::Receiver<Option<Slot>>,
    ) {
        let (reply, response) = oneshot::channel();
        let (applied, notified) = oneshot::channel();
        let request = Request::Submit {
            db: 0,
            resp3: false,
            mode: Mode::Quorum,
            kind: EntryKind::Cmd,
            commands: vec![Command::Plain(["SET", "k", "v"].map(Bytes::from).to_vec())],
            watch: Vec::new(),
            reply,
            applied,
            early: Arc::default(),
            retry_eval: None,
            boundary: None,
            candidates: Default::default(),
            registration: None,
            read_admission: None,
        };
        (request, response, notified)
    }

    /// the state of a node that was ready and held its quorum, with no peer heard within the lease
    fn lose_quorum(node: &mut Node) {
        node.ready_once = true;
        node.quorum_held = true;
        assert!(!node.core.has_quorum(node.now_ms()), "no peer heard yet");
    }

    /// a node 0 whose peer 1 listens on `peer` and whose peer 2 is down
    #[tokio::test]
    async fn ring_info_reports_batch_fallback_transitions() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        for (active, line) in [
            (true, "batch_fallback:1\r\n"),
            (false, "batch_fallback:0\r\n"),
        ] {
            node.store(StoreEvent::BatchFallback(active)).unwrap();
            let info = node.info();
            let body = valkeyraft_resp::parse_bulk(&info).unwrap();
            assert!(body.windows(line.len()).any(|part| part == line.as_bytes()));
        }
    }

    pub(super) async fn peer_test_config(dir: &tempfile::TempDir, peer: &TcpListener) -> Config {
        let down = TcpListener::bind("127.0.0.1:0").await.unwrap();
        two_peers(dir, [peer, &down])
    }

    fn two_peers(dir: &tempfile::TempDir, peers: [&TcpListener; 2]) -> Config {
        let [one, two] = peers.map(|peer| peer.local_addr().unwrap().to_string());
        node_config(
            dir,
            vec![Peer { id: 1, addr: one }, Peer { id: 2, addr: two }],
        )
    }

    async fn peer_test_node(dir: &tempfile::TempDir, peer: &TcpListener) -> Node {
        open(peer_test_config(dir, peer).await).await
    }

    /// it takes no record
    pub(super) fn bad_wal(dir: &tempfile::TempDir) -> Wal {
        let (wal, base) = (dir.path().join("wal"), dir.path().join("base"));
        Wal::open_segments(&wal, &base, Fsync::Never, |_| {}, |_, _, _| Ok(())).unwrap()
    }

    #[tokio::test]
    async fn rolled_back_sync_precedes_link_shutdown_and_survives_power_loss() {
        let disk = crate::wal::power::Disk::start();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&disk, &peer).await;
        config.fsync = crate::config::Fsync::Never;
        let mut node = open(config.clone()).await;
        let why = Why::Votes { had: 4, seen: 8 };
        let record = PeerRecord::RolledBack { peer: 1, why };
        node.refused(1, Refusal::RolledBack(why));
        let generation = node.transport.reset_links()[&1];
        let bad = tempfile::tempdir().unwrap();
        let wal = std::mem::replace(&mut node.wal, bad_wal(&bad));
        assert!(node.ends().is_err());
        assert!(!node.transport.retired(1, generation));
        assert!(node.status.ended.get().is_none());
        node.wal = wal;
        // C8: a take gives its file a name, and until that is done the log is not given up
        let status = node.status.clone();
        let (begins, begun) = std::sync::mpsc::channel();
        let names = std::thread::spawn(move || {
            let _naming = status.naming();
            begins.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            assert!(status.ended.get().is_none());
        });
        begun.recv().unwrap();
        node.ends().unwrap();
        names.join().unwrap();
        assert!(node.transport.retired(1, generation));
        drop(node);
        let restored = crate::wal::power::Disk::lose_power();
        config.wal_dir = restored
            .path()
            .join(config.wal_dir.strip_prefix(disk.path()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.peer_addr = listener.local_addr().unwrap().to_string();
        let mut restarted = open(config).await;
        restarted.tick();
        assert!(restarted.outputs.is_empty());
        assert_eq!(restarted.head.borrow().link.unwrap().votes, 0);
        assert_eq!(restarted.admission(), Some(Bytes::from_static(FENCED)));
        restarted.publish();
        assert_eq!(restarted.status.look().turn.quorum_votes, 0);
        assert_eq!(restarted.status.ended.get(), Some(&record));
        assert!(restarted.transport.reset_links().is_empty());
    }

    pub(super) async fn open(config: Config) -> Node {
        let status = Arc::new(Status::new(&config));
        open_with(config, status).await
    }

    async fn open_with(config: Config, status: Arc<Status>) -> Node {
        let (to_store, _store) = mpsc::unbounded_channel();
        Node::open(
            config,
            to_store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        )
        .await
        .unwrap()
    }

    /// that node after it has joined, so one peer is enough for the lease
    async fn joined_node(dir: &tempfile::TempDir, peer: &TcpListener) -> Node {
        joined_at(dir, peer, 0).await
    }

    async fn joined_at(dir: &tempfile::TempDir, peer: &TcpListener, fence: Slot) -> Node {
        let config = peer_test_config(dir, peer).await;
        let (mut node_wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        let records = [WalRecord::joined(fence, 0), WalRecord::Born].map(Output::Persist);
        persist(&mut node_wal, &records).unwrap();
        drop(node_wal);
        until_free(&config.wal_dir);
        peer_test_node(dir, peer).await
    }

    /// that node once it heard both peers and serves: its core accepts proposals
    pub(in crate::node) async fn serving_node(dir: &tempfile::TempDir, peer: &TcpListener) -> Node {
        serves(peer_test_node(dir, peer).await)
    }

    /// it is born and has the first heartbeats of its peers
    fn hears(node: &mut Node, beats: [(NodeId, Msg); 2]) {
        joins(node, &beats);
        // the samples of their clocks
        for (peer, beat) in beats {
            node.peer_message(node.now_ms(), Arrival::now(), peer, 0, beat);
        }
        // the first lineage closes the links here and not in the test
        node.flush().unwrap();
    }

    pub(super) fn serves(mut node: Node) -> Node {
        let beats = [1, 2].map(|peer| (peer, heartbeat(peer, None, true)));
        hears(&mut node, beats);
        node.ready_once = true;
        node.store(StoreEvent::Online { marker: None }).unwrap();
        assert_eq!(node.admission(), None);
        node
    }

    /// an arbiter can be all that a node without a quorum reaches, and no table there names it. the word of such a
    /// peer counts until the table names it
    #[tokio::test]
    async fn a_guest_that_said_another_role_than_the_table_loses_its_link() {
        use crate::transport::tests::certificates;
        use valkeyraft_proto::{Kind, Op};
        let keys = certificates::trial();
        let guest = certificates::fourth(&keys);
        // `late`: the actor hears of the link after the change
        for (kind, late) in [
            (Kind::Arbiter, false),
            (Kind::Data, false),
            (Kind::Arbiter, true),
            (Kind::Data, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = peer_test_config(&dir, &peer).await;
            let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
            config.peer_addr = free.local_addr().unwrap().to_string();
            drop(free);
            config.cluster_name = "transport-test".into();
            let status = Arc::new(Status::new(&config));
            let opened = wal::open(&config, &status).unwrap();
            let (to_store, _backend) = mpsc::unbounded_channel();
            let points = Arc::new(Failpoints::new(false));
            let (_reload, tls) = tokio::sync::watch::channel(certificates::load(&keys, 0));
            let acl = Arc::new(Acl::open());
            let node = Node::from_wal(config, to_store, points, acl, status, opened, Some(tls));
            let mut node = node.await.unwrap();
            let (log, _given) = oneshot::channel();
            node.start_store(0, 0, log).unwrap();
            while node.start_log.is_some() {
                node.copy_start().unwrap();
            }
            let mut node = serves(node);
            node.start -= Duration::from_secs(600);
            node.hear();
            node.refresh_readiness();
            let calls = async |node: &Node, dial| {
                let tcp = TcpStream::connect(&node.config.peer_addr).await.unwrap();
                let (mut link, _, _) = (crate::tls::open(tcp, Some(&guest), Some(0)).await)
                    .ok()
                    .unwrap();
                let mut head = node.head.borrow().clone();
                (head.to, head.from, head.uid) = (0, 3, 3);
                head.role = "arbiter".into();
                head.link.as_mut().unwrap().dial = dial;
                hello::write(&mut link, &Hello::Hello(head)).await.unwrap();
                let answer = timeout(WAIT, hello::read(&mut link)).await;
                (answer.unwrap().unwrap(), link)
            };
            let (answer, mut link) = calls(&node, 1).await;
            assert!(matches!(answer, Hello::Welcome { .. }), "{answer:?}");
            hello::write(&mut link, &Hello::Confirm).await.unwrap();
            let event = next_event(&mut node).await;
            let mut event = Some(event);
            if !late {
                node.peer(event.take().unwrap()).unwrap();
                assert!(node.links.contains_key(&3));
            }

            node.core.on_link_up(node.now_ms(), 1);
            let add = Op::Add {
                id: 3,
                addr: String::new(),
                kind,
            };
            let entries = Msg::Entries {
                entries: vec![(node.core.cursor(), change(0, add))],
                noops: Vec::new(),
            };
            node.core.on_message(node.now_ms(), 1, entries);
            node.collect_outputs();
            node.flush().unwrap();
            if let Some(event) = event {
                node.peer(event).unwrap();
            }
            let right = kind == Kind::Arbiter;
            assert_eq!(node.links.contains_key(&3), right, "{kind:?} {late}");
            if !right {
                let answer = loop {
                    match calls(&node, 2).await.0 {
                        Hello::Refused { reason, .. } if reason == "have_link" => {
                            sleep(Duration::from_millis(5)).await
                        }
                        answer => break answer,
                    }
                };
                assert!(matches!(answer, Hello::Refused { reason, .. } if reason == "role"));
            }
        }
    }

    /// the peers of a node without a quorum can all have been replaced, so it lets in one that its table does not
    /// name. a node with a quorum does not. a link from before the quorum ends, and nobody hears of it: the peer calls
    /// again, and after its addition it is one
    #[tokio::test]
    async fn only_a_node_without_a_quorum_takes_a_guest() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&dir, &peer).await;
        let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.peer_addr = free.local_addr().unwrap().to_string();
        drop(free);
        let mut node = open(config).await;
        let calls = async |node: &Node, id: NodeId, dial| {
            let mut link = TcpStream::connect(&node.config.peer_addr).await.unwrap();
            let mut head = node.head.borrow().clone();
            (head.to, head.from, head.uid) = (0, id, id.into());
            head.link.as_mut().unwrap().dial = dial;
            hello::write(&mut link, &Hello::Hello(head)).await.unwrap();
            let answer = timeout(WAIT, hello::read(&mut link)).await;
            match answer.unwrap().unwrap() {
                Hello::Refused { reason, .. } => (reason, link),
                Hello::Welcome { .. } => ("welcome".into(), link),
                other => panic!("{other:?}"),
            }
        };
        let comes = async |node: &Node, id| calls(node, id, 1).await.0;
        node.refresh_readiness();
        assert_eq!(comes(&node, 300).await, "welcome");
        let mut node = serves(node);
        node.refresh_readiness();
        assert_eq!(comes(&node, 301).await, "unknown_id");

        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        node.transport.set_quorum(false);
        let (answer, mut link) = calls(&node, 302, 1).await;
        assert_eq!(answer, "welcome");
        hello::write(&mut link, &Hello::Confirm).await.unwrap();
        install_next_link(&mut node).await;
        node.flush().unwrap();
        assert!(!node.links.contains_key(&302) && node.transport.refused().is_empty());
        let mut said = Vec::new();
        let end = timeout(WAIT, link.read_to_end(&mut said)).await;
        assert_eq!((end.unwrap().unwrap(), said), (0, Vec::new()));

        node.refresh_readiness();
        let (addr, kind) = ("127.0.0.1:1".into(), valkeyraft_proto::Kind::Data);
        let add = change(
            0,
            valkeyraft_proto::Op::Add {
                id: 302,
                addr,
                kind,
            },
        );
        let entries = Msg::Entries {
            entries: vec![(node.core.cursor(), add)],
            noops: Vec::new(),
        };
        node.core.on_message(node.now_ms(), 1, entries);
        node.collect_outputs();
        node.flush().unwrap();
        // the node dials it too now, and meanwhile the peer hears `have_link` and calls again
        let mut dial = 2;
        let mut link = loop {
            let (answer, link) = calls(&node, 302, dial).await;
            if answer == "welcome" {
                break link;
            }
            assert!(answer == "have_link" && dial < 500, "{answer}");
            dial += 1;
            sleep(Duration::from_millis(10)).await;
        };
        hello::write(&mut link, &Hello::Confirm).await.unwrap();
        install_next_link(&mut node).await;
        assert!(node.links.contains_key(&302));
    }

    /// a13: a sample of the clock of a peer counts from the time when the whole frame was here. the times that a
    /// reader or the actor stood still between the frame and its turn change nothing
    #[tokio::test]
    async fn a_heartbeat_that_waited_is_a_true_sample_of_the_clock_of_its_peer() {
        const STOOD: u64 = 3_000;
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&dir, &peer).await;
        (config.lease_ms, config.max_skew_ms) = (60_000, 500);
        let ago = |ms| Instant::now() - Duration::from_millis(ms);
        let feed = |node: &mut Node, wall_ms, arrival| {
            for peer in [1, 2] {
                let beat = Heartbeat {
                    uid: peer.into(),
                    wall_ms,
                    ..Heartbeat::default()
                };
                node.peer_message(node.now_ms(), arrival, peer, 0, Msg::Heartbeat(beat));
            }
        };
        let refusal = |node: &Node| node.clock_refusal(node.status.wall_ms());

        // the reader stood still before a fresh frame, and this clock runs ahead for as long as that
        let status = status_since(Duration::from_secs(600), Duration::from_secs(60));
        let mut node = open_with(config.clone(), status).await;
        node.status.wall.set_offset(STOOD as i64);
        let arrival = Arrival {
            came: ago(STOOD),
            read: ago(0),
        };
        feed(&mut node, super::wall_ms(), arrival);
        assert!(matches!(refusal(&node), Some(ClockRefusal::Ahead)));
        node.status.wall.set_offset(0);
        assert!(refusal(&node).is_none());

        // the actor stood still, and more beats waited than the samples hold. a write comes between them
        for beat in 0..30 {
            let at = STOOD - 50 * beat;
            let arrival = Arrival {
                came: ago(at),
                read: ago(at),
            };
            feed(&mut node, super::wall_ms() - at, arrival);
            assert!(refusal(&node).is_none(), "after beat {beat}");
        }
        let wal = node.config.wal_dir.clone();
        drop(node);
        until_free(&wal);

        // a frame that waited longer than the lease is no contact inside it
        let status = status_since(Duration::from_secs(600), Duration::from_secs(60));
        let mut node = open_with(config, status).await;
        let arrival = Arrival {
            came: ago(61_000),
            read: ago(0),
        };
        feed(&mut node, super::wall_ms(), arrival);
        assert!(matches!(refusal(&node), Some(ClockRefusal::Ahead)));
    }

    /// /readyz follows what a client gets: a reason whenever a command or a sign-in is refused, and none
    /// when both are admitted
    #[tokio::test]
    async fn a_reason_is_there_exactly_when_a_client_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut with_quorum = serving_node(&dir, &peer).await;
        let dir = tempfile::tempdir().unwrap();
        let mut without = peer_test_node(&dir, &peer).await;
        for (node, quorum) in [(&mut with_quorum, true), (&mut without, false)] {
            assert_eq!(node.core.has_quorum(node.now_ms()), quorum);
            for bits in 0..8 {
                node.ready_once = bits & 1 == 1;
                node.backend_online = bits & 2 == 2;
                node.sign_in.ready = bits & 4 == 4;
                node.publish();
                let admitted = node.admission().is_none() && node.sign_in.ready;
                let reason = node.status.look().reason;
                assert_eq!(reason.is_none(), admitted, "{quorum} {bits:03b} {reason:?}");
                let word = reason.map_or("none", Reason::word);
                let info = String::from_utf8(node.info().to_vec()).unwrap();
                assert!(
                    info.contains(&format!("\r\nnot_ready_reason:{word}\r\n")),
                    "{info}"
                );
            }
        }
    }

    /// a client hears how far, and /readyz sends it to another node, until the node is near again
    #[tokio::test]
    async fn a_node_far_behind_refuses_and_says_how_far() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.sign_in.ready = true;
        // two thirds of the lease later both peers say that they are this far ahead
        let own = node.core.cursor();
        let later = Duration::from_millis(node.config.lease_ms * 2 / 3);
        let after = |node: &mut Node, lag| {
            let cursor = own + lag;
            node.start -= later;
            for peer in [1, 2] {
                let Msg::Heartbeat(beat) = heartbeat(peer, None, true) else {
                    unreachable!("a heartbeat");
                };
                let beat = Msg::Heartbeat(Heartbeat { cursor, ..beat });
                node.peer_message(node.now_ms(), Arrival::now(), peer, 0, beat);
            }
            node.publish();
            let look = node.status.look();
            assert_eq!(look.turn.lag, lag);
            (node.admission(), look.reason)
        };
        assert_eq!(after(&mut node, 20_000), (None, None));
        assert_eq!(after(&mut node, 20_100), (None, None));
        let text = "-CLUSTERDOWN this node is 20200 slots behind the cluster\r\n";
        let refused = (Some(text.into()), Some(Reason::Behind));
        assert_eq!(after(&mut node, 20_200), refused);
        assert!(crate::api::is_fence(text.as_bytes()) && !crate::api::is_fence(LOADING));
        assert_eq!(after(&mut node, 16_384), (None, None));
    }

    /// what a peer said ends with the link that it said it on, for the verdict of this node
    /// and for the flags in its own heartbeats
    #[tokio::test]
    async fn the_word_of_a_peer_ends_with_its_link() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.sign_in.ready = true;
        let vouches = |node: &mut Node| {
            let mut beat = Heartbeat::default();
            node.vouch(&mut beat);
            (beat.ready, beat.hears_all)
        };
        let rollout = |node: &mut Node| {
            node.publish();
            node.status.rollout(None)
        };
        let says = |node: &mut Node, peer: NodeId| {
            let good = Heartbeat {
                uid: peer.into(),
                joined: true,
                fence: Some(0),
                born: true,
                ready: true,
                hears_all: true,
                ..Heartbeat::default()
            };
            node.peer_message(node.now_ms(), Arrival::now(), peer, 0, Msg::Heartbeat(good));
        };
        for id in [1, 2] {
            says(&mut node, id);
        }
        // the core still counts both peers, and there is no link
        assert_eq!(vouches(&mut node), (true, false));
        let told = rollout(&mut node).unwrap_err();
        assert_eq!(told.matches("without a link to this node").count(), 2);

        for id in [1, 2] {
            let (link, _) = crate::transport::tests::buffered_link();
            node.links.insert(id, link);
        }
        assert_eq!(vouches(&mut node), (true, true));
        assert_eq!(rollout(&mut node), Ok(()));

        // a peer that was killed and comes back: its next link is there before its first heartbeat, and
        // nothing but the event of the link tells it from the one before
        let mut generations = Vec::new();
        for _ in 0..3 {
            let _stream = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            generations.push(node.links[&1].generation());
            assert!(node.core.has_quorum(node.now_ms()));
            assert_eq!(vouches(&mut node), (true, false));
            let silent = Err("node 1 is silent since its link opened".into());
            assert_eq!(rollout(&mut node), silent);
            says(&mut node, 1);
            assert_eq!(vouches(&mut node), (true, true));
            assert_eq!(rollout(&mut node), Ok(()));
        }
        assert_eq!(generations[1], generations[2]);

        node.unlink(2);
        assert_eq!(vouches(&mut node), (true, false));
        let told = rollout(&mut node);
        assert_eq!(told, Err("node 2 is without a link to this node".into()));
        node.ready_once = false;
        assert!(!vouches(&mut node).0);
    }

    /// a heartbeat that waited for the reader or for the actor counts from the time after which it came. else a
    /// node that stood still would vouch for a peer that nobody has heard inside the lease
    #[tokio::test]
    async fn a_word_that_waited_is_as_old_as_its_arrival() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&dir, &peer).await;
        config.lease_ms = 60_000;
        let status = begun(Status::new(&config), Duration::from_secs(600));
        let mut node = serves(open_with(config, status).await);
        node.sign_in.ready = true;
        for (came, fresh) in [(61, false), (50, true), (61, false)] {
            for id in [1, 2] {
                let (link, _) = crate::transport::tests::buffered_link();
                node.links.insert(id, link);
                let good = Heartbeat {
                    uid: id.into(),
                    joined: true,
                    fence: Some(0),
                    born: true,
                    ready: true,
                    hears_all: true,
                    ..Heartbeat::default()
                };
                let mut arrival = Arrival::now();
                if id == 1 {
                    arrival.came -= Duration::from_secs(came);
                }
                node.peer_message(node.now_ms(), arrival, id, 0, Msg::Heartbeat(good));
            }
            let mut beat = Heartbeat::default();
            node.vouch(&mut beat);
            assert_eq!((beat.ready, beat.hears_all), (true, fresh));
            node.publish();
            for without in [None, Some(&[2].into())] {
                let told = node.status.rollout(without);
                let old = |why: &String| why.starts_with("node 1 is silent for ");
                assert!(
                    if fresh {
                        told.is_ok()
                    } else {
                        told.as_ref().is_err_and(old)
                    },
                    "{told:?}"
                );
            }
        }
    }

    /// peer `id` answers the next dial with what `answer` makes of its head, and the node ends up with `word`
    async fn refuse(
        node: &Node,
        listener: &TcpListener,
        id: u16,
        word: &str,
        answer: fn(Head) -> Hello,
    ) {
        let refused = async {
            let (mut link, _) = listener.accept().await.unwrap();
            let Hello::Hello(mut head) = hello::read(&mut link).await.unwrap() else {
                panic!("expected Hello")
            };
            (head.from, head.to, head.uid) = (id, head.from, id.into());
            hello::write(&mut link, &answer(head)).await.unwrap();
            drop(link.read_to_end(&mut Vec::new()).await);
            while !node.transport.refused().contains(&(id, word)) {
                sleep(Duration::from_millis(1)).await;
            }
        };
        timeout(WAIT, refused).await.expect(word);
    }

    fn welcome_of(head: Head) -> Hello {
        Hello::Welcome {
            head,
            state: "member".into(),
        }
    }

    /// link_up and the refusal are one statement, and the build stays when the link goes: a reader over the
    /// recovery of a link never sees it up and refused
    #[tokio::test]
    async fn a_reader_never_sees_a_refused_link_that_is_up() {
        let dir = tempfile::tempdir().unwrap();
        let one = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let two = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = open(two_peers(&dir, [&one, &two])).await;
        let _link = accept_peer(&one, 1).await;
        install_next_link(&mut node).await;
        node.publish();
        let status = node.status.clone();
        let reader = std::thread::spawn(move || {
            let mut seen = std::collections::BTreeSet::new();
            let (mut reads, begun) = (0, std::time::Instant::now());
            while (reads < 5_000 || seen.len() < 2) && begun.elapsed() < WAIT {
                let all: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
                let peer = &all["peers"][0];
                assert_eq!(peer["build"], "build of?1");
                let link_up = peer["link_up"].as_bool().unwrap();
                seen.insert((link_up, peer["refused"].is_string()));
                reads += 1;
            }
            seen
        });
        while !reader.is_finished() {
            // the refusal ends after a time, so each round says it anew
            node.transport.refuses(1, "cluster");
            let link = node.links.remove(&1).unwrap();
            node.publish();
            node.links.insert(1, link);
            node.publish();
        }
        let seen = reader.join().unwrap();
        assert_eq!(seen, [(false, true), (true, false)].into());
    }

    /// ops 7.2: a refused link is the reason while the node joins, and later when too few other nodes are left
    /// for a quorum. it is shown with its peer in any case, until the link comes up
    #[tokio::test]
    async fn a_refused_link_is_the_reason_where_it_stops_the_node() {
        let another_name = |mut head: Head| {
            head.cluster_name = "private".into();
            welcome_of(head)
        };
        let another_password = |mut head: Head| {
            head.initial_users = Some([1; 32]);
            welcome_of(head)
        };
        let another_level = |mut head: Head| {
            head.wal_level = 9;
            welcome_of(head)
        };
        let dir = tempfile::tempdir().unwrap();
        let one = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let two = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = open(two_peers(&dir, [&one, &two])).await;
        let shown = |node: &mut Node| {
            node.publish();
            let text = node.status.json();
            assert!(!text.contains("private"), "{text}");
            let all: serde_json::Value = serde_json::from_str(&text).unwrap();
            let fields = ["/reason", "/peers/0/refused", "/peers/1/refused"];
            fields.map(|name| {
                all.pointer(name)
                    .unwrap()
                    .as_str()
                    .unwrap_or("-")
                    .to_owned()
            })
        };

        // the node joins, and one link is enough. the backend is not there yet, which counts less
        let refused_by_peer = |_| Hello::Refused {
            reason: "level".into(),
            detail: "private".into(),
            facts: Default::default(),
        };
        let unknown_word = |_| Hello::Refused {
            reason: "private words".into(),
            detail: "private".into(),
            facts: Default::default(),
        };
        assert_eq!(shown(&mut node), ["backend_down", "-", "-"]);
        for (word, answer) in [
            ("cluster", another_name as fn(Head) -> Hello),
            ("initial_users", another_password),
            ("level", another_level),
            ("other", unknown_word),
            ("level", refused_by_peer),
        ] {
            refuse(&node, &one, 1, word, answer).await;
            assert_eq!(shown(&mut node), ["peer_refused", word, "-"]);
        }
        let link = accept_peer(&one, 1).await;
        install_next_link(&mut node).await;
        assert_eq!(shown(&mut node), ["backend_down", "-", "-"]);
        node.store(StoreEvent::Online { marker: None }).unwrap();
        assert_eq!(shown(&mut node), ["joining", "-", "-"]);

        // a ready node, that hears both
        joins(
            &mut node,
            &[1, 2].map(|peer| (peer, heartbeat(peer, None, true))),
        );
        // the first lineage closes the links
        node.flush().unwrap();
        drop(link);
        // a dial that waited here was made before
        while timeout(Duration::ZERO, two.accept()).await.is_ok() {}
        let link = accept_peer(&one, 1).await;
        install_next_link(&mut node).await;
        node.ready_once = true;
        node.sign_in.ready = true;
        refuse(&node, &two, 2, "cluster", another_name).await;
        assert_eq!(shown(&mut node), ["-", "-", "cluster"]);
        // it hears nobody, and the other peer would do
        let lease = Duration::from_millis(node.config.lease_ms + 1);
        node.start -= lease;
        assert_eq!(shown(&mut node), ["no_quorum", "-", "cluster"]);
        drop(link);
        while !node.links.is_empty() {
            let event = next_event(&mut node).await;
            node.peer(event).unwrap();
        }
        assert_eq!(shown(&mut node), ["no_quorum", "-", "cluster"]);
        refuse(&node, &one, 1, "initial_users", another_password).await;
        refuse(&node, &two, 2, "cluster", another_name).await;
        assert_eq!(
            shown(&mut node),
            ["peer_refused", "initial_users", "cluster"]
        );
        let _two = accept_peer(&two, 2).await;
        install_next_link(&mut node).await;
        assert_eq!(shown(&mut node), ["no_quorum", "initial_users", "-"]);
    }

    #[tokio::test]
    async fn ring_info_and_status_show_the_same_reap_settings_and_counts() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&dir, &peer).await;
        config.apply_reaps = valkeyraft_backend::ReapMode::Audit;
        let mut node = serving_node(&dir, &peer).await;
        node.status = Arc::new(Status::new(&config));
        let info = String::from_utf8(node.info().to_vec()).unwrap();
        let json: serde_json::Value = serde_json::from_str(&node.status.json()).unwrap();
        assert!(info.lines().any(|line| line == "apply_reaps:audit"));
        assert_eq!(json["apply_reaps"], "audit");
        for (name, count) in node.status.reap_totals() {
            let field = format!("{name}:{count}");
            assert!(info.lines().any(|line| line == field), "{name}");
            assert_eq!(json[name], count, "{name}");
        }
    }

    #[tokio::test]
    async fn one_applied_report_per_pass_and_before_a_store_change() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        let applied = |slot| StoreEvent::Applied {
            slot,
            id: None,
            replies: None,
            t_eff: 0,
        };
        for slot in 0..4 {
            learn(&mut node, slot);
        }
        for slot in 0..2 {
            node.store(applied(slot)).unwrap();
            assert!(node.outputs.is_empty());
        }
        node.store(StoreEvent::Recovering).unwrap();
        let mut reports = node.outputs.iter().filter_map(|out| match out {
            Output::Send {
                msg: Msg::Heartbeat(beat),
                ..
            } => beat.applied,
            _ => None,
        });
        assert_eq!(reports.next(), Some(1));
        assert_eq!(reports.next(), Some(1));
        assert_eq!(reports.next(), None);
        node.store(StoreEvent::Recovered).unwrap();
        // else the pass opens the links again, for a new sign-in target
        node.sign_in.ready = true;
        node.store(applied(2)).unwrap();
        node.store(applied(3)).unwrap();
        assert_eq!(node.core.peer_applied(node.config.node_id), Some(1));
        node.finish_pass(&mut Vec::new()).unwrap();
        assert_eq!(node.core.peer_applied(node.config.node_id), Some(3));
        // both reports must reach the link without another pass
        for slot in [1, 3] {
            let Msg::Heartbeat(beat) = read_msg(&mut link).await else {
                panic!("expected the applied prefix at slot {slot}");
            };
            assert_eq!(beat.applied, Some(slot));
        }
    }

    /// slot 0 waited for more than 30 s. its last Applied and RING INFO come in one turn, before the publish
    /// at its end
    #[tokio::test]
    async fn ring_info_takes_the_age_and_the_positions_from_one_state() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.sign_in.ready = true;
        node.status = status_since(Duration::from_secs(100), WAIT);
        learn(&mut node, 0);
        node.delivered.update(1, 1, None);
        node.publish();
        assert_eq!(node.status.look().reason, Some(Reason::BackendHung));
        let said = |node: &mut Node| {
            let info = String::from_utf8(node.info().to_vec()).unwrap();
            let field = |name| {
                let line = info.lines().find_map(|line| line.strip_prefix(name));
                line.unwrap().to_owned()
            };
            [
                field("cursor:"),
                field("applied:"),
                field("not_ready_reason:"),
            ]
        };
        assert_eq!(said(&mut node), ["1", "-1", "backend_hung"]);
        node.store(StoreEvent::Applied {
            slot: 0,
            id: None,
            replies: None,
            t_eff: 0,
        })
        .unwrap();
        assert_eq!(said(&mut node), ["1", "0", "none"]);
    }

    /// slot `slot` is decided, and every one below it was
    fn learn(node: &mut Node, slot: Slot) {
        let entries = Msg::Entries {
            entries: vec![(slot, Value::Noop)],
            noops: Vec::new(),
        };
        node.core.on_message(node.now_ms(), 1, entries);
        // the store of these tests is gone
        node.collect_outputs();
        node.outputs.clear();
        assert_eq!(node.core.cursor(), slot + 1);
    }

    /// ops 7.3: what is delivered before the first readiness is a replay, also what a node learns from its
    /// peers when its backend is online already. what is delivered after it is a live write
    #[tokio::test]
    async fn the_first_readiness_ends_what_counts_as_a_replay() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let age = |node: &mut Node| {
            node.publish();
            node.status.rebuild_progress_age(&node.status.look())
        };
        // the store opened an empty backend
        node.status.backend_open();
        node.status.rebuild_ends();
        node.store(StoreEvent::Online { marker: None }).unwrap();
        assert_eq!(age(&mut node), None);
        learn(&mut node, 0);
        assert!(age(&mut node).is_some());
        assert_eq!(node.status.look().reason, Some(Reason::Joining));

        node.ready_once = true;
        assert!(age(&mut node).is_some(), "slot 0 is not applied");
        node.status.applied_below(1);
        for (slot, lost, back) in [
            (1, StoreEvent::Recovering, StoreEvent::Recovered),
            (2, StoreEvent::Waiting, StoreEvent::Online { marker: None }),
        ] {
            learn(&mut node, slot);
            assert_eq!(age(&mut node), None, "slot {slot} is a live write");
            // the backend was lost and is back within one turn, and the slot still waits
            node.store(lost).unwrap();
            node.store(back).unwrap();
            assert!(age(&mut node).is_some());
            node.status.applied_below(slot + 1);
            assert_eq!(age(&mut node), None);
        }

        // slot 3 comes while there is no backend. the store ends its own replay and goes on with that slot
        // before the actor ends another turn
        node.store(StoreEvent::Recovering).unwrap();
        node.status.recovering();
        learn(&mut node, 3);
        assert_eq!(age(&mut node), None, "nothing runs without a backend");
        node.status.backend_open();
        assert!(age(&mut node).is_some());
        node.status.rebuild_ends();
        let shown = || node.status.rebuild_progress_age(&node.status.look());
        assert!(shown().is_some());
        node.status.applied_below(4);
        assert_eq!(shown(), None);
    }

    /// a node that hears a quorum of nodes that were promoted as it was, none of which can vouch. below their
    /// fences they have no votes either, so that is the reason until this node has reached them (r7)
    #[tokio::test]
    async fn too_few_witnesses_are_a_reason() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = joined_at(&dir, &peer, 1).await;
        node.store(StoreEvent::Online { marker: None }).unwrap();
        let reason = |node: &mut Node| {
            node.refresh_readiness();
            node.publish();
            let look = node.status.look();
            (look.reason, look.turn.quorum_votes)
        };
        let now = node.now_ms();
        for peer in [1, 2] {
            let beat = Heartbeat {
                uid: peer.into(),
                joined: true,
                born: true,
                fence: Some(1),
                ..Heartbeat::default()
            };
            node.core.on_message(now, peer, Msg::Heartbeat(beat));
        }
        assert_eq!(node.core.fence(), Some(1));
        // all three are heard, and nobody counts
        assert_eq!(reason(&mut node), (Some(Reason::NoQuorum), 0));
        learn(&mut node, 0);
        assert!(node.startup.target().is_none());
        assert_eq!(reason(&mut node), (Some(Reason::TooFewWitnesses), 3));
    }

    /// the marker of the backend is above every log that this node hears of. peers that it hears can still bring the
    /// slots, so only a cursor that stands still in a quorum for the whole time is a reason. one that a witness knows
    /// comes for sure, and a backend that agrees with the log again holds nothing above it
    #[tokio::test]
    async fn a_backend_above_a_log_that_stands_still_is_a_reason() {
        for (accepted, target, word) in [
            (None, 0, Reason::BackendAhead),
            (Some(9), 10, Reason::BackendAhead),
            (Some(10), 11, Reason::CatchingUp),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = peer_test_node(&dir, &peer).await;
            let beats = [1, 2].map(|peer| (peer, heartbeat(peer, accepted, true)));
            let (to_store, _backend) = mpsc::unbounded_channel();
            node.to_store = to_store;
            hears(&mut node, beats.clone());
            node.store(StoreEvent::Online { marker: Some(10) }).unwrap();
            let start = node.now_ms();
            let at = |node: &mut Node, ms, heard| {
                for (peer, beat) in beats.iter().filter(|_| heard) {
                    node.core.on_message(start + ms, *peer, beat.clone());
                }
                node.refresh_readiness();
                let turn = node.turn(start + ms, &BTreeMap::new());
                assert_eq!(node.startup.target(), Some(target));
                assert_eq!((turn.target, turn.ahead), (Some(11), Some(10)));
                node.status.turn(turn);
                turn.refused.unwrap()
            };
            assert_eq!(at(&mut node, 0, true), Reason::CatchingUp);
            assert_eq!(at(&mut node, 29_999, true), Reason::CatchingUp);
            assert_eq!(at(&mut node, 30_000, true), word);
            let status = node.status.json();
            let status: serde_json::Value = serde_json::from_str(&status).unwrap();
            for (field, shown) in [
                ("/reason", word.word().into()),
                ("/target", 11.into()),
                ("/backend/state", "open".into()),
                ("/backend/marker", 10.into()),
                ("/backend/log_at_marker", "missing".into()),
            ] {
                assert_eq!(status.pointer(field), Some(&shown), "{field}");
            }
            let detail = status["detail"].as_str().unwrap_or_default();
            let cursor = node.core.cursor();
            let says = ["slot 10,", "below 11 ", &format!("slot {cursor}.")]
                .map(|part| detail.contains(part));
            assert_eq!(says, [word == Reason::BackendAhead; 3], "{detail}");

            learn(&mut node, cursor);
            assert_eq!(at(&mut node, 30_001, true), Reason::CatchingUp);
            assert_eq!(at(&mut node, 60_000, true), Reason::CatchingUp);
            assert_eq!(at(&mut node, 60_001, true), word);
            // the peers get the whole time again after they were away
            assert_eq!(at(&mut node, 200_000, false), Reason::NoQuorum);
            assert_eq!(at(&mut node, 200_001, true), Reason::CatchingUp);
            assert_eq!(at(&mut node, 230_001, true), word);

            let shown = |node: &mut Node| {
                let turn = node.turn(start + 230_002, &BTreeMap::new());
                (turn.target, turn.ahead)
            };
            let reopens = |node: &mut Node, confirmed| {
                let known = &node.status.backend_confirmed;
                known.store(confirmed, std::sync::atomic::Ordering::Release);
                node.store(StoreEvent::Recovering).unwrap();
                node.store(StoreEvent::Recovered).unwrap();
            };
            reopens(&mut node, false);
            assert_eq!(shown(&mut node), (Some(11), Some(10)));
            let entries = Msg::Entries {
                entries: (1..10).map(|slot| (slot, Value::Noop)).collect(),
                noops: Vec::new(),
            };
            node.core.on_message(node.now_ms(), 1, entries);
            node.collect_outputs();
            node.outputs.clear();
            assert_eq!(node.core.cursor(), 10);
            assert_eq!(shown(&mut node), (Some(11), Some(10)));
            learn(&mut node, 10);
            assert_eq!(shown(&mut node), (Some(11), None));
            // no log gets there, but the text of a marker can say it
            let marker = Some(Slot::MAX);
            node.store(StoreEvent::Online { marker }).unwrap();
            assert_eq!(shown(&mut node), (marker, marker));
            reopens(&mut node, true);
            assert_eq!(shown(&mut node), (Some(target), None));
            node.refresh_readiness();
            assert_eq!(node.ready_once, target <= 1);
        }
    }

    /// the replay is one step that holds up the whole runtime, here with its only worker, as in a
    /// container with one cpu. the listener answers meanwhile and shows how far the replay is
    #[tokio::test(flavor = "current_thread")]
    async fn a_long_replay_leaves_the_node_alive() {
        use crate::config::Question;
        let dir = tempfile::tempdir().unwrap();
        let mut config = node_config(&dir, Vec::new());
        config.peers = [1, 2]
            .map(|id| Peer {
                id,
                addr: "127.0.0.1:1".into(),
            })
            .into();
        let (mut node_wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        let records: Vec<_> = (0..100_000)
            .map(|slot| {
                let values = vec![(slot, Value::Noop)];
                Output::Persist(WalRecord::Decided { values })
            })
            .collect();
        persist(&mut node_wal, &records).unwrap();
        drop(node_wal);
        until_free(&config.wal_dir);

        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = free.local_addr().unwrap().to_string();
        drop(free);
        let status = Arc::new(Status::new(&config));
        let _admin = crate::admin_http::start(Some(&addr), status.clone())
            .await
            .unwrap();
        let (opened, open) = std::sync::mpsc::channel::<()>();
        let asker = std::thread::spawn(move || {
            let mut read = Vec::new();
            while matches!(open.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)) {
                assert!(crate::ask(&addr, Question::Live, &[]).unwrap().0);
                assert_eq!(
                    crate::ask(&addr, Question::Ready, &[]).unwrap().1,
                    "starting"
                );
                let (_, document) = crate::ask(&addr, Question::Status, &[]).unwrap();
                let document: serde_json::Value = serde_json::from_str(&document).unwrap();
                assert_eq!(document["state"], "starting");
                let log = |field: &str| document["log"][field].as_u64().unwrap();
                read.push((log("read_bytes"), log("start_bytes")));
            }
            read
        });
        let (to_store, _store) = mpsc::unbounded_channel();
        let points = Arc::new(Failpoints::new(false));
        let node = Node::open(config, to_store, points, Arc::new(Acl::open()), status);
        let node = node.await.unwrap();
        assert_eq!(node.core.cursor(), 100_000);
        opened.send(()).unwrap();
        let read = asker.join().unwrap();
        let halfway = read.iter().filter(|(read, all)| 0 < *read && read < all);
        assert!(halfway.count() > 0, "{read:?}");
        assert!(read.is_sorted(), "{read:?}");
    }

    /// membership, 6.8: a heartbeat says how far the log is on the disk. a learned record alone waits for its sync
    #[tokio::test]
    async fn a_heartbeat_says_how_far_the_log_is_durable() {
        for fsync in [Fsync::Always, Fsync::Never] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = peer_test_config(&dir, &peer).await;
            config.fsync = fsync;
            let mut node = serves(open(config).await);
            let (to_store, _backend) = mpsc::unbounded_channel();
            node.to_store = to_store;
            let said = |node: &mut Node| {
                node.collect_outputs();
                let said = node.outputs.iter().rev().find_map(|out| match out {
                    Output::Send {
                        msg: Msg::Heartbeat(beat),
                        ..
                    } => Some((beat.fsync, beat.durable)),
                    _ => None,
                });
                said.expect("a heartbeat")
            };
            let durable = |node: &mut Node, slot| {
                let entries = Msg::Entries {
                    entries: vec![(slot, Value::Noop)],
                    noops: Vec::new(),
                };
                node.core.on_message(node.now_ms(), 1, entries);
                node.collect_outputs();
                node.flush().unwrap();
                node.core.on_local_applied(slot);
                said(node)
            };
            let slot = node.core.cursor();
            let always = fsync == Fsync::Always;
            let (says, first) = durable(&mut node, slot);
            assert_eq!((says, first == slot + 1), (always, !always), "{first}");
            let (done, mut synced) = oneshot::channel();
            node.log_syncs.push(done);
            assert_eq!(durable(&mut node, slot + 1), (always, slot + 2));
            assert!(synced.try_recv().is_ok());

            // and the first one after a start, before anything is written
            let config = node.config.clone();
            drop(node);
            until_free(&config.wal_dir);
            let mut node = open(config).await;
            let lineage = node.core.life().lineage;
            meets(&mut node, &[1], lineage);
            assert_eq!(said(&mut node), (always, slot + 2));
        }
    }

    pub(super) async fn next_event(node: &mut Node) -> PeerEvent {
        let event = node.transport.next_event();
        timeout(WAIT, event).await.unwrap().unwrap()
    }

    /// dispatches the transport's events up to the next LinkUp, that one included
    pub(super) async fn install_next_link(node: &mut Node) {
        loop {
            let event = next_event(node).await;
            let up = matches!(event, PeerEvent::LinkUp { .. });
            node.peer(event).unwrap();
            if up {
                return;
            }
        }
    }

    /// a3: the core reads what waits on a link before each tick and after each flush
    #[tokio::test]
    async fn a_link_with_more_open_values_than_it_holds_stays_up() {
        use tokio::io::AsyncReadExt;
        const VALUES: usize = 10;
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let mut stream = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        let propose = |node: &mut Node, seq| {
            let mut large = entry(seq, &["SET", "k"]);
            large.cmds[0].push(vec![0; 8 << 20].into());
            node.core.propose(node.now_ms(), large);
            node.collect_outputs();
            node.flush().unwrap();
        };
        let queued = |node: &Node| node.links[&1].queued_bytes();
        for seq in 0..VALUES as u64 {
            propose(&mut node, seq);
        }
        assert!(queued(&node) <= crate::transport::OUTBOUND_BYTE_BUDGET * 3 / 4);
        let first = queued(&node) / (8 << 20);
        let (slots, mut arrived) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok(len) = stream.read_u32().await {
                let mut frame = vec![0; len as usize];
                stream.read_exact(&mut frame).await.unwrap();
                if let Msg::Propose { slot, .. } = postcard::from_bytes(&frame).unwrap() {
                    let _ = slots.send(slot);
                }
            }
        });
        let empty = async |node: &Node| {
            while queued(node) > 0 {
                sleep(Duration::from_millis(5)).await;
            }
            sleep(Duration::from_millis(node.config.heartbeat_ms)).await;
        };
        let all = async {
            for _ in first..VALUES {
                empty(&node).await;
                node.tick();
                node.collect_outputs();
                node.flush().unwrap();
                assert!(queued(&node) > 8 << 20, "the tick sent nothing");
            }
            let mut seen = std::collections::BTreeSet::new();
            for _ in 0..VALUES {
                seen.insert(arrived.recv().await.unwrap());
            }
            assert_eq!(seen.len(), VALUES);
            // without a tick each flush sees how fast the queue empties
            for seq in 0..VALUES as u64 {
                propose(&mut node, 100 + seq);
                empty(&node).await;
                assert!(arrived.recv().await.is_some());
            }
        };
        timeout(WAIT, all).await.expect("all values arrive");
        assert!(node.links.contains_key(&1));
    }

    /// a3: a pop that is submitted after the flush of its pass has to count at the tick before the next one. else
    /// a repeat goes on top of it
    #[tokio::test]
    async fn a_tick_before_the_flush_counts_what_waits_for_it() {
        for with_pop in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let _first = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            // the first pass of a node reopens its links
            let _turns = wait(&mut node, 1, "k", KeyType::List);
            // the peer reads nothing, so what is larger than the buffers of the socket stays in the queue
            let _stream = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            let queued = |node: &Node| node.links[&1].queued_bytes();
            let empty = async {
                while queued(&node) > 0 {
                    sleep(Duration::from_millis(5)).await;
                }
            };
            timeout(WAIT, empty)
                .await
                .expect("the first frames are out");
            let propose = |node: &mut Node, seq, len| {
                let mut large = entry(seq, &["SET", "k"]);
                large.cmds[0].push(vec![0; len].into());
                node.core.propose(node.now_ms(), large);
                node.collect_outputs();
                node.flush().unwrap();
            };
            // the queue is as full as it may be for a repeat, but for less than a pop weighs
            let limit = crate::transport::OUTBOUND_BYTE_BUDGET / 8;
            propose(&mut node, 1, limit / 4);
            let first = queued(&node);
            propose(&mut node, 2, limit / 4);
            // the frames beside a value: its own head and the vote of the owner
            let beside = queued(&node) - first - limit / 4;
            // the buffers of the socket grow while they fill, and can then hold the whole first value
            let mut before = usize::MAX;
            while queued(&node) < before {
                before = queued(&node);
                sleep(Duration::from_millis(100)).await;
            }
            let left = limit - queued(&node) - beside;
            propose(&mut node, 3, left);
            sleep(Duration::from_millis(3 * node.config.heartbeat_ms)).await;
            if with_pop {
                // it waits behind other work, so the step after a flush submits it
                node.blocking.enqueue(BlockRequest::EndTurn(2));
                let _pop = pop(&mut node, 1);
                node.finish_pass(&mut Vec::new()).unwrap();
            }
            let full = queued(&node);
            assert!(full <= limit);
            let values = |node: &Node| -> Vec<usize> {
                let sent = node.outputs.iter().map(|output| match output {
                    Output::Send { to: 1, msg, .. } => value_bytes_of(msg),
                    _ => 0,
                });
                sent.filter(|bytes| *bytes > 0).collect()
            };
            let waits = values(&node);
            assert_eq!(waits.len(), usize::from(with_pop));
            assert!(
                waits.iter().all(|pop| full + pop > limit),
                "{full} queued, {waits:?} waits, limit {limit}, last {left}"
            );
            node.tick();
            node.collect_outputs();
            let sent = values(&node).len() - waits.len();
            assert_eq!(sent, usize::from(!with_pop), "repeats");
        }
    }

    /// a3: a value of many small arguments takes more memory in the queue than bytes on the wire. the link has
    /// a budget for that too, and the core keeps within it
    #[tokio::test]
    async fn a_link_with_many_arguments_in_its_queue_stays_up() {
        for flush_each in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let _stream = accept_peer(&peer, 1).await;
            install_next_link(&mut node).await;
            for seq in 0..12 {
                let mut wide = entry(seq, &["RPUSH", "k"]);
                wide.cmds[0].resize(1 << 19, Bytes::from_static(b"1"));
                node.core.propose(node.now_ms(), wide);
                node.collect_outputs();
                if flush_each || seq == 11 {
                    node.flush().unwrap();
                }
            }
            assert!(node.links.contains_key(&1), "closed, {flush_each}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queued_medium_writes_share_wal_syncs() {
        let (syncs, _) = profile_queued_writes(48, 32 * 1024).await;
        assert!(
            (1..=3).contains(&syncs),
            "48 queued writes took {syncs} WAL syncs"
        );
    }

    pub(super) async fn profile_queued_writes(count: usize, bytes: usize) -> (u64, Duration) {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (store, _backend) = mpsc::unbounded_channel();
        node.to_store = store;
        node.flush().unwrap();
        let (one, mut read_one) = crate::transport::tests::buffered_link();
        let (two, mut read_two) = crate::transport::tests::buffered_link();
        node.links.extend([(1, one), (2, two)]);
        let before = node.wal.syncs();
        let (queue, mut requests) = mpsc::channel(count);
        let mut receivers = Vec::new();
        let value = Bytes::from(vec![b'v'; bytes]);
        for i in 0..count {
            let (reply, answer) = oneshot::channel();
            let (applied, slot) = oneshot::channel();
            receivers.push((answer, slot));
            queue
                .try_send(Request::Submit {
                    db: 0,
                    resp3: false,
                    mode: Mode::Quorum,
                    kind: EntryKind::Cmd,
                    commands: vec![Command::Plain(vec![
                        "SET".into(),
                        i.to_string().into(),
                        value.clone(),
                    ])],
                    watch: vec![],
                    reply,
                    applied,
                    early: Arc::default(),
                    retry_eval: None,
                    candidates: Default::default(),
                    boundary: None,
                    registration: None,
                    read_admission: None,
                })
                .unwrap();
        }
        let mut controls = Vec::new();
        let mut peak = Duration::ZERO;
        while let Ok(first) = requests.try_recv() {
            let began = std::time::Instant::now();
            let start = tokio::time::Instant::now();
            node.collect_request(first.into(), &mut controls).unwrap();
            for _ in 0..super::BATCH_ROUNDS {
                if !node.gather_more(start) {
                    break;
                }
                let Ok(request) = requests.try_recv() else {
                    break;
                };
                node.collect_request(request.into(), &mut controls).unwrap();
            }
            node.finish_pass(&mut controls).unwrap();
            peak = peak.max(began.elapsed());
        }
        assert_eq!(node.proposed, count as u64);
        assert!(read_one().is_some() && read_two().is_some());
        (node.wal.syncs() - before, peak)
    }

    /// an ordered pop is submitted in the pass that receives it, before the flush: after it, its
    /// proposal waited for the next tick
    #[tokio::test]
    async fn a_pop_joins_the_batch_of_its_pass() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = peer_test_node(&dir, &peer).await;
        let (reply, mut answer) = oneshot::channel();
        let (start, _started) = oneshot::channel();
        let (applied, _slot) = oneshot::channel();
        let pop = BlockRequest::Pop {
            id: 1,
            judged: 0,
            ahead: vec![],
            deadline: None,
            db: 0,
            resp3: false,
            mode: Mode::Quorum,
            command: Command::Plain(vec![]),
            boundary: None,
            start,
            reply,
            applied,
        };
        let mut controls = Vec::new();
        node.collect_request(Request::Blocking(pop).into(), &mut controls)
            .unwrap();
        assert!(controls.is_empty(), "left for after the flush");
        // this node has not joined its ring yet
        assert_eq!(answer.try_recv().unwrap(), NOT_PROPOSED);
    }

    /// a8: the origin acknowledged slot 0 while
    /// node 1 was down, every learned record is gone, the origin's backend was rebuilt (no
    /// marker) and node 1 stays down. peer 2's first heartbeat arrives (cursor 0) while the
    /// origin's frames to it go unanswered, as on a delayed link. the origin must stay LOADING
    /// until it has relearned and applied slot 0, and its first admitted read must see the
    /// acknowledged value
    #[tokio::test]
    async fn a_rebuilt_backend_stays_loading_until_the_acknowledged_slot_is_applied() {
        let dir = tempfile::tempdir().unwrap();
        let down = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let down_addr = down.local_addr().unwrap().to_string();
        drop(down);
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = node_config(
            &dir,
            vec![
                Peer {
                    id: 1,
                    addr: down_addr,
                },
                Peer {
                    id: 2,
                    addr: peer.local_addr().unwrap().to_string(),
                },
            ],
        );
        let acked = Value::Entry(entry(1, &["SET", "k", "v"]).into());
        let (mut node_wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        persist(
            &mut node_wal,
            &[
                Output::Persist(WalRecord::joined(0, 0)),
                Output::Persist(WalRecord::Accept {
                    ballot: Ballot::implicit(0),
                    owner: 0,
                    from: 0,
                    to: 1,
                    values: vec![(0, acked)],
                }),
            ],
        )
        .unwrap();
        drop(node_wal);
        until_free(&config.wal_dir);

        let (clients, requests) = crate::api::clients(8);
        let (to_store, store) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let backend = spawn_backend(store, events);
        let status = Arc::new(Status::new(&config));
        let node = tokio::spawn(run(
            config,
            requests,
            to_store,
            from_store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        ));

        let mut link = accept_peer(&peer, 2).await;
        let heartbeat = heartbeat(2, Some(0), true);
        send_msg(&mut link, &heartbeat).await;
        wait_info(&clients, "fenced:0").await;
        sleep(Duration::from_millis(150)).await;
        assert!(info(&clients).await.contains("ready:0"));
        assert_eq!(get(&clients, "k").await, LOADING);
        // the auth gate reads the ACL of the online backend before the node is ready (B6), but a
        // sign-in waits for readiness
        assert_eq!(&acl_read(&clients, false).await[..], b"$-1\r\n");
        assert_eq!(acl_read(&clients, true).await, LOADING);

        // the origin's retransmitted proposal gets its majority: peer 2's vote
        send_msg(&mut link, &heartbeat).await;
        let vote = Msg::Accepted {
            slot: 0,
            ballot: Ballot::implicit(0),
            skip: Skip::default(),
        };
        send_msg(&mut link, &vote).await;
        wait_info(&clients, "ready:1").await;
        assert_eq!(get(&clients, "k").await, b"$1\r\nv\r\n".as_slice());

        drop(clients);
        timeout(WAIT, node).await.unwrap().unwrap().unwrap();
        backend.abort();
    }

    #[tokio::test]
    async fn recovery_queues_the_decided_prefix_before_the_store_starts() {
        let items = vec![
            (0, Value::Noop),
            (1, Value::Entry(entry(1, &["SET", "k", "v"]).into())),
        ];
        for values in [vec![], items] {
            let dir = tempfile::tempdir().unwrap();
            let mut peers = Vec::new();
            for id in [1, 2] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                peers.push(Peer {
                    id,
                    addr: listener.local_addr().unwrap().to_string(),
                });
            }
            let config = node_config(&dir, peers);
            if !values.is_empty() {
                let (mut wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
                persist(
                    &mut wal,
                    &[Output::Persist(WalRecord::Decided {
                        values: values.clone(),
                    })],
                )
                .unwrap();
                drop(wal);
                until_free(&config.wal_dir);
            }
            let (send, mut store) = mpsc::unbounded_channel();
            let status = Arc::new(Status::new(&config));
            let _node = Node::open(
                config,
                send,
                Arc::new(Failpoints::new(false)),
                Arc::new(Acl::open()),
                status,
            )
            .await
            .unwrap();
            if !values.is_empty() {
                let StoreRequest::Apply(deliveries) =
                    store.try_recv().expect("recovery queued the prefix")
                else {
                    panic!("expected recovered deliveries");
                };
                let queued: Vec<_> = deliveries.into_iter().map(|d| (d.slot, d.value)).collect();
                assert_eq!(queued, values);
            }
            assert!(matches!(
                store.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }
    }

    /// a8 witness rule at the node actor: node 0 joined at fence 1, and slot 0 below it is decided without
    /// it. node 1's heartbeat (nothing accepted) arrives first, node 2's (accepted Some(0)) second. node 0 is no
    /// witness of what is below its fence, so its target must wait for node 2 and cover slot 0: LOADING until
    /// slot 0 is learned and applied, then the acknowledged value
    #[tokio::test]
    async fn a_log_is_no_witness_below_its_fence_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let late = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let witness = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = node_config(
            &dir,
            vec![
                Peer {
                    id: 1,
                    addr: late.local_addr().unwrap().to_string(),
                },
                Peer {
                    id: 2,
                    addr: witness.local_addr().unwrap().to_string(),
                },
            ],
        );
        let (mut node_wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        let joined = Output::Persist(WalRecord::joined(1, 0));
        persist(&mut node_wal, &[joined]).unwrap();
        drop(node_wal);
        until_free(&config.wal_dir);

        let (clients, requests) = crate::api::clients(8);
        let (to_store, store) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let backend = spawn_backend(store, events);
        let status = Arc::new(Status::new(&config));
        let node = tokio::spawn(run(
            config,
            requests,
            to_store,
            from_store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        ));

        let (mut late, mut witness) = tokio::join!(accept_peer(&late, 1), accept_peer(&witness, 2));
        let late_heartbeat = heartbeat(1, None, true);
        let witness_heartbeat = heartbeat(2, Some(0), true);
        until_heard(&clients, &mut late, &late_heartbeat).await;
        send_msg(&mut witness, &witness_heartbeat).await;
        sleep(Duration::from_millis(150)).await;
        assert!(info(&clients).await.contains("ready:0"));
        assert_eq!(get(&clients, "k").await, LOADING);

        // node 2 settled slot 0 with node 1 (revocation of node 0's slot); node 0 learns it
        send_msg(&mut late, &late_heartbeat).await;
        send_msg(&mut witness, &witness_heartbeat).await;
        let acked = Value::Entry(entry(1, &["SET", "k", "v"]).into());
        send_msg(
            &mut witness,
            &Msg::Entries {
                entries: vec![(0, acked)],
                noops: Vec::new(),
            },
        )
        .await;
        wait_info(&clients, "ready:1").await;
        assert_eq!(get(&clients, "k").await, b"$1\r\nv\r\n".as_slice());

        drop(clients);
        timeout(WAIT, node).await.unwrap().unwrap().unwrap();
        backend.abort();
    }

    /// a8 witness rule for a peer: slot 2 was acknowledged (node 2's own; slot 0 is node 0's, which it
    /// skips by itself) while node 0 was down. node 0 restarts (nothing accepted) and hears node 1 first, a voter
    /// below its fence: cursor 0, nothing accepted, no witness. its target must not freeze on that heartbeat:
    /// LOADING until node 2 is back and slots 0 to 2 are learned and applied, then the acknowledged value
    #[tokio::test]
    async fn a_peer_below_its_fence_is_no_witness() {
        let dir = tempfile::tempdir().unwrap();
        let lost = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let witness = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = node_config(
            &dir,
            vec![
                Peer {
                    id: 1,
                    addr: lost.local_addr().unwrap().to_string(),
                },
                Peer {
                    id: 2,
                    addr: witness.local_addr().unwrap().to_string(),
                },
            ],
        );
        let (mut node_wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        let joined = Output::Persist(WalRecord::joined(0, 0));
        persist(&mut node_wal, &[joined]).unwrap();
        drop(node_wal);
        until_free(&config.wal_dir);

        let (clients, requests) = crate::api::clients(8);
        let (to_store, store) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let backend = spawn_backend(store, events);
        let status = Arc::new(Status::new(&config));
        let node = tokio::spawn(run(
            config,
            requests,
            to_store,
            from_store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        ));

        // node 2 stays silent while it is down
        let (mut lost, mut witness) = tokio::join!(accept_peer(&lost, 1), accept_peer(&witness, 2));
        let lost_heartbeat = heartbeat(1, None, false);
        until_heard(&clients, &mut lost, &lost_heartbeat).await;
        sleep(Duration::from_millis(150)).await;
        assert!(info(&clients).await.contains("ready:0"));
        assert_eq!(get(&clients, "k").await, LOADING);

        // node 2 is back: its first heartbeat reports its accept of slot 2, then the decisions
        send_msg(&mut lost, &lost_heartbeat).await;
        send_msg(&mut witness, &heartbeat(2, Some(2), true)).await;
        sleep(Duration::from_millis(150)).await;
        assert!(info(&clients).await.contains("ready:0"));
        assert_eq!(get(&clients, "k").await, LOADING);
        let acked = Value::Entry(entry(1, &["SET", "k", "v"]).into());
        send_msg(
            &mut witness,
            &Msg::Entries {
                entries: vec![(0, Value::Noop), (1, Value::Noop), (2, acked)],
                noops: Vec::new(),
            },
        )
        .await;
        wait_info(&clients, "ready:1").await;
        assert_eq!(get(&clients, "k").await, b"$1\r\nv\r\n".as_slice());

        drop(clients);
        timeout(WAIT, node).await.unwrap().unwrap().unwrap();
        backend.abort();
    }

    /// a8 availability: node 0 was promoted at fence 1 and restarted before catching up (Joined{fence: 1},
    /// nothing below it); node 2 stays down. node 1 is a witness (it accepted slot 0). node 0 counts node 1 alone
    /// first; once it has learned slot 0 it has reached its fence and counts itself: ready with node 1 alone,
    /// without node 2 and without another restart
    #[tokio::test]
    async fn a_promoted_node_counts_itself_once_it_reaches_its_fence() {
        let dir = tempfile::tempdir().unwrap();
        let witness = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let down = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let down_addr = down.local_addr().unwrap().to_string();
        drop(down);
        let config = node_config(
            &dir,
            vec![
                Peer {
                    id: 1,
                    addr: witness.local_addr().unwrap().to_string(),
                },
                Peer {
                    id: 2,
                    addr: down_addr,
                },
            ],
        );
        let (mut node_wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        let joined = Output::Persist(WalRecord::joined(1, 0));
        persist(&mut node_wal, &[joined]).unwrap();
        drop(node_wal);
        until_free(&config.wal_dir);

        let (clients, requests) = crate::api::clients(8);
        let (to_store, store) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let backend = spawn_backend(store, events);
        let status = Arc::new(Status::new(&config));
        let node = tokio::spawn(run(
            config,
            requests,
            to_store,
            from_store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        ));

        let mut witness = accept_peer(&witness, 1).await;
        let witness_heartbeat = heartbeat(1, Some(0), true);
        until_heard(&clients, &mut witness, &witness_heartbeat).await;
        sleep(Duration::from_millis(150)).await;
        assert!(info(&clients).await.contains("ready:0"));
        assert_eq!(get(&clients, "k").await, LOADING);

        send_msg(&mut witness, &witness_heartbeat).await;
        let acked = Value::Entry(entry(1, &["SET", "k", "v"]).into());
        send_msg(
            &mut witness,
            &Msg::Entries {
                entries: vec![(0, acked)],
                noops: Vec::new(),
            },
        )
        .await;
        wait_info(&clients, "ready:1").await;
        assert_eq!(get(&clients, "k").await, b"$1\r\nv\r\n".as_slice());

        drop(clients);
        timeout(WAIT, node).await.unwrap().unwrap().unwrap();
        backend.abort();
    }

    fn value(bytes: usize) -> Value {
        Value::Entry(
            Entry {
                id: EntryId {
                    origin: 0,
                    incarnation: u64::MAX,
                    seq: u64::MAX,
                },
                ts_ms: u64::MAX,
                seed: u64::MAX,
                db: 0,
                mode: Mode::Quorum,
                kind: EntryKind::Cmd,
                keys: Vec::new(),
                cmds: vec![vec![Bytes::from(vec![b'x'; bytes])]],
                boundaries: Vec::new(),
                watch: Vec::new(),
                touches: Vec::new(),
            }
            .into(),
        )
    }

    #[test]
    fn a_catch_up_reply_keeps_the_largest_prefix_that_fits() {
        let mut records = vec![(0, value(20)), (1, value(20)), (2, value(20))];
        let limit = postcard::experimental::serialized_size(&records[0]).unwrap() * 2;
        limit_entries(&mut records, limit).unwrap();
        assert_eq!(records, vec![(0, value(20)), (1, value(20))]);
    }

    /// the auth gate's permission reads need the local backend online, and nothing else (B6); its
    /// sign-in reads need the node ready
    #[tokio::test]
    async fn acl_reads_wait_for_an_online_backend_only() {
        let dir = tempfile::tempdir().unwrap();
        let mut peers = Vec::new();
        for id in 1..=2 {
            let down = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = down.local_addr().unwrap().to_string();
            peers.push(Peer { id, addr });
        }
        let config = node_config(&dir, peers);
        let (clients, requests) = crate::api::clients(8);
        let (to_store, store) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let status = Arc::new(Status::new(&config));
        let node = tokio::spawn(run(
            config,
            requests,
            to_store,
            from_store,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            status,
        ));
        assert_eq!(acl_read(&clients, false).await, LOADING);
        let backend = spawn_backend(store, events);
        timeout(WAIT, async {
            while acl_read(&clients, false).await == LOADING {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("served once the backend is online");
        assert_eq!(&acl_read(&clients, false).await[..], b"$-1\r\n");
        assert_eq!(
            acl_read(&clients, true).await,
            LOADING,
            "no quorum, no sign-in"
        );
        assert_eq!(get(&clients, "k").await, LOADING, "no quorum, no data");
        node.abort();
        backend.abort();
    }

    #[test]
    fn a_maximum_entry_fits_in_a_peer_promise_and_wal_accept() {
        let Value::Entry(mut entry) = value(MAX_ENTRY_LEN) else {
            unreachable!()
        };
        let size = postcard::experimental::serialized_size(&entry).unwrap();
        let mut bytes = entry.cmds[0][0].clone();
        bytes.truncate(MAX_ENTRY_LEN - (size - MAX_ENTRY_LEN));
        entry.cmds[0][0] = bytes;
        assert_eq!(
            postcard::experimental::serialized_size(&entry).unwrap(),
            MAX_ENTRY_LEN
        );

        let ballot = Ballot {
            round: u32::MAX,
            node: 62,
        };
        let slot = u64::MAX - 1;
        let value = Value::Entry(entry);
        let promise = Msg::Promise {
            ballot,
            owner: 62,
            from: slot,
            to: slot + 1,
            accepted: vec![(slot, ballot, value.clone())],
            decided: Vec::new(),
            noops: Vec::new(),
        };
        let accept = WalRecord::Accept {
            ballot,
            owner: 62,
            from: slot,
            to: slot + 1,
            values: vec![(slot, value)],
        };
        assert!(postcard::experimental::serialized_size(&promise).unwrap() <= MAX_FRAME_LEN);
        // the node WAL adds an enum variant tag.
        assert!(postcard::experimental::serialized_size(&accept).unwrap() < MAX_RECORD_LEN);
    }
}
