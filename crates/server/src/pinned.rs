//! pinned backend connections (decisions B4; reusable for client tracking and MONITOR, B5): a
//! client connection that needs its own unflagged backend connection gets it from the store, opened
//! between apply batches on the backend instance the store verified.
//!
//! a task of its own (`drain`) owns the connection and its slot and reads the backend whether or not
//! the client reads, into a queue that the client's connection writes out (output.rs, which also has
//! the limits on what is held for a client). the task ends, releasing connection and slot at once, when
//! a limit is passed, the backend closes or starts to recover (a pinned connection never observes a
//! rebuilt or replayed prefix, section 10), or the store revokes the subscription.
//!
//! order: every request on the connection ends with a barrier, whose reply becomes a `Mark` in the
//! queue at the place where the request completed. the store sends the mark of an entry of this client
//! itself, in front of the entry (mark.rs). the client's reply is written at its mark.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Display;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use bytes::{Bytes, BytesMut};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout, timeout_at};
use valkeyraft_backend::{Barrier, Pinned, READ_BUFFER, Step, is_push};
use valkeyraft_cmd::{ClientSub, LocalCmd, Route, covers, parse_i64, route};

use crate::private_keys::{COLLISIONS, filter_invalidation};

mod mark;
mod output;
mod redirect;

pub(crate) use mark::asks_shards;
use mark::{Names, Private, Seen};
pub(crate) use output::{
    Account, Charge, FRAME_COST, Ineligible, Item, Output, OutputUnit, UnitId,
};
use output::{Budget, Full, free};
pub(crate) use redirect::{RedirectSink, full_invalidation, needs_resp3, redirected_message};

/// pinned connections per node: each also holds a backend client slot, beyond the applier, the
/// flagged reader and the read pool
pub(crate) const MAX_PINNED: usize = 128;
pub(crate) const PINNED_FULL: &[u8] = b"-ERR max number of clients reached\r\n";
/// longest wait for the opening of a pinned connection and the frames of one request on it
/// together; a fence is held meanwhile
pub(crate) const PIN_TIMEOUT: Duration = Duration::from_secs(5);
/// how often a pinned connection looks at the limit that depends on time
const LIMIT_CHECK: Duration = Duration::from_secs(1);

/// a store turn (A9 read fence): no apply batch starts until it is dropped
pub(crate) struct Fence {
    pub(crate) _release: oneshot::Sender<()>,
    pub(crate) read_generation: u64,
    pub(crate) script_sha: Option<Bytes>,
    /// when the holder must have finished
    pub(crate) deadline: Instant,
    /// the connection opened under this fence, when one was asked for
    pub(crate) pin: Option<Pin>,
}

pub(crate) struct OpenPin {
    pub(crate) resp3: bool,
    pub(crate) output: Option<Arc<Subscription>>,
}

/// a request on the pinned connection
#[derive(Default)]
struct Ask {
    cmds: Vec<Vec<Bytes>>,
    swap: Option<Swap>,
    unit: Option<UnitId>,
    /// the channels of the confirmations that the client does not see, in order (mark.rs)
    hidden: VecDeque<Bytes>,
    /// answered once the request's mark is queued. None: it has no mark
    done: Option<oneshot::Sender<()>>,
    capture: Option<oneshot::Sender<CapturedReply>>,
    /// blocking XREAD places its boundary only for a reply containing entries
    mark_entries: Option<Arc<AtomicBool>>,
    retiring: Option<Retiring>,
    skip_ok: usize,
    quiet: bool,
}

struct Retiring {
    frames: Vec<Item>,
    report: oneshot::Sender<Vec<Item>>,
}

/// the reply of a protocol switch must have the new protocol's HELLO shape
struct Swap {
    resp3: bool,
    mark_before_pushes: bool,
}

pub(crate) struct CapturedReply {
    pub(crate) frame: Bytes,
    _charge: Charge,
}

fn command(words: [&Bytes; 2]) -> Vec<Bytes> {
    words.map(Bytes::clone).into()
}

const SSUBSCRIBE: Bytes = Bytes::from_static(b"SSUBSCRIBE");
const SUNSUBSCRIBE: Bytes = Bytes::from_static(b"SUNSUBSCRIBE");

#[derive(Clone, Copy, PartialEq, Eq)]
struct PinIdentity {
    backend_id: i64,
    generation: u64,
}

/// the pinned connection of one client; dropping it closes the connection
pub(crate) struct Pin {
    identity: PinIdentity,
    asks: mpsc::UnboundedSender<Ask>,
    subscription: Arc<Subscription>,
    subscribers: Arc<Subscribers>,
    task: JoinHandle<()>,
    retire: Option<oneshot::Sender<()>>,
    /// the private shard channel of its marks; None in RESP2, whose subscribed clients write nothing
    channel: Option<Bytes>,
    db: Arc<AtomicU8>,
    detached: Arc<AtomicBool>,
}

impl Drop for Pin {
    fn drop(&mut self) {
        if !self.detached.load(Ordering::Acquire) && self.subscription.end_pin(self.identity) {
            self.subscription.close();
        }
    }
}

impl Pin {
    /// takes over a connection opened under a fence, with its slot
    pub(crate) fn start(
        mut conn: Pinned,
        generation: watch::Receiver<u64>,
        slot: OwnedSemaphorePermit,
        resp3: bool,
        subscribers: Arc<Subscribers>,
        output: Option<Arc<Subscription>>,
    ) -> Pin {
        /// ends the output with the task, however that ends
        struct Ends(Arc<Subscription>, Arc<AtomicBool>, PinIdentity);
        impl Drop for Ends {
            fn drop(&mut self) {
                if self.0.end_pin(self.2) && !self.1.load(Ordering::Acquire) {
                    self.0.close();
                }
            }
        }
        let (asks, requests) = mpsc::unbounded_channel();
        let (retire, retiring) = oneshot::channel();
        let identity = PinIdentity {
            backend_id: conn.client_id(),
            generation: *generation.borrow(),
        };
        let subscription = output.unwrap_or_else(|| subscribers.add(0));
        *subscription.pin.lock().expect("command pin") = Some(identity);
        let (me, all) = (subscription.clone(), subscribers.clone());
        let detached = Arc::<AtomicBool>::default();
        let guard = Ends(me.clone(), detached.clone(), identity);
        let task = tokio::spawn(async move {
            let _ends = guard;
            // the read buffer, and the copy of a frame cut from it
            let _fixed = me.account.owe(2 * READ_BUFFER);
            let opened_in = generation.clone();
            let recycle = tokio::select! {
                biased;
                () = me.output.ended() => me.output.given_up(),
                retired = retiring => retired.is_ok() && me.output.is_open(),
                Err(error) = drain(&mut conn, generation, requests, &me, &all, false) => {
                    tracing::debug!(%error, "pinned connection closed");
                    false
                }
            };
            // without a place for the reset the connection is closed here
            if recycle && let Ok(place) = all.resets.clone().try_acquire_owned() {
                let slots = slot.semaphore().clone();
                drop(slot);
                tokio::spawn(all.keep(conn, opened_in, slots, place));
            }
        });
        let channel = resp3.then(|| subscribers.names.channel());
        if let Some(own) = &channel {
            let hello = vec![Bytes::from_static(b"HELLO"), Bytes::from_static(b"3")];
            let _ = asks.send(Ask {
                cmds: vec![hello, command([&SSUBSCRIBE, own])],
                swap: Some(Swap {
                    resp3: true,
                    mark_before_pushes: false,
                }),
                quiet: true,
                hidden: [own.clone()].into(),
                ..Ask::default()
            });
        }
        Pin {
            identity,
            asks,
            subscription,
            subscribers,
            task,
            retire: Some(retire),
            channel,
            db: Arc::default(),
            detached,
        }
    }

    pub(crate) fn subscription(&self) -> &Arc<Subscription> {
        &self.subscription
    }

    pub(crate) fn resp3(&self) -> bool {
        self.channel.is_some()
    }

    pub(crate) fn backend_id(&self) -> i64 {
        self.identity.backend_id
    }

    /// gives the connection up: it is closed and its slot is free when this returns. what is queued
    /// is still written to the client
    pub(crate) async fn leave(mut self, keep_output: bool) {
        if keep_output {
            self.detached.store(true, Ordering::Release);
            self.task.abort();
        } else {
            self.subscription.output.leave();
        }
        let _ = (&mut self.task).await;
    }

    pub(crate) async fn retire(mut self, confirmations: Vec<Item>) {
        let output = self.subscription.clone();
        let unit = output.output.current_unit();
        self.detached.store(true, Ordering::Release);
        if let Some(retire) = self.retire.take() {
            // the worker may already have ended
            let _ = retire.send(());
        }
        if (&mut self.task).await.is_err() {
            output.close();
            return;
        }
        output.clear_subscriptions();
        output.output.place_with(unit, confirmations);
    }

    /// runs `cmds`; when it returns, what they produced and one mark after it are queued
    pub(crate) async fn run(&mut self, cmds: Vec<Vec<Bytes>>, deadline: Instant) -> Result<()> {
        self.ask(cmds, VecDeque::new(), deadline).await
    }

    async fn ask(
        &mut self,
        cmds: Vec<Vec<Bytes>>,
        hidden: VecDeque<Bytes>,
        deadline: Instant,
    ) -> Result<()> {
        ask(
            &self.asks,
            Ask {
                cmds,
                unit: self.subscription.output.current_unit(),
                hidden,
                ..Ask::default()
            },
            deadline,
        )
        .await
    }

    /// a mark after everything the backend has sent by now
    pub(crate) async fn barrier(&mut self) -> Result<()> {
        self.run(Vec::new(), Instant::now() + PIN_TIMEOUT).await
    }

    pub(crate) async fn quiet_barrier(&self) -> Result<()> {
        ask(
            &self.asks,
            Ask {
                quiet: true,
                ..Ask::default()
            },
            Instant::now() + PIN_TIMEOUT,
        )
        .await
    }

    /// a read in database `db`; the caller holds a fence with this deadline
    pub(crate) async fn read(
        &mut self,
        db: u8,
        argv: Vec<Bytes>,
        caching: Option<&'static str>,
        deadline: Instant,
    ) -> Result<()> {
        COLLISIONS.command(db, &argv);
        let (cmds, skip_ok) = read_commands(self.db.load(Ordering::Acquire), db, argv, caching);
        ask(
            &self.asks,
            Ask {
                cmds,
                unit: self.subscription.output.current_unit(),
                skip_ok,
                ..Ask::default()
            },
            deadline,
        )
        .await?;
        self.db.store(db, Ordering::Release);
        Ok(())
    }

    pub(crate) async fn control(
        &self,
        argv: Vec<Bytes>,
        quiet: bool,
        deadline: Instant,
    ) -> Result<Bytes> {
        Ok(capture(
            &self.asks,
            Ask {
                cmds: vec![argv],
                quiet,
                unit: self.subscription.output.current_unit(),
                ..Ask::default()
            },
            deadline,
        )
        .await?
        .frame)
    }

    pub(crate) fn blocking_read(
        &self,
        judged: u64,
        caching: Option<&'static str>,
        admission: Option<Arc<OnceLock<u64>>>,
        marked: Arc<AtomicBool>,
    ) -> BlockingRead {
        BlockingRead {
            judged,
            asks: self.asks.clone(),
            subscription: self.subscription.clone(),
            current_db: self.db.clone(),
            unit: self.subscription.output.current_unit(),
            caching,
            admission,
            marked,
        }
    }

    pub(crate) fn registration(&self, db: u8, keys: Vec<Bytes>, optin: bool) -> Registration {
        COLLISIONS.keys(db, &keys);
        Registration {
            asks: self.asks.clone(),
            subscription: self.subscription.clone(),
            current_db: self.db.clone(),
            db,
            keys,
            optin,
            after_only: false,
            failed: AtomicBool::default(),
            snapshot: None,
            upgrade: None,
            unit: self.subscription.output.current_unit(),
            pin_id: self.identity,
        }
    }

    /// a command of the subscribe family; the caller holds a fence with this deadline
    pub(crate) async fn subscribe(
        &mut self,
        argv: Vec<Bytes>,
        retiring: bool,
        deadline: Instant,
    ) -> Result<Vec<Item>> {
        let own = self.channel.clone().filter(|_| of_shards(&argv));
        let (cmds, hidden) = if let Some(own) = own.as_ref().filter(|_| argv.len() == 1) {
            // all of them, in valkey's own order, the private one among them
            let cmds = vec![argv, command([&SSUBSCRIBE, own])];
            (cmds, [own.clone(), own.clone()].into())
        } else if let Some(own) = own.as_ref().filter(|own| argv[1..].contains(own)) {
            // a client that names it gets it, as any channel; the connection takes another one
            let new = self.subscribers.names.channel();
            self.channel = Some(new.clone());
            let cmds = vec![
                command([&SUNSUBSCRIBE, own]),
                command([&SSUBSCRIBE, &new]),
                argv,
            ];
            (cmds, [own.clone(), new].into())
        } else {
            (vec![argv], VecDeque::new())
        };
        if !retiring {
            self.ask(cmds, hidden, deadline).await?;
            return Ok(Vec::new());
        }
        let (report, frames) = oneshot::channel();
        ask(
            &self.asks,
            Ask {
                cmds,
                hidden,
                retiring: Some(Retiring {
                    frames: Vec::new(),
                    report,
                }),
                quiet: true,
                ..Ask::default()
            },
            deadline,
        )
        .await?;
        frames
            .await
            .context("pinned connection lost its unsubscribe confirmations")
    }

    /// switches a RESP3 connection to RESP2 at the native HELLO reply
    pub(crate) async fn switch_to_resp2(&mut self, place_boundary: bool) -> Result<()> {
        let Some(own) = self.channel.clone() else {
            bail!("a RESP2 connection");
        };
        let hello = vec![Bytes::from_static(b"HELLO"), Bytes::from_static(b"2")];
        let cmds = vec![command([&SUNSUBSCRIBE, &own]), hello];
        let deadline = Instant::now() + PIN_TIMEOUT;
        ask(
            &self.asks,
            Ask {
                cmds,
                swap: Some(Swap {
                    resp3: false,
                    mark_before_pushes: place_boundary,
                }),
                unit: self.subscription.output.current_unit(),
                hidden: [own].into(),
                quiet: true,
                ..Ask::default()
            },
            deadline,
        )
        .await?;
        self.channel = None;
        Ok(())
    }

    pub(crate) async fn switch_to_resp3(&mut self, place_boundary: bool) -> Result<()> {
        let own = self.subscribers.names.channel();
        let unit = self.subscription.output.current_unit();
        upgrade(
            &self.asks,
            &own,
            unit,
            place_boundary,
            Instant::now() + PIN_TIMEOUT,
        )
        .await?;
        self.install_upgrade(own);
        Ok(())
    }

    pub(crate) fn install_upgrade(&mut self, channel: Bytes) {
        self.channel = Some(channel);
    }

    pub(crate) fn plan_upgrade(&self, registration: &mut Registration) {
        registration.upgrade = Some((self.subscribers.names.channel(), AtomicBool::default()));
    }

    /// a mark for the store to send in front of the next entry of this client
    pub(crate) fn boundary(&self) -> Option<Boundary> {
        let channel = self.channel.clone()?;
        let message = self.subscribers.names.token(&channel);
        let mark = valkeyraft_backend::Mark {
            channel,
            message: message.clone(),
        };
        *self.subscription.awaited.lock().expect("subscription") =
            (Some(message), self.subscription.output.current_unit());
        Some(Boundary {
            mark,
            subscription: self.subscription.clone(),
            taken: Arc::default(),
        })
    }
}

async fn upgrade(
    send: &mpsc::UnboundedSender<Ask>,
    channel: &Bytes,
    unit: Option<UnitId>,
    place_boundary: bool,
    deadline: Instant,
) -> Result<()> {
    ask(
        send,
        Ask {
            cmds: vec![
                vec!["HELLO".into(), "3".into()],
                command([&SSUBSCRIBE, channel]),
            ],
            swap: Some(Swap {
                resp3: true,
                mark_before_pushes: place_boundary,
            }),
            unit,
            hidden: [channel.clone()].into(),
            quiet: true,
            ..Ask::default()
        },
        deadline,
    )
    .await
}

async fn ask(send: &mpsc::UnboundedSender<Ask>, mut ask: Ask, deadline: Instant) -> Result<()> {
    let (done, marked) = oneshot::channel();
    ask.done = Some(done);
    send.send(ask)
        .map_err(|_| anyhow!("pinned connection is closed"))?;
    timeout_at(deadline, marked)
        .await
        .context("pinned connection timed out")?
        .context("pinned connection closed")
}

async fn capture(
    send: &mpsc::UnboundedSender<Ask>,
    request: Ask,
    deadline: Instant,
) -> Result<CapturedReply> {
    let (reply, received) = oneshot::channel();
    ask(
        send,
        Ask {
            capture: Some(reply),
            ..request
        },
        deadline,
    )
    .await?;
    received
        .await
        .context("pinned connection did not answer the command")
}

fn read_commands(
    current_db: u8,
    db: u8,
    argv: Vec<Bytes>,
    caching: Option<&'static str>,
) -> (Vec<Vec<Bytes>>, usize) {
    let mut cmds = Vec::new();
    if current_db != db {
        cmds.push(vec!["SELECT".into(), db.to_string().into()]);
    }
    if let Some(caching) = caching {
        cmds.push(vec!["CLIENT".into(), "CACHING".into(), caching.into()]);
    }
    let skip_ok = cmds.len();
    cmds.push(argv);
    (cmds, skip_ok)
}

/// registrations and optional TRACKINGINFO capture in the origin's apply turn
pub(crate) struct Registration {
    asks: mpsc::UnboundedSender<Ask>,
    subscription: Arc<Subscription>,
    current_db: Arc<AtomicU8>,
    db: u8,
    keys: Vec<Bytes>,
    optin: bool,
    after_only: bool,
    failed: AtomicBool,
    snapshot: Option<Arc<OnceLock<CapturedReply>>>,
    upgrade: Option<(Bytes, AtomicBool)>,
    unit: Option<UnitId>,
    pin_id: PinIdentity,
}

/// the XREAD in a store turn. its internal probes and the pinned read see one applied position.
pub(crate) struct BlockingRead {
    pub(crate) judged: u64,
    asks: mpsc::UnboundedSender<Ask>,
    subscription: Arc<Subscription>,
    current_db: Arc<AtomicU8>,
    unit: Option<UnitId>,
    caching: Option<&'static str>,
    admission: Option<Arc<OnceLock<u64>>>,
    marked: Arc<AtomicBool>,
}

impl BlockingRead {
    pub(crate) fn admit(&self, generation: u64) {
        if let Some(admission) = &self.admission {
            let _ = admission.set(generation);
        }
    }

    pub(crate) async fn read(&self, db: u8, argv: Vec<Bytes>) -> Result<Bytes> {
        COLLISIONS.command(db, &argv);
        let (cmds, skip_ok) = read_commands(
            self.current_db.load(Ordering::Acquire),
            db,
            argv,
            self.caching,
        );
        let reply = capture(
            &self.asks,
            Ask {
                cmds,
                skip_ok,
                quiet: true,
                unit: self.unit,
                mark_entries: Some(self.marked.clone()),
                ..Ask::default()
            },
            Instant::now() + PIN_TIMEOUT,
        )
        .await;
        let reply = reply.inspect_err(|_| {
            self.subscription.close();
        })?;
        self.current_db.store(db, Ordering::Release);
        Ok(reply.frame)
    }
}

impl Registration {
    pub(crate) fn after_apply_only(mut self) -> Self {
        self.after_only = true;
        self
    }

    pub(crate) fn collect_info(&mut self) -> Arc<OnceLock<CapturedReply>> {
        let result = Arc::new(OnceLock::new());
        self.snapshot = Some(result.clone());
        result
    }

    pub(crate) async fn before_apply(&self, deadline: Instant) -> Result<()> {
        if let Some(result) = &self.snapshot {
            // an invalidation from this EXEC changes these flags only after its reply.
            let reply = capture(
                &self.asks,
                Ask {
                    cmds: vec![vec!["CLIENT".into(), "TRACKINGINFO".into()]],
                    quiet: true,
                    ..Ask::default()
                },
                deadline,
            )
            .await?;
            ensure!(result.set(reply).is_ok(), "tracking info captured twice");
        }
        if let Some((channel, ready)) = &self.upgrade {
            upgrade(&self.asks, channel, self.unit, true, deadline).await?;
            ready.store(true, Ordering::Release);
        }
        if !self.after_only {
            self.register(deadline).await?;
        }
        Ok(())
    }

    pub(crate) async fn register(&self, deadline: Instant) -> Result<()> {
        if self.keys.is_empty() {
            return Ok(());
        }
        let mut argv = Vec::with_capacity(1 + self.keys.len());
        argv.push(Bytes::from_static(b"EXISTS"));
        argv.extend(self.keys.iter().cloned());
        let (cmds, skip_ok) = read_commands(
            self.current_db.load(Ordering::Acquire),
            self.db,
            argv,
            self.optin.then_some("YES"),
        );
        let reply = capture(
            &self.asks,
            Ask {
                cmds,
                skip_ok,
                quiet: true,
                ..Ask::default()
            },
            deadline,
        )
        .await?;
        ensure!(
            integer(&reply.frame).is_some(),
            "could not register the ordered reads"
        );
        self.current_db.store(self.db, Ordering::Release);
        Ok(())
    }

    pub(crate) fn fail(&self) {
        if self.failed.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.subscription.end_pin(self.pin_id) {
            self.subscription.fail_registration(self.pin_id);
            self.subscription.close();
        }
    }

    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(crate) fn upgraded_channel(&self) -> Option<Bytes> {
        self.upgrade
            .as_ref()
            .filter(|(_, ready)| ready.load(Ordering::Acquire))
            .map(|(channel, _)| channel.clone())
    }
}

fn integer(frame: &[u8]) -> Option<i64> {
    parse_i64(frame.strip_prefix(b":")?.strip_suffix(b"\r\n")?)
}

/// SSUBSCRIBE or SUNSUBSCRIBE
fn of_shards(argv: &[Bytes]) -> bool {
    [SSUBSCRIBE, SUNSUBSCRIBE]
        .iter()
        .any(|name| argv[0].eq_ignore_ascii_case(name))
}

/// where the own pushes of a subscribed client's entry begin: a mark behind the
/// pushes of every earlier entry. the store sends it with the entry; the client's reply is written
/// there. neither waits for the other: a client that has its reply before the entry is applied gets
/// no mark, and one whose connection is closed gets its reply without it
#[derive(Clone)]
pub(crate) struct Boundary {
    pub(crate) mark: valkeyraft_backend::Mark,
    subscription: Arc<Subscription>,
    /// by the store that sends the mark, or by a client that got its reply without one
    taken: Arc<AtomicBool>,
}

impl Boundary {
    #[cfg(test)]
    pub(crate) fn subscription(&self) -> &Arc<Subscription> {
        &self.subscription
    }

    /// for the store, before it sends the mark: false when the client does not wait for it any more
    pub(crate) fn claim(&self) -> bool {
        !self.taken.swap(true, Ordering::AcqRel)
    }

    /// for the store: the mark it sent reached no connection, so this one is gone
    pub(crate) fn lost(&self) {
        self.subscription.output.close();
    }

    /// for the client, with the entry's reply in hand: whether the store sent the mark. it sends
    /// none from now on
    pub(crate) fn placed(&self) -> bool {
        self.taken.swap(true, Ordering::AcqRel)
    }
}

/// reads the backend connection: runs the requests and queues what the backend sends, until the
/// connection must close
async fn drain(
    conn: &mut Pinned,
    mut generation: watch::Receiver<u64>,
    mut asks: mpsc::UnboundedReceiver<Ask>,
    me: &Subscription,
    all: &Subscribers,
    mut resp3: bool,
) -> Result<()> {
    struct Waiting {
        barrier: Barrier,
        ask: Ask,
    }
    let mut waiting = VecDeque::<Waiting>::new();
    let mut private = Private::default();
    // what the buffer of a frame too large for the fixed one is counted as, then the frame
    let mut large = None;
    let mut check = interval(LIMIT_CHECK);
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let (mut frame, mut counted) = tokio::select! {
            biased;
            _ = generation.changed() => bail!("the backend recovers"),
            _ = check.tick() => {
                if me.account.over_for_long() {
                    me.evict_origin(SubscriberClose::Slow);
                    bail!("the client does not keep up");
                }
                continue;
            }
            Some(ask) = asks.recv() => {
                let barrier = conn.send(&ask.cmds).await?;
                waiting.push_back(Waiting { barrier, ask });
                continue;
            }
            frame = read_frame(conn, &mut large, &me.account, |bytes, replaced| all.reserve(me, bytes, replaced)) => frame?,
        };
        // a frame already read can come from a replay
        ensure!(
            !generation.has_changed().unwrap_or(true),
            "the backend recovers"
        );
        if let Some(Waiting { ask, .. }) = waiting.pop_front_if(|w| w.barrier.matches(&frame)) {
            if let Some(retiring) = ask.retiring {
                drop(retiring.report.send(retiring.frames));
            }
            if let Some(done) = ask.done {
                if !ask.quiet {
                    me.output.place(ask.unit);
                }
                let _ = done.send(());
            }
            continue;
        }
        let mut ask = waiting.front_mut().map(|w| &mut w.ask);
        let capture = if is_push(&frame) {
            let hidden = match ask.as_deref_mut() {
                Some(ask) => &mut ask.hidden,
                None => &mut VecDeque::new(),
            };
            let mut awaited = me.awaited.lock().expect("subscription");
            frame = match private.see(frame, &all.names, hidden, &mut awaited.0) {
                Seen::Frame(frame) => frame,
                Seen::Mark => {
                    me.output.place(awaited.1.take());
                    continue;
                }
                Seen::Hidden => continue,
            };
            frame = me.translate_broken_redirect(frame);
            if frame.is_empty() {
                continue;
            }
            None
        } else if let Some(ask) = ask.as_deref_mut()
            && ask.skip_ok > 0
        {
            ensure!(
                frame == b"+OK\r\n".as_slice(),
                "pinned command prelude failed"
            );
            ask.skip_ok -= 1;
            continue;
        } else if let Some(swap) = ask.as_deref_mut().and_then(|ask| ask.swap.take()) {
            let expected = if swap.resp3 { b'%' } else { b'*' };
            ensure!(
                frame.first() == Some(&expected),
                "unexpected reply {}",
                String::from_utf8_lossy(&frame[..frame.len().min(200)]).trim_end()
            );
            resp3 = swap.resp3;
            if swap.mark_before_pushes {
                me.output.place(ask.as_ref().and_then(|ask| ask.unit));
            }
            continue;
        } else {
            ask.as_deref_mut().and_then(|ask| ask.capture.take())
        };
        let unsolicited = capture.is_none()
            && (is_push(&frame)
                || (!resp3
                    && resp2_pubsub(&frame)
                    && (me.subscribed()
                        || ask.as_ref().is_some_and(|ask| {
                            ask.cmds.iter().any(|argv| {
                                matches!(route(argv), Route::Local(LocalCmd::Subscribe))
                            })
                        }))));
        if unsolicited {
            let replaced = counted.as_ref().map_or(0, |charge| charge.bytes);
            let Some((filtered, copied)) =
                filter_invalidation(frame, |size| all.reserve(me, size + FRAME_COST, replaced))?
            else {
                continue;
            };
            frame = filtered;
            counted = copied.or(counted);
        }
        let charge = match counted {
            // the buffer of a reply of many elements was larger than the frame
            Some(mut charge) => {
                charge.shrink(frame.len() + FRAME_COST);
                charge
            }
            None => all.reserve(me, frame.len() + FRAME_COST, 0)?,
        };
        if let Some(reply) = capture {
            if let Some(ask) = ask
                && let Some(marked) = &ask.mark_entries
                && !crate::api::is_null(&frame)
                && !frame.starts_with(b"-")
            {
                marked.store(me.output.place(ask.unit), Ordering::Release);
            }
            // the requester may have stopped waiting at its deadline.
            drop(reply.send(CapturedReply {
                frame,
                _charge: charge,
            }));
            continue;
        }
        if let Some(retiring) = ask.and_then(|ask| ask.retiring.as_mut())
            && unsubscribe_confirmation(&frame)
        {
            retiring.frames.push(Item::Frame(frame, charge));
            continue;
        }
        let item = if unsolicited {
            Item::Frame(frame, charge)
        } else {
            Item::Reply(frame, charge)
        };
        me.output.push(item);
    }
}

async fn read_frame(
    conn: &mut Pinned,
    large: &mut Option<Charge>,
    account: &Account,
    reserve: impl Fn(usize, usize) -> Result<Charge>,
) -> Result<(Bytes, Option<Charge>)> {
    loop {
        match conn.step().await? {
            Step::Frame(frame) => return Ok((frame, large.take())),
            Step::Full { least, wanted } => {
                let replaced = large.as_ref().map_or(0, |charge: &Charge| charge.bytes);
                let most = account.room(replaced).saturating_sub(FRAME_COST);
                let capacity = wanted.min(most).max(least);
                let charge = reserve(capacity + FRAME_COST, replaced)?;
                conn.grow(capacity);
                *large = Some(charge);
            }
        }
    }
}

fn resp2_pubsub(frame: &[u8]) -> bool {
    [
        b"*3\r\n$7\r\nmessage\r\n".as_slice(),
        b"*4\r\n$8\r\npmessage\r\n",
        b"*3\r\n$8\r\nsmessage\r\n",
        b"*3\r\n$9\r\nsubscribe\r\n",
        b"*3\r\n$10\r\npsubscribe\r\n",
        b"*3\r\n$10\r\nssubscribe\r\n",
        b"*3\r\n$11\r\nunsubscribe\r\n",
        b"*3\r\n$12\r\npunsubscribe\r\n",
        b"*3\r\n$12\r\nsunsubscribe\r\n",
    ]
    .iter()
    .any(|prefix| frame.starts_with(prefix))
}

fn unsubscribe_confirmation(frame: &[u8]) -> bool {
    let Some(first) = frame
        .strip_prefix(b">3\r\n")
        .or_else(|| frame.strip_prefix(b"*3\r\n"))
    else {
        return false;
    };
    first.starts_with(b"$11\r\nunsubscribe\r\n")
        || first.starts_with(b"$12\r\npunsubscribe\r\n")
        || first.starts_with(b"$12\r\nsunsubscribe\r\n")
}

/// what a pinned connection may run: reads and the connection-state commands of B4. never a write,
/// it is unflagged (section 2)
pub(crate) fn pinnable(argv: &[Bytes]) -> bool {
    matches!(
        route(argv),
        Route::Read
            | Route::Script(valkeyraft_cmd::ScriptCmd::EvalShaRo)
            | Route::Local(
                LocalCmd::Subscribe
                    | LocalCmd::Ping
                    | LocalCmd::Hello
                    | LocalCmd::Select(_)
                    | LocalCmd::Client(
                        ClientSub::Caching | ClientSub::Tracking | ClientSub::TrackingInfo
                    )
            )
    )
}

/// what a pinned client is subscribed to, and as which user: the store closes it when an ACL change
/// takes away a permission it needs (B6)
pub(crate) struct Subscription {
    closed: Arc<[crate::metrics::Counter; 4]>,
    holder: Mutex<Holder>,
    pub(crate) output: Output,
    pub(crate) account: Arc<Account>,
    /// the message of the mark that places the reply the client waits for
    awaited: Mutex<(Option<Bytes>, Option<UnitId>)>,
    monitoring: AtomicBool,
    monitor_user: Mutex<Option<Bytes>>,
    pin: Mutex<Option<PinIdentity>>,
    tracking: Mutex<TrackingRoute>,
    incoming_redirect: Mutex<Weak<RedirectSink>>,
    redirect_broken: AtomicBool,
}

pub(crate) struct Redirect {
    pub(crate) client_id: i64,
    target: Weak<Subscription>,
    sink: Option<Arc<RedirectSink>>,
    pub(crate) backend_id: i64,
}

#[derive(Default)]
struct TrackingRoute {
    redirect: Option<Redirect>,
    dependency: Option<CacheDependency>,
}

/// dropping a live registration abandons the dependent cache unless a notification took it over
struct CacheDependency {
    pin_id: Option<PinIdentity>,
    recipient: Weak<Subscription>,
    redirected: bool,
    settled: bool,
}

impl CacheDependency {
    fn notify(mut self, ineligible: Ineligible) {
        self.settled = self
            .recipient
            .upgrade()
            .is_some_and(|target| target.output.invalidate_with(self.redirected, ineligible));
    }
}

impl Drop for CacheDependency {
    fn drop(&mut self) {
        if !self.settled
            && let Some(recipient) = self.recipient.upgrade()
        {
            recipient.output.close();
        }
    }
}

pub(crate) struct CacheRecipient {
    output: Arc<Subscription>,
    redirected: bool,
}

impl CacheRecipient {
    pub(crate) fn invalidate(&self) {
        self.output.output.invalidate(self.redirected);
    }

    pub(crate) fn invalidate_when_eligible(&self) {
        self.output
            .output
            .invalidate_with(self.redirected, Ineligible::Defer);
    }
}

impl Redirect {
    pub(crate) fn new(client_id: i64, target: &Arc<Subscription>, sink: Arc<RedirectSink>) -> Self {
        Self {
            client_id,
            target: Arc::downgrade(target),
            backend_id: sink.backend_id,
            sink: Some(sink),
        }
    }

    pub(crate) fn on_pin(client_id: i64, target: &Arc<Subscription>, backend_id: i64) -> Self {
        Self {
            client_id,
            target: Arc::downgrade(target),
            sink: None,
            backend_id,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.sink.as_ref().is_some_and(|sink| sink.is_closed())
    }
}

#[derive(Default)]
struct Holder {
    user: Bytes,
    channels: BTreeSet<Bytes>,
    patterns: BTreeSet<Bytes>,
    shards: BTreeSet<Bytes>,
}

impl Holder {
    fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty() && self.shards.is_empty()
    }

    /// whether the channel patterns `allowed` cover every subscription, as valkey judges it: a
    /// pattern is one of them literally (compared up to a NUL byte), a channel or shard channel
    /// matches one
    fn is_covered(&self, allowed: &BTreeSet<Bytes>) -> bool {
        let literal = |pattern: &Bytes| {
            let end = pattern.iter().position(|&b| b == 0);
            allowed.contains(&pattern[..end.unwrap_or(pattern.len())])
        };
        let matched = |name: &Bytes| allowed.iter().any(|pattern| covers(pattern, name));
        self.patterns.iter().all(literal) && self.channels.iter().chain(&self.shards).all(matched)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let holder = std::mem::take(self.holder.get_mut().expect("subscription"));
        let unread = self.output.unread();
        if !holder.is_empty() || !unread.is_empty() {
            free((holder, unread));
        }
    }
}

impl Subscription {
    fn end_pin(&self, identity: PinIdentity) -> bool {
        self.pin
            .lock()
            .expect("command pin")
            .take_if(|pin| *pin == identity)
            .is_some()
    }

    pub(crate) fn close(&self) -> i64 {
        self.close_counted(None)
    }

    fn close_counted(&self, reason: Option<SubscriberClose>) -> i64 {
        let id = self
            .pin
            .lock()
            .expect("command pin")
            .take()
            .map_or(0, |pin| pin.backend_id);
        if self.output.close()
            && let Some(reason) = reason
        {
            self.closed[reason as usize].add(1);
        }
        let route = std::mem::take(&mut *self.tracking.lock().expect("tracking route"));
        drop(route);
        id
    }

    /// Settles this frontend's route before pin cleanup can take it. A prior
    /// output loss keeps ownership of the relation and takes the fail-closed path.
    pub(crate) fn client_left(&self) {
        self.end_origin(Output::abandon, None);
    }

    pub(crate) fn close_origin(&self) -> i64 {
        self.end_origin(Output::close, None)
    }

    pub(crate) fn close_origin_for(&self, reason: SubscriberClose) -> i64 {
        self.end_origin(Output::close, Some(reason))
    }

    fn evict_origin(&self, reason: SubscriberClose) {
        self.end_origin(Output::evict, Some(reason));
    }

    fn end_origin(&self, end: fn(&Output) -> bool, reason: Option<SubscriberClose>) -> i64 {
        let (route, id) = {
            let mut tracking = self.tracking.lock().expect("tracking route");
            let mut pin = self.pin.lock().expect("command pin");
            if !end(&self.output) {
                return 0;
            }
            if let Some(reason) = reason {
                self.closed[reason as usize].add(1);
            }
            let id = pin.take().map_or(0, |pin| pin.backend_id);
            (std::mem::take(&mut *tracking), id)
        };
        if let Some(dependency) = route.dependency
            && !std::ptr::eq(dependency.recipient.as_ptr(), self)
        {
            dependency.notify(Ineligible::Defer);
        }
        id
    }

    pub(crate) fn incoming_redirect(&self) -> Option<Arc<RedirectSink>> {
        self.incoming_redirect
            .lock()
            .expect("tracking recipient")
            .upgrade()
            .filter(|sink| !sink.is_closed())
    }

    pub(crate) fn attach_redirect(&self, sink: &Arc<RedirectSink>) {
        *self.incoming_redirect.lock().expect("tracking recipient") = Arc::downgrade(sink);
    }

    pub(crate) fn place_boundary(&self) {
        self.output.place(self.output.current_unit());
    }

    pub(crate) fn has_pinned_output(&self) -> bool {
        self.pin.lock().expect("command pin").is_some()
            || self.monitor_user.lock().expect("monitor").is_some()
            || self.incoming_redirect().is_some()
    }

    pub(crate) fn set_tracking(
        self: &Arc<Self>,
        all: &Subscribers,
        enabled: bool,
        redirect: Option<Redirect>,
    ) {
        let mut tracking = self.tracking.lock().expect("tracking route");
        if !self.output.is_open() {
            return;
        }
        let failed = redirect
            .as_ref()
            .and_then(|route| route.sink.as_ref())
            .filter(|sink| sink.failed())
            .map(|sink| (sink.backend_id, sink.generation));
        let own = Arc::downgrade(self);
        let next = enabled.then(|| CacheDependency {
            pin_id: *self.pin.lock().expect("command pin"),
            recipient: redirect
                .as_ref()
                .map_or_else(|| own.clone(), |route| route.target.clone()),
            redirected: redirect.is_some(),
            settled: false,
        });
        let mut before = std::mem::replace(
            &mut *tracking,
            TrackingRoute {
                redirect,
                dependency: next,
            },
        );
        let changed = before.dependency.as_ref().is_some_and(|prior| {
            tracking.dependency.as_ref().map_or_else(
                || !Weak::ptr_eq(&prior.recipient, &own),
                |next| !Weak::ptr_eq(&prior.recipient, &next.recipient),
            )
        });
        self.redirect_broken.store(false, Ordering::Release);
        drop(tracking);
        if let Some(mut prior) = before.dependency.take() {
            if changed {
                prior.notify(Ineligible::Defer);
            } else {
                // the native identity remains, or the origin records its next-ON reset
                prior.settled = true;
            }
        }
        drop(before);
        if let Some((id, generation)) = failed {
            self.lose_redirect(all, id, generation);
        }
    }

    pub(crate) fn cache_recipient(self: &Arc<Self>) -> Option<CacheRecipient> {
        let tracking = self.tracking.lock().expect("tracking route");
        let dependency = tracking.dependency.as_ref()?;
        Some(CacheRecipient {
            output: dependency.recipient.upgrade()?,
            redirected: dependency.redirected,
        })
    }

    pub(crate) fn own_cache(self: &Arc<Self>) -> Option<bool> {
        let tracking = self.tracking.lock().expect("tracking route");
        let dependency = tracking.dependency.as_ref()?;
        dependency
            .recipient
            .ptr_eq(&Arc::downgrade(self))
            .then_some(dependency.redirected)
    }

    fn fail_registration(&self, pin_id: PinIdentity) {
        let dependency = {
            let mut tracking = self.tracking.lock().expect("tracking route");
            tracking
                .dependency
                .take_if(|relation| relation.pin_id == Some(pin_id))
        };
        if let Some(dependency) = dependency {
            dependency.notify(Ineligible::Close);
        }
    }

    pub(crate) fn redirect_broken(&self) -> bool {
        self.redirect_broken.load(Ordering::Acquire)
    }

    pub(crate) fn redirect_id(&self) -> Option<i64> {
        self.tracking
            .lock()
            .expect("tracking route")
            .redirect
            .as_ref()
            .map(|route| route.client_id)
    }

    /// the target of a lost route got its reset with the loss. what a reply after it brings is not
    /// registered, so the target gets another one
    pub(crate) fn reset_lost_target(&self) {
        let target = {
            let tracking = self.tracking.lock().expect("tracking route");
            let lost = tracking.redirect.as_ref();
            lost.filter(|_| tracking.dependency.is_none())
                .and_then(|route| route.target.upgrade())
        };
        if let Some(target) = target {
            target.output.invalidate_with(true, Ineligible::Defer);
        }
    }

    pub(crate) fn redirect_end(&self) -> Option<watch::Receiver<()>> {
        self.tracking
            .lock()
            .expect("tracking route")
            .redirect
            .as_ref()
            .and_then(|redirect| redirect.sink.as_ref())
            .map(|sink| sink.closed())
    }

    fn translate_broken_redirect(&self, frame: Bytes) -> Bytes {
        let Some(id) = frame
            .strip_prefix(redirect::REDIRECT_BROKEN)
            .and_then(integer)
        else {
            return frame;
        };
        self.broken_notice(id).unwrap_or_default()
    }

    fn broken_notice(&self, id: i64) -> Option<Bytes> {
        use redirect::REDIRECT_BROKEN as HEADER;
        let tracking = self.tracking.lock().expect("tracking route");
        // a notice for a superseded route carries only a private backend ID.
        let redirect = tracking
            .redirect
            .as_ref()
            .filter(|route| route.backend_id == id)?;
        if self.redirect_broken.swap(true, Ordering::AcqRel) {
            return None;
        }
        let mut out = BytesMut::new();
        out.extend_from_slice(HEADER);
        valkeyraft_resp::encode::integer(&mut out, redirect.client_id);
        Some(out.freeze())
    }

    fn break_redirect(&self, all: &Subscribers, id: i64) {
        // without room for it this client is closed already
        if let Some(frame) = self.broken_notice(id)
            && let Ok(charge) = all.reserve(self, frame.len() + FRAME_COST, 0)
        {
            self.output.push(Item::Frame(frame, charge));
        }
    }

    fn lose_redirect(&self, all: &Subscribers, id: i64, generation: u64) {
        let dependency = {
            let mut tracking = self.tracking.lock().expect("tracking route");
            let matches = tracking
                .redirect
                .as_ref()
                .and_then(|route| route.sink.as_ref())
                .is_some_and(|sink| sink.backend_id == id && sink.generation == generation);
            if !matches {
                return;
            }
            tracking.dependency.take()
        };
        if let Some(dependency) = dependency {
            dependency.notify(Ineligible::Close);
        }
        self.break_redirect(all, id);
    }

    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let holder = self.holder.lock().expect("subscription");
        (
            holder.channels.len(),
            holder.patterns.len(),
            holder.shards.len(),
        )
    }

    pub(crate) fn subscribed(&self) -> bool {
        self.counts() != (0, 0, 0)
    }

    fn clear_subscriptions(&self) {
        let mut holder = self.holder.lock().expect("subscription");
        if !holder.is_empty() {
            let empty = Holder {
                user: holder.user.clone(),
                ..Holder::default()
            };
            let old = std::mem::replace(&mut *holder, empty);
            drop(holder);
            free(old);
        }
    }

    pub(crate) fn monitor_user_is(&self, user: &Bytes) -> bool {
        self.monitor_user.lock().expect("monitor").as_ref() == Some(user)
    }

    pub(crate) fn start_monitoring(&self, user: &Bytes) {
        *self.monitor_user.lock().expect("monitor") = Some(user.clone());
        self.monitoring.store(true, Ordering::Release);
    }

    pub(crate) fn pause_monitoring(&self) {
        self.monitoring.store(false, Ordering::Release);
    }

    fn is_monitoring(&self) -> bool {
        self.monitoring.load(Ordering::Acquire) && self.output.is_open()
    }

    pub(crate) fn stop_monitoring(&self) {
        self.pause_monitoring();
        self.monitor_user.lock().expect("monitor").take();
    }

    pub(crate) fn end_monitor(&self) {
        self.stop_monitoring();
        self.close_origin();
    }

    /// the caller holds a store turn so the store sees one consistent subscription owner
    pub(crate) fn set_user(&self, user: &Bytes) {
        self.holder.lock().expect("subscription").user = user.clone();
    }

    /// whether `argv` is a SUNSUBSCRIBE without arguments that finds no shard channel of the client
    pub(crate) fn leaves_no_shard(&self, argv: &[Bytes]) -> bool {
        argv.len() == 1
            && argv[0].eq_ignore_ascii_case(&SUNSUBSCRIBE)
            && self.holder.lock().expect("subscription").shards.is_empty()
    }

    /// records a subscribe or unsubscribe command that the backend runs; false once nothing is left
    pub(crate) fn record(&self, argv: &[Bytes]) -> bool {
        let mut holder = self.holder.lock().expect("subscription");
        let holder = &mut *holder;
        let name = argv[0].to_ascii_lowercase();
        let (names, adds) = match name.as_slice() {
            b"subscribe" => (&mut holder.channels, true),
            b"psubscribe" => (&mut holder.patterns, true),
            b"ssubscribe" => (&mut holder.shards, true),
            b"unsubscribe" => (&mut holder.channels, false),
            b"punsubscribe" => (&mut holder.patterns, false),
            _ => (&mut holder.shards, false),
        };
        match &argv[1..] {
            added if adds => names.extend(added.iter().cloned()),
            [] => names.clear(),
            removed => removed.iter().for_each(|name| {
                names.remove(name);
            }),
        }
        !holder.is_empty()
    }
}

#[derive(Clone, Copy)]
pub(crate) enum SubscriberClose {
    Slow,
    Memory,
    Revoked,
    Recovery,
}

/// the pinned clients of this node, and what they hold together
pub(crate) struct Subscribers {
    all: Mutex<Vec<Weak<Subscription>>>,
    monitors: Mutex<Vec<Weak<Subscription>>>,
    pub(crate) monitor_gate: tokio::sync::RwLock<()>,
    names: Names,
    /// where each other node answers, for the lines of its commands. a node that has left can still have some
    pub(crate) origins: Mutex<BTreeMap<valkeyraft_proto::NodeId, String>>,
    budget: Arc<Budget>,
    /// connections that their clients gave up, as new
    pub(crate) idle: Mutex<Vec<Pinned>>,
    /// places for those that are being made new: neither used nor idle, they count nowhere else
    resets: Arc<Semaphore>,
    /// the names that revocations have judged
    #[cfg(test)]
    pub(crate) judged: std::sync::atomic::AtomicUsize,
    read_generation: AtomicU64,
    pub(crate) closed: Arc<[crate::metrics::Counter; 4]>,
}

impl Subscribers {
    /// `memory`: the bytes held for all of them at most, 0 for no such limit
    pub(crate) fn new(memory: usize) -> Subscribers {
        Subscribers {
            all: Mutex::default(),
            monitors: Mutex::default(),
            monitor_gate: tokio::sync::RwLock::new(()),
            names: Names::default(),
            origins: Mutex::default(),
            budget: Arc::new(Budget::new(memory)),
            idle: Mutex::default(),
            resets: Arc::new(Semaphore::new(MAX_PINNED)),
            #[cfg(test)]
            judged: Default::default(),
            read_generation: Default::default(),
            closed: Default::default(),
        }
    }

    pub(crate) fn add(&self, backend_id: i64) -> Arc<Subscription> {
        let account = Account::new(self.budget.clone());
        let subscription = Arc::new(Subscription {
            closed: self.closed.clone(),
            holder: Mutex::default(),
            output: Output::new(account.clone()),
            account,
            awaited: Mutex::default(),
            monitoring: AtomicBool::default(),
            monitor_user: Mutex::default(),
            pin: Mutex::new((backend_id != 0).then_some(PinIdentity {
                backend_id,
                generation: 0,
            })),
            tracking: Mutex::default(),
            incoming_redirect: Mutex::default(),
            redirect_broken: AtomicBool::default(),
        });
        let mut all = self.all.lock().expect("subscribers");
        all.retain(|s| s.strong_count() > 0);
        all.push(Arc::downgrade(&subscription));
        subscription
    }

    pub(crate) fn monitor(
        &self,
        existing: Option<Arc<Subscription>>,
        user: &Bytes,
    ) -> Arc<Subscription> {
        let subscription = existing.unwrap_or_else(|| self.add(0));
        subscription.start_monitoring(user);
        let mut monitors = self.monitors.lock().expect("monitors");
        let entry = Arc::downgrade(&subscription);
        monitors.retain(|monitor| monitor.strong_count() > 0 && !monitor.ptr_eq(&entry));
        monitors.push(entry);
        subscription
    }

    /// whether a new event can be admitted; the relay still owns already queued events
    pub(crate) fn has_monitors(&self) -> bool {
        self.monitors
            .lock()
            .expect("monitors")
            .iter()
            .filter_map(Weak::upgrade)
            .any(|monitor| monitor.is_monitoring())
    }

    pub(crate) fn monitor_users(&self) -> BTreeSet<Bytes> {
        self.monitor_targets()
            .into_iter()
            .filter_map(|monitor| monitor.monitor_user.lock().expect("monitor").clone())
            .collect()
    }

    pub(crate) fn revoke_monitors(&self, users: &BTreeSet<Bytes>) -> Vec<i64> {
        let mut closed = Vec::new();
        for monitor in self.monitor_targets() {
            if monitor
                .monitor_user
                .lock()
                .expect("monitor")
                .as_ref()
                .is_some_and(|user| users.contains(user))
            {
                let id = monitor.close_origin_for(SubscriberClose::Revoked);
                if id != 0 {
                    closed.push(id);
                }
            }
        }
        closed
    }

    pub(crate) fn monitor_line(&self, db: u8, source: impl Display, argv: &[Bytes]) {
        self.monitor_lines(source, std::iter::once((db, argv)));
    }

    pub(crate) fn monitor_lines(
        &self,
        source: impl Display,
        commands: impl Iterator<Item = (u8, impl AsRef<[Bytes]>)>,
    ) {
        let targets = self.monitor_targets();
        if targets.is_empty() {
            return;
        }
        let Some(batch) = crate::monitor::Batch::prepare(&source.to_string(), commands) else {
            return;
        };
        let batch = Arc::new(batch);
        for monitor in targets {
            match self.reserve(&monitor, batch.charge + FRAME_COST, 0) {
                Ok(charge) if monitor.monitoring.load(Ordering::Acquire) => {
                    monitor.output.push(Item::Monitor(batch.clone(), charge));
                }
                Ok(_) | Err(_) => {}
            }
        }
    }

    fn monitor_targets(&self) -> Vec<Arc<Subscription>> {
        let mut monitors = self.monitors.lock().expect("monitors");
        monitors.retain(|monitor| monitor.strong_count() > 0);
        monitors
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|monitor| monitor.is_monitoring())
            .collect()
    }

    /// those that hold memory here, one that gave its connection up included
    fn holders(&self) -> Vec<Arc<Subscription>> {
        let all = self.all.lock().expect("subscribers");
        all.iter().filter_map(Weak::upgrade).collect()
    }

    fn live(&self) -> impl Iterator<Item = Arc<Subscription>> {
        self.holders()
            .into_iter()
            .filter(|s| s.output.is_open() && s.has_pinned_output())
    }

    pub(crate) fn count(&self) -> usize {
        self.live().count()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.budget.used()
    }

    pub(crate) fn read_generation(&self) -> u64 {
        self.read_generation.load(Ordering::Acquire)
    }

    pub(crate) fn quorum_lost(&self) {
        // advance before queueing. an already admitted reply either sees the new
        // generation afterwards or finishes writing before the first reset is queued.
        self.read_generation.fetch_add(1, Ordering::AcqRel);
        let mut recipients: BTreeMap<_, CacheRecipient> = BTreeMap::new();
        for recipient in self.live().filter_map(|origin| origin.cache_recipient()) {
            recipients
                .entry(Arc::as_ptr(&recipient.output))
                .and_modify(|existing| existing.redirected |= recipient.redirected)
                .or_insert(recipient);
        }
        for recipient in recipients.into_values() {
            recipient.invalidate();
        }
    }

    fn end_redirects(&self, id: i64, generation: u64) {
        for origin in self.live() {
            origin.lose_redirect(self, id, generation);
        }
    }

    /// the backend recovers: every connection opened to it so far is closed, also one whose task has
    /// not noticed yet. one that its client gave up still writes out what it has
    pub(crate) fn close_all(&self) {
        let mut affected = BTreeMap::new();
        for origin in self.holders() {
            if let Some(recipient) = origin.cache_recipient() {
                affected.insert(Arc::as_ptr(&recipient.output), recipient.output);
            }
            if origin.output.is_open() && origin.has_pinned_output() {
                affected.insert(Arc::as_ptr(&origin), origin);
            }
        }
        for subscription in affected.into_values() {
            subscription.close_counted(Some(SubscriberClose::Recovery));
        }
    }

    pub(crate) fn clear_idle_pins(&self) {
        self.idle.lock().expect("idle connections").clear();
    }

    /// makes a connection that its client gave up a new one and keeps it for the next client, so that
    /// clients that come and go do not open one each time inside a store turn (B4). nobody waits for
    /// this. no more are kept than there are free `slots`, none from before a recovery, and `_place` is
    /// held until the connection is idle or closed.
    ///
    /// native reset refuses a connection that has used tracking. redirect sinks never enter here
    async fn keep(
        self: Arc<Self>,
        mut conn: Pinned,
        generation: watch::Receiver<u64>,
        slots: Arc<Semaphore>,
        _place: OwnedSemaphorePermit,
    ) {
        if let Ok(Ok(())) = timeout(PIN_TIMEOUT, conn.reset()).await {
            let mut idle = self.idle.lock().expect("idle connections");
            // a recovery changes the generation first and then clears `idle`: one that comes after this
            // look finds the connection there
            let recovered = generation.has_changed().unwrap_or(true);
            if !recovered && idle.len() < slots.available_permits() {
                idle.push(conn);
            }
        }
    }

    /// a connection that a client gave up, to the backend process `run_id`
    pub(crate) fn reuse(&self, run_id: &str) -> Option<Pinned> {
        let mut idle = self.idle.lock().expect("idle connections");
        std::iter::from_fn(|| idle.pop()).find(|c| c.run_id() == run_id && c.is_idle())
    }

    pub(crate) fn users(&self) -> BTreeSet<Bytes> {
        self.live()
            .filter_map(|subscription| {
                let holder = subscription.holder.lock().expect("subscription");
                (!holder.is_empty()).then(|| holder.user.clone())
            })
            .collect()
    }

    /// counts `bytes` in for `me`, before they are allocated, in place of `replaced`. while the node
    /// holds too much for them, the client that holds most is closed, which takes it out of the total;
    /// an error when that is `me`, or `me` alone holds too much
    fn reserve(&self, me: &Subscription, bytes: usize, replaced: usize) -> Result<Charge> {
        let granted = || match me.account.charge(bytes, replaced) {
            Ok(charge) => Ok(Some(charge)),
            Err(Full::Node) => Ok(None),
            Err(Full::Client) => {
                me.evict_origin(SubscriberClose::Slow);
                Err(anyhow!("the client does not keep up"))
            }
        };
        if let Some(charge) = granted()? {
            return Ok(charge);
        }
        // one at a time, so that two that need room do not close two clients for it
        let _eviction = self.budget.eviction.lock().expect("eviction");
        loop {
            if let Some(charge) = granted()? {
                return Ok(charge);
            }
            let largest = self
                .holders()
                .into_iter()
                .filter(|s| !s.output.is_closed())
                .max_by_key(|s| s.account.held())
                .filter(|s| s.account.held() > me.account.held() + bytes);
            let Some(largest) = largest else {
                me.evict_origin(SubscriberClose::Memory);
                bail!("the node holds too much for its subscribers");
            };
            crate::log::limited!(
                info,
                None,
                held = largest.account.held(),
                "closing the subscriber that holds most: the node holds too much for them"
            );
            largest.evict_origin(SubscriberClose::Memory);
        }
    }

    /// the reply of a command as if no connection had a private channel (mark.rs)
    pub(crate) fn hide(&self, argv: &[Bytes], reply: Bytes) -> Bytes {
        mark::hide(&self.names, argv, reply, |name| {
            let subscribed = |s: &Arc<Subscription>| {
                s.holder.lock().expect("subscription").shards.contains(name)
            };
            self.live().filter(subscribed).count() as i64
        })
    }

    /// closes every subscriber signed in as `user` that holds a subscription which the channel
    /// patterns `allowed` do not cover. nothing that the backend sends from here on reaches its client.
    /// returns the backend's ids of their connections, which their tasks close a moment later
    pub(crate) fn revoke(&self, user: &Bytes, allowed: &BTreeSet<Bytes>) -> Vec<i64> {
        let mut closed = Vec::new();
        for subscription in self.live() {
            let holder = subscription.holder.lock().expect("subscription");
            if holder.user != *user {
                continue;
            }
            #[cfg(test)]
            self.judged.fetch_add(
                holder.channels.len() + holder.patterns.len() + holder.shards.len(),
                Ordering::Relaxed,
            );
            if !holder.is_covered(allowed) {
                crate::log::limited!(
                    info,
                    None,
                    "closing a subscriber whose channel permissions were revoked"
                );
                let id = subscription.close_origin_for(SubscriberClose::Revoked);
                if id != 0 {
                    closed.push(id);
                }
            }
        }
        closed
    }
}

#[cfg(test)]
pub(crate) mod tests;
