use std::collections::{BTreeMap, HashMap};
use std::io;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use bytes::{Bytes, BytesMut};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use valkeyraft_backend::Hints;
use valkeyraft_cmd::{
    ClientSub, Command, LocalCmd, Route, TxnCmd, command_identity, reply_elements, route,
    route_queued, route_subscribed,
};
use valkeyraft_proto::{EntryKind, Mode, Slot, Watch};
use valkeyraft_resp::{ProtocolError, encode};

use crate::api::{Asker, Clients, Request, is_fence};
use crate::auth::Acl;
use crate::config::Config;
use crate::drain::{State, reached};
use crate::metrics::RequestRoute;
use crate::pinned::{OutputUnit, PINNED_FULL, Pin, Subscription, asks_shards};
use crate::status::Status;
use crate::transport::MAX_FRAME_LEN;

mod admin;
mod auth;
mod blocking;
mod commandlog;
mod exec;
mod input;
mod local;
mod members;
mod monitor;
mod pubsub;
mod relay;
mod socket;
use socket::{ClientIo, Reader, Writer};
pub(crate) use socket::{HANDSHAKES, Listeners};
mod script;
mod spop;

mod tracking;

pub(crate) use admin::{CLIENT_REPLY_BUDGET, LOCAL_REPLY_TOO_LARGE};
use blocking::LongLooks;
pub(crate) use input::RequestMemory;
use input::{Account, End, Input, NO_MEMORY, Share};
use relay::Relay;

/// sockets that are read out after their connection has ended, beyond `max_clients`, and for how
/// long. further ones are closed at once
const MAX_RETIRING: usize = 64;
const RETIRE_TIME: Duration = Duration::from_secs(5);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(25);
const MAX_REQUEST_BYTES: usize = MAX_FRAME_LEN;
/// bytes of one read from a client
const READ: usize = 8 * 1024;
/// bytes that are read from a client and parsed, about a millisecond of the smallest arguments, before
/// another task gets the thread
const PORTION: usize = 8 * READ;
const MAX_TRANSACTION_COMMANDS: usize = 4096;
const MAX_REPLY_ELEMENTS: u64 = 10_000_000;
const OK: Bytes = Bytes::from_static(b"+OK\r\n");
/// valkey's tcp-keepalive default: an idle peer that is gone is found after this, with two more probes
/// at a third of it
const KEEPALIVE: Duration = Duration::from_secs(300);

/// reserves the error frame for each unresolved element before allocating local replies.
pub(crate) struct ExecReplyBudget {
    remaining: usize,
}

impl ExecReplyBudget {
    fn new(limit: usize, elements: usize) -> Self {
        Self {
            remaining: limit - array_header_len(elements) - elements * LOCAL_REPLY_TOO_LARGE.len(),
        }
    }

    pub(crate) fn slot_limit(&self) -> usize {
        self.remaining + LOCAL_REPLY_TOO_LARGE.len()
    }

    pub(crate) fn finish(&mut self, mut reply: Bytes) -> Bytes {
        if reply.len() > self.slot_limit() {
            reply = Bytes::from_static(LOCAL_REPLY_TOO_LARGE);
        }
        self.remaining = self.slot_limit() - reply.len();
        reply
    }

    fn forwarded(&mut self) {
        self.remaining = self.slot_limit();
    }
}

fn array_header_len(count: usize) -> usize {
    count.max(1).ilog10() as usize + b"*0\r\n".len()
}

fn bulk_encoded_len(payload: usize) -> usize {
    payload + array_header_len(payload) + b"\r\n".len()
}

/// ends with S2 of a stop. a node without its actor drops it (`crate::beside`)
pub(crate) async fn serve(
    listener: Listeners,
    config: Config,
    clients: Clients,
    acl: Arc<Acl>,
    hints: Arc<Hints>,
    status: Arc<Status>,
    memory: Arc<RequestMemory>,
) -> Result<()> {
    let mut pending = socket::Handshakes::default();
    let stall = if config.debug_faults {
        std::env::var("VR_TEST_CLIENT_WRITE_STALL_MS")
            .ok()
            .and_then(|ms| ms.parse().ok())
            .map(Duration::from_millis)
    } else {
        None
    }
    .unwrap_or(relay::WRITE_STALL);
    let mut stop = status.drain.states();
    let mut handles = HashMap::new();
    let mut listener = Some(listener);
    let registry = admin::Registry::default();
    let scripts = Arc::default();
    let mut connections = JoinSet::new();
    let mut retiring = JoinSet::new();
    let long_looks = Arc::<LongLooks>::default();
    let mut id = 0;
    while listener.is_some() || !connections.is_empty() || !retiring.is_empty() {
        status
            .drain
            .clients
            .store(connections.len(), Ordering::Relaxed);
        let next = if listener.is_some() {
            State::Closing
        } else {
            State::Settling
        };
        tokio::select! {
            // a client that has left gives its place back before the next one is judged
            biased;
            Some(finished) = connections.join_next_with_id() => match finished {
                Ok((id, unread)) => {
                    handles.remove(&id);
                    if let Some(unread) = unread
                        && retiring.len() < MAX_RETIRING
                    {
                        retiring.spawn(timeout(RETIRE_TIME, retire(unread)));
                    }
                }
                Err(error) => {
                    handles.remove(&error.id());
                    crate::log::limited!(warn, None, %error, "client task failed");
                }
            },
            Some(_) = retiring.join_next() => {}
            () = reached(&mut stop, next) => {
                // S2: no client comes any more, and the connections see it too
                if listener.take().is_some() {
                    pending = socket::Handshakes::default();
                    continue;
                }
                // its end
                status.drain.clients_cut.store(connections.len(), Ordering::Release);
                let mut left: Vec<(Arc<AtomicU8>, tokio::task::AbortHandle)> =
                    handles.into_values().collect();
                left.sort_by_key(|(phase, _)| phase.load(Ordering::Relaxed));
                for (_, connection) in left {
                    connection.abort();
                }
                break;
            }
            (stream, peer) = async { listener.as_ref().unwrap().next(&mut pending, &acl.metrics.handshake_failures).await }, if listener.is_some() => {
                if connections.len() >= config.max_clients {
                    status.client_limit.add(1);
                    tracing::debug!(%peer, "client refused: max_clients reached");
                    if retiring.len() < MAX_RETIRING {
                        retiring.spawn(timeout(RETIRE_TIME, stream.refuse()));
                    } else if !stream.tls {
                        let _ = rustix::io::write(stream.tcp(), PINNED_FULL);
                    }
                    continue;
                }
                let Ok(local) = stream.tcp().local_addr() else { continue };
                id += 1;
                let mut session = Session::new(clients.clone(), config.default_mode, id, local, peer, acl.clone(), None, hints.clone());
                session.long_looks = long_looks.clone();
                session.memory = Account::new(memory.clone());
                session.admin.register(&registry, id, stream.tcp().as_raw_fd());
                session.scripts = Arc::clone(&scripts);
                session.stop = stop.clone();
                session.refresh_client_info();
                let phase = session.phase.clone();
                let handle = connections.spawn(async move {
                    connection(stream, session, stall).await.unwrap_or_else(|error| {
                        tracing::debug!(%peer, %error, "client connection closed");
                        None
                    })
                });
                handles.insert(handle.id(), (phase, handle));
            }
        }
    }
    status.drain.clients.store(0, Ordering::Relaxed);
    status.drain.clients_gone.store(true, Ordering::Release);
    Ok(())
}

async fn accept_client<F>(accept: impl Fn() -> F) -> (TcpStream, SocketAddr)
where
    F: Future<Output = io::Result<(TcpStream, SocketAddr)>>,
{
    loop {
        match accept().await {
            Ok(client) => return client,
            Err(error) => {
                crate::log::limited!(warn, None, %error, "client accept failed");
                sleep(ACCEPT_RETRY_DELAY).await;
            }
        }
    }
}

/// a peer that vanished without closing must not hold its connection, its pinned slot or the keys its
/// blocking command waits on (B2) for ever
fn set_keepalive(stream: &TcpStream) -> io::Result<()> {
    use rustix::net::sockopt;
    sockopt::set_tcp_keepidle(stream, KEEPALIVE)?;
    sockopt::set_tcp_keepintvl(stream, KEEPALIVE / 3)?;
    sockopt::set_tcp_keepcnt(stream, 3)?;
    sockopt::set_socket_keepalive(stream, true)?;
    Ok(())
}

/// serves a client. the socket is given back when it holds input that nobody has read: a close now
/// would reset it, and linux then drops what the client has not received yet, the last reply too
async fn connection(
    stream: ClientIo,
    session: Session,
    stall: Duration,
) -> Result<Option<OwnedReadHalf>> {
    struct CloseOutput(Arc<Subscription>);
    impl Drop for CloseOutput {
        fn drop(&mut self) {
            self.0.close();
        }
    }
    let _close = CloseOutput(session.output.clone());
    let nodelay = if stream.tls {
        Ok(())
    } else {
        stream.tcp().set_nodelay(true)
    };
    nodelay
        .and_then(|()| set_keepalive(stream.tcp()))
        .inspect_err(|_| {
            session.auth.acl().metrics.handshake_failures.add(1);
        })?;
    let (tls, peer) = (stream.tls, session.peer);
    let (mut input, output) = stream.split(stall);
    // a reply of an earlier command can still be on its way, whatever ended this one
    if let Err(error) = converse(&mut input, output, session).await {
        tracing::debug!(%peer, %error, "client connection closed");
    }
    if !tls && rustix::io::ioctl_fionread(&*input.tcp)? == 0 {
        return Ok(None);
    }
    drop(input.input);
    let tcp = Arc::into_inner(input.tcp).expect("both halves dropped");
    Ok(Some(tcp.into_split().0))
}

/// throws away what a client still sends, until it has seen the end and closes its side
async fn retire(mut unread: OwnedReadHalf) {
    let _ = tokio::io::copy(&mut unread, &mut tokio::io::sink()).await;
}

/// what a client of a node that serves nobody again hears
async fn over(end: &mut watch::Receiver<Option<&'static [u8]>>) -> &'static [u8] {
    match end.wait_for(Option::is_some).await.map(|word| *word) {
        Ok(Some(word)) => word,
        // the sender lives as long as the session
        _ => std::future::pending().await,
    }
}

async fn redirect_closed(redirect: &mut Option<tokio::sync::watch::Receiver<()>>) {
    match redirect {
        Some(end) => drop(end.changed().await),
        None => std::future::pending().await,
    }
}

/// serves the client until one side ends the connection. at the return the sending side is shut down,
/// and nothing of the session is left
async fn converse(stream: &mut Reader, output: Writer, mut session: Session) -> Result<()> {
    let mut relay = Relay::new(output, session.output.clone());
    let mut input = Input::new(session.memory.clone());
    // the request in hand may be larger than valkey allows before the sign-in
    let mut large = false;
    let mut portion = 0;
    let last = loop {
        match input.parse(large) {
            Ok(Some((argv, used))) => {
                large = false;
                if argv.is_empty() {
                    continue;
                }
                if session
                    .redirect_end()
                    .is_some_and(|end| end.has_changed().is_err())
                {
                    return Ok(());
                }
                session.admin.sent = relay.written();
                session.note_command(&argv, &input.bytes);
                session.enter(Phase::Other);
                let unit = OutputUnit::start(session.output.clone());
                relay.suppress_replies(!session.admin.replies.enabled());
                session.request_route = RequestRoute::Local;
                let response = if session.waits(&argv) {
                    let before = input.bytes.len();
                    let response = session
                        .block(argv, stream, &mut input, &mut relay, &unit)
                        .await?;
                    session.admin.received += input.bytes.len() - before;
                    match response {
                        Some(response) => response,
                        None => return Ok(()),
                    }
                } else {
                    relay.during(session.handle(argv, used)).await??
                };
                // the write of an early ack is still on its way with its arguments
                if !matches!(&response, Response::Early(..)) {
                    input.command_done();
                }
                let pinned_reply = matches!(&response, Response::PinnedReply(_));
                let (reply, applied, close, push) = match response {
                    Response::Reply(reply) | Response::PinnedReply(reply) => {
                        (reply, None, false, false)
                    }
                    Response::Push(frame) => (frame, None, false, true),
                    Response::Submitted(reply, applied) | Response::Early(reply, applied) => {
                        (reply, Some(applied), false, false)
                    }
                    Response::Quit => (OK, None, true, false),
                    Response::Close(reply) => (reply, None, true, false),
                };
                session
                    .auth
                    .acl()
                    .metrics
                    .replied(session.request_route, &reply);
                unit.place_if_local();
                let visible = session.admin.replies.finish_command();
                let cacheable_reply =
                    visible && !reply.starts_with(b"-") && !reply.starts_with(b"*-");
                let reply = if visible || push { reply } else { Bytes::new() };
                session.enter(Phase::Writes);
                relay.reply(Some(unit.id()), reply, pinned_reply).await?;
                session.enter(if session.txn.is_some() {
                    Phase::InMulti
                } else {
                    Phase::Other
                });
                relay.set_view(session.resp3, session.subscribed());
                drop(unit);
                let pending = session.tracking.pending_read.take();
                let crossed_loss = pending.filter(|read| {
                    cacheable_reply
                        && read.admission.get().is_some_and(|admitted| {
                            *admitted != session.auth.acl().subscribers.read_generation()
                        })
                });
                if let Some(target) = session.tracking.after_reply.take() {
                    target.invalidate_when_eligible();
                } else if let Some(target) = crossed_loss.map(|read| read.recipient) {
                    target.invalidate();
                }
                // RESP3 tells the client that the route is lost, and RESP2 ends this connection for it
                if !session.resp3
                    && let Some(pin) = &session.pubsub.pin
                {
                    pin.subscription().reset_lost_target();
                }
                session.admin.sent = relay.written();
                session.admin.executed += 1;
                session.clear_command_args();
                session.refresh_client_info();
                if close {
                    relay.notify().await;
                    return Ok(());
                }
                if relay.closed() || session.leaves() {
                    return Ok(());
                }
                relay.during(session.follow_protocol()).await??;
                // the reply can be an early ack. hold later requests until local apply.
                if let Some(applied) = applied {
                    match relay.during(applied).await? {
                        Ok(slot) => session.last_write = slot.or(session.last_write),
                        Err(_) => return Ok(()),
                    }
                    input.command_done();
                }
                if relay.closed() || session.leaves() {
                    return Ok(());
                }
            }
            Ok(None) => {
                let mut redirect = session.redirect_end();
                let read = tokio::select! {
                    // a pinned connection that ended: how a subscriber learns of a backend rebuild
                    // or LOADING, of a revoked permission, or that it does not keep up
                    ended = relay.run() => return ended,
                    () = redirect_closed(&mut redirect) => return Ok(()),
                    () = reached(&mut session.stop, State::Closing), if session.txn.is_none() => return Ok(()),
                    // no message comes any more, also when the subscription is newer than the end
                    _ = over(&mut session.over), if session.hears_pushes() => return Ok(()),
                    () = session.auth.changed() => {
                        if relay.during(session.user_removed()).await? {
                            session.close_deleted_user();
                            return Ok(());
                        }
                        if relay.closed() {
                            return Ok(());
                        }
                        continue;
                    }
                    read = input.read(&mut stream.input) => read,
                };
                let count = match read {
                    Ok(0) => {
                        session.output.client_left();
                        return Ok(());
                    }
                    Ok(count) => count,
                    Err(End::Lost(lost)) => {
                        session.output.client_left();
                        return Err(lost.into());
                    }
                    Err(end) => break refusal(end),
                };
                session.admin.received += count;
                portion += count;
                if portion >= PORTION {
                    portion -= PORTION;
                    tokio::task::yield_now().await;
                }
            }
            Err(End::Protocol(
                err @ (ProtocolError::UnauthenticatedMultibulkLength
                | ProtocolError::UnauthenticatedBulkLength),
            )) => match relay.during(session.may_send_large()).await?? {
                // a client that was closed meanwhile has no pushes left that would tell
                Ok(true) if relay.closed() => return Ok(()),
                // the header is still in the buffer
                Ok(true) => large = true,
                Ok(false) => break error(&format!("ERR {err}")),
                Err(refusal) => break refusal,
            },
            Err(end) => break refusal(end),
        }
    };
    // the client may take its last reply late or never: what it holds goes before that
    drop(input);
    session.txn = None;
    if session.admin.replies.enabled() {
        relay.reply(None, last, false).await?;
    }
    relay.notify().await;
    session.output.client_left();
    Ok(())
}

/// the last reply of a client whose input cannot be read on
fn refusal(end: End) -> Bytes {
    match end {
        End::NoMemory => error(NO_MEMORY),
        End::TooLarge => error("ERR Protocol error: request too large"),
        End::Protocol(err) => {
            // a byte that the text shows goes out as it came, like valkey's %c
            let text = format!("ERR {err}").replace(['\r', '\n'], " ");
            let text: Vec<u8> = text.chars().map(|c| c as u8).collect();
            let mut reply = BytesMut::new();
            encode::error(&mut reply, &text);
            reply.freeze()
        }
        End::Lost(_) => unreachable!("a lost connection gets no reply"),
    }
}

#[derive(Default)]
struct SubmitRetry {
    eval: bool,
    guard: Option<(u64, Arc<AtomicBool>)>,
}

enum Response {
    Reply(Bytes),
    PinnedReply(Bytes),
    Push(Bytes),
    Submitted(Bytes, oneshot::Receiver<Option<Slot>>),
    /// the early +OK of a blind write (A1), never of a transaction
    Early(Bytes, oneshot::Receiver<Option<Slot>>),
    Quit,
    /// write, then close the connection
    Close(Bytes),
}

struct Session {
    clients: Clients,
    /// shared by the waiters of the node (B2)
    long_looks: Arc<LongLooks>,
    /// what the connection holds of the request memory of the node
    memory: Arc<Account>,
    default_mode: Mode,
    id: i64,
    local_addr: SocketAddr,
    peer: SocketAddr,
    db: u8,
    resp3: bool,
    mode: Mode,
    name: Bytes,
    lib_name: Bytes,
    lib_version: Bytes,
    txn: Option<Transaction>,
    /// the slot of the connection's last applied write (WAIT)
    last_write: Option<Slot>,
    auth: auth::SessionAuth,
    watch: BTreeMap<(u8, Bytes), Watch>,
    pubsub: pubsub::PubSub,
    hints: Arc<Hints>,
    admin: admin::State,
    monitor: Option<Arc<crate::pinned::Subscription>>,
    tracking: tracking::State,
    scripts: Arc<Mutex<script::Cache>>,
    output: Arc<Subscription>,
    stop: watch::Receiver<State>,
    over: watch::Receiver<Option<&'static [u8]>>,
    phase: Arc<AtomicU8>,
    request_route: RequestRoute,
}

/// which connections a stop cuts first when its time for the clients is over
#[repr(u8)]
enum Phase {
    /// it has proposed nothing
    InMulti,
    /// its reply is not taken
    Writes,
    Other,
}

struct Transaction {
    args: Vec<Vec<Bytes>>,
    bytes: usize,
    reply_elements: u64,
    dirty: bool,
    /// of the queued commands, dropped after them
    share: Share,
}

impl Transaction {
    fn new(account: &Arc<Account>) -> Self {
        Self {
            args: Vec::new(),
            bytes: 0,
            reply_elements: 0,
            dirty: false,
            share: Share::queue(account.clone()),
        }
    }
}

fn charge_reply_elements(remaining: u64, argv: &[Bytes]) -> Option<u64> {
    remaining.checked_sub(reply_elements(argv)?)
}

/// names the command whose reply positions do not fit any more; `passes` says what they do
fn over_reply_elements(argv: &[Bytes], passes: &str, limit: u64) -> Bytes {
    let name = command_identity(argv).unwrap_or_default();
    let name = String::from_utf8_lossy(&name);
    error(&format!(
        "ERR '{name}' {passes} above the ValkeyRaft limit of {limit} reply elements"
    ))
}

impl Session {
    // RESP2 cannot carry a broken-redirect push on the tracking connection.
    fn redirect_end(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        if self.resp3 {
            return None;
        }
        self.pubsub.pin.as_ref()?.subscription().redirect_end()
    }

    #[allow(clippy::too_many_arguments)]
    fn new(
        clients: Clients,
        default_mode: Mode,
        id: i64,
        local_addr: SocketAddr,
        peer: SocketAddr,
        acl: Arc<Acl>,
        output: Option<Arc<Subscription>>,
        hints: Arc<Hints>,
    ) -> Self {
        let output = output.unwrap_or_else(|| acl.subscribers.add(0));
        Self {
            clients: clients.of(acl.life()),
            request_route: RequestRoute::Local,
            long_looks: Arc::default(),
            memory: Account::new(RequestMemory::new(usize::MAX)),
            default_mode,
            id,
            local_addr,
            peer,
            db: 0,
            resp3: false,
            mode: default_mode,
            name: Bytes::new(),
            lib_name: Bytes::new(),
            lib_version: Bytes::new(),
            txn: None,
            last_write: None,
            over: acl.over(),
            auth: auth::SessionAuth::new(acl),
            watch: BTreeMap::new(),
            pubsub: pubsub::PubSub::default(),
            hints,
            admin: admin::State::default(),
            monitor: None,
            tracking: tracking::State::default(),
            scripts: Arc::default(),
            output,
            // nobody tells it to stop, unless `serve` gives it another one
            stop: watch::Sender::new(State::Serving).subscribe(),
            phase: Arc::new(AtomicU8::new(Phase::Other as u8)),
        }
    }

    fn enter(&self, phase: Phase) {
        self.phase.store(phase as u8, Ordering::Relaxed);
    }

    /// a subscriber, a monitor or a client that tracks its reads
    fn hears_pushes(&self) -> bool {
        self.pubsub.pin.is_some() || self.monitor.is_some()
    }

    /// the node stops, and the connection is not in the middle of a transaction; or its life is over
    fn leaves(&self) -> bool {
        self.clients.is_over() || self.txn.is_none() && *self.stop.borrow() >= State::Closing
    }

    /// a command and, on a subscribed connection, the place of its reply among the pushes
    async fn handle(&mut self, argv: Vec<Bytes>, wire_bytes: usize) -> Result<Response> {
        let command = &argv[0];
        let exec = command.eq_ignore_ascii_case(b"exec");
        let client = command.eq_ignore_ascii_case(b"client");
        let keep_caching = client
            || command.eq_ignore_ascii_case(b"multi")
            || (self.txn.is_some() && !exec && !command.eq_ignore_ascii_case(b"discard"));
        let response = self.dispatch(argv, wire_bytes, MAX_REPLY_ELEMENTS).await?;
        if !keep_caching
            || (exec && self.txn.is_none())
            || (client && matches!(&response, Response::Reply(reply) if reply.starts_with(b"-")))
        {
            self.tracking.caching = false;
        }
        Ok(self.ordered(response).await)
    }

    async fn dispatch(
        &mut self,
        argv: Vec<Bytes>,
        wire_bytes: usize,
        reply_limit: u64,
    ) -> Result<Response> {
        let context = self.in_pubsub_context();
        let signs_in =
            argv[0].eq_ignore_ascii_case(b"auth") || argv[0].eq_ignore_ascii_case(b"hello");
        let auth_line = (signs_in
            && !context
            && self.txn.is_none()
            && self.auth.acl().subscribers.has_monitors()
            && crate::monitor::native(&argv))
        .then(|| argv.clone());
        // the gate answers AUTH and HELLO itself; a subscribed RESP2 connection may run neither,
        // which valkey refuses after the arity and before anybody is signed in
        let argv = if context && signs_in {
            argv
        } else {
            let gate = self.authorize(argv).await?;
            if signs_in && self.txn.is_none() {
                self.reauthorize_monitor().await?;
            }
            match gate {
                auth::Gate::Pass(argv) => argv,
                auth::Gate::Done(response) => {
                    if let Some(argv) = auth_line
                        && monitor::admitted(&response, &argv)
                    {
                        self.monitor_line(self.db, &argv).await;
                    }
                    return Ok(response);
                }
            }
        };
        let route = if self.txn.is_some() {
            route_queued(&argv)
        } else if context {
            route_subscribed(&argv)
        } else {
            route(&argv)
        };
        self.request_route = RequestRoute::from(&route);
        let ring = argv[0].eq_ignore_ascii_case(b"ring");
        let ring_sub = argv.get(1).map(Bytes::as_ref).filter(|_| ring);
        let info = ring_sub.is_some_and(|sub| sub.eq_ignore_ascii_case(b"info"));
        let debug = ring_sub.is_some_and(|sub| sub.eq_ignore_ascii_case(b"debug"));
        let backup = ring_sub.is_some_and(|sub| sub.eq_ignore_ascii_case(b"backup"));
        let members = ring_sub.is_some_and(|sub| sub.eq_ignore_ascii_case(b"members"));
        let change = ring_sub.is_some_and(members::is_change);
        // multi must enter locally even while unavailable so pipelined commands belong to the transaction.
        // the auth gate has already refused these to a connection that is not signed in;
        // inside MULTI a HELLO is queued, so it passes the check like any queued command
        let status_exempt = (argv[0].eq_ignore_ascii_case(b"hello") && self.txn.is_none())
            || argv[0].eq_ignore_ascii_case(b"quit")
            || argv[0].eq_ignore_ascii_case(b"reset")
            || info
            || members
            // the node judges an order by itself, and a transaction takes none
            || change
            // refused in a transaction, which stays as it was
            || (backup && self.txn.is_some())
            || matches!(route, Route::Local(LocalCmd::Client(ClientSub::Reply)))
            || matches!(route, Route::Txn(TxnCmd::Multi));
        // direct reads and proposals are admitted by the actor. local actions and
        // transaction queueing have no other admission check.
        let direct = self.txn.is_none()
            && match route {
                Route::Read | Route::Write | Route::Script(_) | Route::Local(LocalCmd::Watch) => {
                    true
                }
                Route::Local(LocalCmd::Subscribe) => self.subscribe_takes_fence(&argv),
                _ => false,
            };
        // a refused EXEC or DISCARD ends the transaction in any argument form
        let ends_txn =
            argv[0].eq_ignore_ascii_case(b"exec") || argv[0].eq_ignore_ascii_case(b"discard");
        if !status_exempt && !direct {
            let status = self.request(Request::Check).await?;
            if !(status == OK || (debug || backup) && is_fence(&status)) {
                if ends_txn && self.txn.take().is_some() {
                    self.watch.clear();
                } else if let Some(txn) = self.txn.as_mut() {
                    txn.dirty = true;
                }
                return Ok(Response::Reply(status));
            }
        }
        if !matches!(route, Route::Reject(_)) {
            self.record_command(&argv);
        }
        let capture = self.auth.acl().subscribers.has_monitors()
            && !matches!(
                route,
                Route::Reject(_)
                    | Route::Local(
                        LocalCmd::Ring | LocalCmd::Monitor | LocalCmd::Quit | LocalCmd::Reset
                    )
            )
            && (self.txn.is_none() || matches!(route, Route::Txn(_)));
        let event = capture.then(|| auth_line.unwrap_or_else(|| argv.clone()));
        let db = self.db;
        let response = match route {
            Route::Local(LocalCmd::Quit) => Ok(self.leave(Response::Quit).await),
            Route::Local(LocalCmd::Reset) => {
                // the pushes before it, then nothing more
                let response = self
                    .leave(Response::Reply(Bytes::from_static(b"+RESET\r\n")))
                    .await;
                self.reset();
                Ok(response)
            }
            Route::Local(LocalCmd::Ring) if info || debug || backup || members => {
                self.ring(argv).await
            }
            Route::Local(LocalCmd::Ring) if change => self.change_members(argv).await,
            Route::Txn(cmd) => self.transaction(cmd).await,
            Route::Reject(reject) if ends_txn && self.txn.take().is_some() => {
                self.watch.clear();
                Ok(Response::Reply(error(&format!(
                    "EXECABORT Transaction discarded: {}",
                    reject
                        .message
                        .strip_prefix("ERR ")
                        .unwrap_or(&reject.message)
                ))))
            }
            route if self.txn.is_some() => Ok(Response::Reply(self.queue(
                route,
                argv,
                wire_bytes,
                reply_limit,
            ))),
            Route::Script(cmd) => self.script(cmd, argv).await,
            Route::Read | Route::Write if charge_reply_elements(reply_limit, &argv).is_none() => {
                Ok(Response::Reply(over_reply_elements(
                    &argv,
                    "is",
                    reply_limit,
                )))
            }
            Route::Local(LocalCmd::Subscribe) => self.subscribe(argv).await,
            Route::Local(LocalCmd::Monitor) => self.monitor().await,
            Route::Local(LocalCmd::Client(ClientSub::List)) => {
                let reply = match self.prepare_client_list(&argv[2..]).await? {
                    Ok(filters) => self.render_client_list(&filters, CLIENT_REPLY_BUDGET),
                    Err(reply) => reply,
                };
                Ok(Response::Reply(reply))
            }
            Route::Local(LocalCmd::Client(
                ClientSub::Tracking
                | ClientSub::Caching
                | ClientSub::GetRedir
                | ClientSub::TrackingInfo,
            )) => self.tracking_command(argv).await,
            Route::Local(LocalCmd::Ping) if self.subscribed() => self.on_pin(argv).await,
            Route::Local(LocalCmd::Hello) if self.pubsub.pin.is_some() => {
                let reply = self.local(LocalCmd::Hello, &argv);
                self.hello_on_pin(reply).await
            }
            Route::Read if commandlog::shows(&argv) => {
                Ok(Response::Reply(self.command_log(argv).await?))
            }
            Route::Read if self.pubsub.pin.is_some() && !asks_shards(&argv) => {
                self.read_on_pin(argv).await
            }
            Route::Read => {
                let reply = self
                    .request(|reply| Request::Read {
                        db: self.db,
                        resp3: self.resp3,
                        argv,
                        reply,
                    })
                    .await?;
                Ok(Response::Reply(reply))
            }
            Route::Block(_) => unreachable!("standalone blocking commands run at the socket"),
            Route::Write => {
                if crate::proposal::wide(&argv) {
                    let mut argv = argv;
                    loop {
                        let generation = self.auth.checked;
                        let command = crate::proposal::prepare_wide(
                            argv.clone(),
                            self.db,
                            true,
                            crate::node::wall_ms(),
                        )
                        .await?;
                        let retry = Arc::new(AtomicBool::new(false));
                        let registration = self.ordered_read_registration(&argv);
                        let response = self
                            .submit(
                                EntryKind::Cmd,
                                self.mode,
                                vec![command],
                                vec![],
                                registration,
                                Some((generation, retry.clone())),
                            )
                            .await?;
                        if !retry.load(Ordering::Acquire) {
                            break Ok(response);
                        }
                        match self.authorize(argv).await? {
                            auth::Gate::Pass(raw) => argv = raw,
                            auth::Gate::Done(response) => break Ok(response),
                        }
                    }
                } else {
                    let registration = self.ordered_read_registration(&argv);
                    self.submit(
                        EntryKind::Cmd,
                        self.mode,
                        vec![Command::Plain(argv)],
                        vec![],
                        registration,
                        None,
                    )
                    .await
                }
            }
            Route::Local(LocalCmd::Acl(sub)) => self.acl(sub, argv).await,
            Route::Local(LocalCmd::Watch) => self.watch(argv).await,
            Route::Local(LocalCmd::Ring) => self.ring(argv).await,
            Route::Local(cmd) => Ok(Response::Reply(self.local(cmd, &argv))),
            Route::Reject(reject) => Ok(Response::Reply(error(&reject.message))),
        }?;
        if let Some(argv) = event
            && monitor::admitted(&response, &argv)
        {
            let db = if argv[0].eq_ignore_ascii_case(b"select") {
                self.db
            } else {
                db
            };
            self.monitor_line(db, &argv).await;
        }
        Ok(response)
    }

    /// the answer to anything but a write. one that comes after the end of this life can rest on the new data, for
    /// which nobody has judged the user, so it goes nowhere
    async fn request<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Request) -> Result<T> {
        let answer = self.ask(make).await?;
        self.goes_on()?;
        Ok(answer)
    }

    /// for each place where this session waited, before it changes or tells anything that others can see
    fn goes_on(&self) -> Result<()> {
        ensure!(!self.clients.is_over(), "all client sessions have ended");
        Ok(())
    }

    async fn ask<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Request) -> Result<T> {
        let (send, reply) = oneshot::channel();
        self.clients
            .send(make(send))
            .await
            .map_err(|_| anyhow!("client actor stopped"))?;
        reply.await.context("client actor dropped reply")
    }

    async fn watch(&mut self, argv: Vec<Bytes>) -> Result<Response> {
        let mut keys: Vec<_> = argv
            .into_iter()
            .skip(1)
            .filter(|key| !self.watch.contains_key(&(self.db, key.clone())))
            .collect();
        keys.sort_unstable();
        keys.dedup();
        if keys.is_empty() {
            return Ok(Response::Reply(self.request(Request::Check).await?));
        }
        let observed = self
            .request(|reply| Request::Watch {
                db: self.db,
                keys,
                reply,
            })
            .await?;
        match observed {
            Ok(watches) => {
                self.watch
                    .extend(watches.into_iter().map(|w| ((w.db, w.key.clone()), w)));
                Ok(Response::Reply(OK))
            }
            Err(response) => Ok(Response::Reply(response)),
        }
    }

    async fn submit(
        &mut self,
        kind: EntryKind,
        mode: Mode,
        commands: Vec<Command>,
        watch: Vec<Watch>,
        registration: Option<crate::pinned::Registration>,
        guard: Option<(u64, Arc<AtomicBool>)>,
    ) -> Result<Response> {
        Ok(self
            .submit_attempt(
                kind,
                mode,
                commands,
                watch,
                registration,
                SubmitRetry { eval: false, guard },
            )
            .await?
            .0)
    }

    async fn submit_attempt(
        &mut self,
        kind: EntryKind,
        mode: Mode,
        commands: Vec<Command>,
        watch: Vec<Watch>,
        registration: Option<crate::pinned::Registration>,
        SubmitRetry {
            eval: can_retry,
            guard,
        }: SubmitRetry,
    ) -> Result<(Response, bool)> {
        let candidates = self.candidates(&commands, &watch).await?;
        let (apply, applied) = oneshot::channel();
        let early = Arc::new(AtomicBool::new(false));
        let registration = registration.map(Arc::new);
        let retry_eval = can_retry.then(|| Arc::new(AtomicBool::new(false)));
        let boundary = self
            .pubsub
            .pin
            .as_ref()
            .filter(|_| {
                (self.tracking.mode.is_some() && kind != EntryKind::Barrier)
                    || commands
                        .iter()
                        .any(|c| c.argv().is_some_and(pubsub::publishes))
            })
            .and_then(Pin::boundary);
        // no `request`: what became of a write is told in each case
        let output = self
            .ask(|reply| {
                let request = Request::Submit {
                    db: self.db,
                    resp3: self.resp3,
                    mode,
                    kind,
                    commands,
                    watch,
                    reply,
                    applied: apply,
                    early: early.clone(),
                    retry_eval: retry_eval.clone(),
                    candidates,
                    boundary: boundary.clone(),
                    registration: registration.clone(),
                    read_admission: self
                        .tracking
                        .pending_read
                        .as_ref()
                        .map(|read| read.admission.clone()),
                };
                match &guard {
                    Some((generation, retry)) => Request::Prepared {
                        generation: *generation,
                        retry: retry.clone(),
                        request: Box::new(request),
                    },
                    None => request,
                }
            })
            .await?;
        if guard.is_some_and(|(_, retry)| retry.load(Ordering::Acquire)) {
            return Ok((Response::Submitted(output, applied), false));
        }
        if retry_eval.is_some_and(|retry| retry.load(Ordering::Relaxed)) {
            self.tracking.pending_read = None;
            return Ok((Response::Submitted(output, applied), true));
        }
        if boundary.is_some_and(|b| b.placed()) {
            self.output.output.expect_backend_boundary();
        }
        if let Some(registration) = registration {
            if registration.failed() {
                return Ok((Response::Close(Bytes::new()), false));
            }
            if let Some(channel) = registration.upgraded_channel()
                && let Some(pin) = self.pubsub.pin.as_mut()
            {
                pin.install_upgrade(channel);
            }
        }
        let response = if early.load(Ordering::Relaxed) {
            Response::Early(output, applied)
        } else {
            Response::Submitted(output, applied)
        };
        Ok((response, false))
    }

    async fn ring(&mut self, mut argv: Vec<Bytes>) -> Result<Response> {
        let sub = &argv[1];
        let reply = if sub.eq_ignore_ascii_case(b"info") && argv.len() == 2 {
            self.request(Request::Info).await?
        } else if sub.eq_ignore_ascii_case(b"members") && argv.len() == 2 {
            self.request(Request::Members).await?
        } else if sub.eq_ignore_ascii_case(b"debug") {
            let args = argv.split_off(2);
            self.request(|reply| Request::Debug(args, reply)).await?
        } else if sub.eq_ignore_ascii_case(b"backup") && argv.len() == 3 {
            // no path comes from a client: the label is a part of a file name
            let label = |c: &u8| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-');
            match std::str::from_utf8(&argv[2]) {
                _ if self.txn.is_some() => error("ERR RING BACKUP is not allowed in a transaction"),
                Ok(name) if (1..=64).contains(&name.len()) && name.as_bytes().iter().all(label) => {
                    let name = name.to_owned();
                    let user = String::from_utf8_lossy(&self.auth.user).into_owned();
                    let addr = self.peer;
                    // a backup leaves a file or none, and its client hears it also when the session ends meanwhile
                    self.ask(|reply| Request::Backup(name, Asker { user, addr }, reply))
                        .await?
                }
                _ => error("ERR RING BACKUP requires a label of 1 to 64 letters, digits, _ and -"),
            }
        } else if sub.eq_ignore_ascii_case(b"sync") && argv.len() == 2 {
            return self
                .submit(EntryKind::Barrier, Mode::Quorum, vec![], vec![], None, None)
                .await;
        } else if sub.eq_ignore_ascii_case(b"mode") && argv.len() == 2 {
            bulk(self.mode.as_str().as_bytes())
        } else if sub.eq_ignore_ascii_case(b"mode") && argv.len() == 3 {
            if let Some(mode) = Mode::parse(&argv[2]) {
                self.mode = mode;
                OK
            } else {
                error("ERR invalid RING MODE")
            }
        } else {
            error("ERR syntax error")
        };
        Ok(Response::Reply(reply))
    }

    async fn transaction(&mut self, cmd: TxnCmd) -> Result<Response> {
        let reply = match cmd {
            TxnCmd::Multi if self.txn.is_some() => error("ERR MULTI calls can not be nested"),
            TxnCmd::Multi => {
                self.txn = Some(Transaction::new(&self.memory));
                OK
            }
            TxnCmd::Discard if self.txn.take().is_some() => {
                self.watch.clear();
                OK
            }
            TxnCmd::Discard => error("ERR DISCARD without MULTI"),
            TxnCmd::Exec => {
                let Some(txn) = self.txn.take() else {
                    return Ok(Response::Reply(error("ERR EXEC without MULTI")));
                };
                let watch = std::mem::take(&mut self.watch);
                return self.exec(txn, watch).await;
            }
        };
        Ok(Response::Reply(reply))
    }

    fn queue(
        &mut self,
        route: Route,
        argv: Vec<Bytes>,
        wire_bytes: usize,
        reply_limit: u64,
    ) -> Bytes {
        let txn = self.txn.as_mut().expect("active transaction");
        let reply = match route {
            // AUTH, HELLO in every form and the ACL subcommands run at EXEC (exec.rs)
            Route::Read
            | Route::Write
            | Route::Script(_)
            | Route::Local(
                LocalCmd::Unwatch
                | LocalCmd::Auth
                | LocalCmd::Hello
                | LocalCmd::Acl(_)
                | LocalCmd::Client(
                    ClientSub::Capa
                    | ClientSub::Info
                    | ClientSub::List
                    | ClientSub::Caching
                    | ClientSub::GetRedir
                    | ClientSub::TrackingInfo,
                ),
            ) => {
                let bytes = wire_bytes + argv.len() * size_of::<Bytes>() + size_of::<Vec<Bytes>>();
                match charge_reply_elements(reply_limit - txn.reply_elements, &argv) {
                    None => over_reply_elements(&argv, "brings the transaction", reply_limit),
                    Some(remaining)
                        if txn.args.len() < MAX_TRANSACTION_COMMANDS
                            && txn.bytes + bytes <= MAX_REQUEST_BYTES =>
                    {
                        if !txn.share.take_request() {
                            txn.dirty = true;
                            return error(NO_MEMORY);
                        }
                        txn.bytes += bytes;
                        txn.reply_elements = reply_limit - remaining;
                        txn.args.push(argv);
                        return Bytes::from_static(b"+QUEUED\r\n");
                    }
                    Some(_) => error("ERR transaction too large"),
                }
            }
            Route::Reject(reject) => error(&reject.message),
            Route::Local(LocalCmd::Select(_)) => error("ERR SELECT inside MULTI is not supported"),
            _ => error("ERR command inside MULTI is not supported"),
        };
        txn.dirty = true;
        reply
    }
}

fn error(text: &str) -> Bytes {
    let mut buf = BytesMut::new();
    encode::error(&mut buf, text.as_bytes());
    buf.freeze()
}

fn bulk(value: &[u8]) -> Bytes {
    let mut buf = BytesMut::new();
    encode::bulk(&mut buf, value);
    buf.freeze()
}

#[cfg(test)]
pub(crate) mod tests;
