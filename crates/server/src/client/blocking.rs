//! client side of the blocking commands (docs/decisions.md B2): the timeout, kept from the receipt
//! of the command; the turns the node grants; and the client socket, watched for a disconnect
//! while the command waits. the deadline and a disconnect cut every step before a proposal

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use super::Reader;
use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use tokio::io::Interest;
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep, sleep_until};
use valkeyraft_cmd::{BlockCmd, Blocking, Command, KeyType, Route, blocking, route};
use valkeyraft_resp::{parse_bulk, split_array};

use super::{Input, OK, Relay, Response, Session, auth::Gate, error, input::End};
use crate::api::{
    AGAIN, BlockRequest, Clients, ENDED, FirstRead, Grant, Keys, LOADING, NOT_PROPOSED, REMOVED,
    ReadBatch, Request, is_null,
};
use crate::auth::Acl;
use crate::drain::{State, reached};
use crate::node::wall_ms;
use crate::pinned::{BlockingRead, OutputUnit, Pin, Subscription};

/// how often a waiter retries a read or a pop refused while the node is fenced or LOADING
const RETRY: Duration = Duration::from_millis(100);
/// how often a client that waits with a full buffer is looked at for its close
const HUNG_UP: Duration = Duration::from_millis(100);
/// how long the first try of a command, and each turn after it, may take whatever its timeout: the
/// timeout ends only the waiting, so a short one never hides an element that is there, or an error
pub(super) const FIRST_TRY: Duration = Duration::from_millis(100);
/// a command with more keys, or more bytes of key names, does not look at all of them in each turn, and
/// its pop names one key: what a small write costs does not follow what the command waits on. a pop that
/// has to name more bytes than this in one key and its destination is refused
const FEW_KEYS: usize = 128;
/// the same for an XREAD: a written key wakes two pops at most, but every reader of a stream
pub(super) const FEW_STREAMS: usize = 8;
pub(super) const FEW_BYTES: usize = 8 * 1024;
const LONG_NAMES: &str =
    "ERR key and destination names of more than 8192 bytes are not supported in a blocking pop";
/// what such a command reads at once, and all the woken waiters of a node together. the store serves
/// everybody else between two portions
pub(super) const PORTION: usize = 512;
pub(super) const PORTION_BYTES: usize = 64 * 1024;
/// a look that takes no more of a portion than this many keys goes at once: those of all the clients of a
/// node are 32 portions at the default of max_clients. an XREAD of few streams looks at no more for a
/// written one
const SHORT_LOOK: usize = 2 * FEW_STREAMS;
/// how often WAIT polls the applied slots of the other nodes
const POLL: Duration = Duration::from_millis(10);
/// the reply of TYPE for a missing key
const NO_KEY: &[u8] = b"+none\r\n";
const WRONGTYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

/// one turn of a waiter
enum Turn {
    /// the client's reply
    Done(Bytes),
    /// nothing for this waiter: it waits again
    Again,
    /// the node begins the turn anew: its next grant is on the way
    Renewed,
    Timeout,
    Closed,
}

/// a command that waits, and what its turns know
struct Waiting {
    id: u64,
    spec: Blocking,
    key_type: KeyType,
    /// the command as its client sent it. its permissions are always judged by these arguments: a rule can
    /// allow a first argument only, and what is read or ordered for the client can have another one
    argv: Vec<Bytes>,
    /// XREAD without BLOCK, which its turns read, with an id for each `$` after the first of them; empty
    /// for a pop
    read: Vec<Bytes>,
    /// the end of the wait; of the first try until that is over
    deadline: Option<Instant>,
    timeout: Option<Instant>,
    /// the ACL generation its permissions were last checked in
    judged: u64,
    /// the keys of a pop an earlier waiter of this node waits on: not this one's to pop
    reserved: HashSet<Bytes>,
    /// it has not waited yet: it runs as a command that just arrived
    arrival: bool,
    /// an incoming XREAD whose names together exceed one portion shares the store with other reads
    large_first_read: bool,
    /// it looks at its keys though none of them was written, as far as it knows: the whole database was,
    /// or its timeout has passed
    wide: bool,
    /// the positions of the keys whose pop the node took back, until its next turn comes
    renewed: Range<usize>,
    /// the key that held an element for an earlier waiter when the timeout had passed
    later: Option<usize>,
    /// it has more than a few keys: it looks only at those written since it looked last
    many: bool,
    // of a command with many keys, by position in its key list
    /// the keys in the order of their names, once one of them has to be found
    places: Vec<usize>,
    /// those last seen with another type. no other key holds anything that this waiter knows of
    strange: BTreeSet<usize>,
    read_mark: Option<Arc<AtomicBool>>,
    pending_read: Option<super::tracking::PendingRead>,
}

/// the looks of the woken waiters of a node: one portion at a time for all of them, in turn
pub(super) struct LongLooks {
    /// the keys that may be read now, of one portion
    room: Arc<Semaphore>,
    /// looks answered so far: while it grows, they go on
    done: AtomicU64,
}

impl Default for LongLooks {
    fn default() -> Self {
        Self {
            room: Arc::new(Semaphore::new(PORTION)),
            done: AtomicU64::new(0),
        }
    }
}

/// what the keys of a pop, read in the caller's order, say about it
enum Outlook {
    Nothing,
    /// worth ordering, for the key at this position; wrong_type: valkey would answer WRONGTYPE for
    /// these types
    Pop {
        first: usize,
        wrong_type: bool,
    },
    /// WRONGTYPE for a key the pop cannot name, because an earlier waiter waits on it
    WrongType,
}

/// the registration of a wait with the node; however the wait ends, its waiter is removed
struct Registration {
    clients: Clients,
    id: u64,
}

impl Registration {
    fn new(clients: Clients) -> Self {
        static WAITS: AtomicU64 = AtomicU64::new(0);
        Self {
            clients,
            id: WAITS.fetch_add(1, Ordering::Relaxed),
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let id = self.id;
        let remove = move || Request::Blocking(BlockRequest::Remove(id));
        if let Err(mpsc::error::TrySendError::Full(())) = self.clients.try_send(remove())
            && let Ok(runtime) = Handle::try_current()
        {
            // a full mailbox only delays it: the node drains it without this connection
            let clients = self.clients.clone();
            runtime.spawn(async move {
                let _ = clients.send(remove()).await;
            });
        }
    }
}

/// the client connection while a command waits: a disconnect ends the wait, pipelined
/// requests stay in the buffer for after the reply
struct Socket<'a> {
    stream: &'a mut Reader,
    input: &'a mut Input,
    user: Option<BlockedUser>,
    output: Arc<Subscription>,
    redirect: Option<watch::Receiver<()>>,
    stop: watch::Receiver<State>,
    over: watch::Receiver<Option<&'static [u8]>>,
    retry: mpsc::Sender<oneshot::Sender<()>>,
}

struct BlockedUser {
    clients: Clients,
    acl: Arc<Acl>,
    name: Bytes,
    epoch: u64,
    changes: watch::Receiver<u64>,
}

impl BlockedUser {
    async fn deleted(&mut self) {
        while !(self.clients.is_over() || self.acl.deleted_since(&self.name, self.epoch)) {
            if self.changes.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

impl Socket<'_> {
    async fn skip_boundary(&self) -> Result<()> {
        let (go_on, resumed) = oneshot::channel();
        self.retry
            .send(go_on)
            .await
            .context("blocking reply relay stopped")?;
        resumed.await.context("blocking reply relay stopped")
    }

    /// resolves when the connection or one of its output routes ends, the signed-in user is deleted, or the
    /// node stops
    async fn closed(&mut self) {
        let deleted = async {
            match &mut self.user {
                Some(user) => user.deleted().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = Self::disconnected(self.stream, self.input) => {},
            () = deleted => {},
            () = self.output.output.closed() => {},
            () = super::redirect_closed(&mut self.redirect) => {},
            () = reached(&mut self.stop, State::Closing) => {},
        }
    }

    async fn disconnected(stream: &mut Reader, input: &mut Input) {
        let mut portion = 0;
        loop {
            match input.read(&mut stream.input).await {
                // the command that waits is in order. what is behind it is refused after its reply, if
                // there is no room for it then either
                Err(End::TooLarge | End::NoMemory) => {
                    return Self::hung_up(&stream.tcp).await;
                }
                Ok(0) | Err(_) => return,
                Ok(count) => {
                    portion += count;
                    if portion >= super::PORTION {
                        portion = 0;
                        tokio::task::yield_now().await;
                    }
                }
            }
        }
    }

    /// the buffer is full and nothing more is read: the kernel still reports that the client closed
    /// its side, unless unread data fills the kernel's buffer too and the close waits behind it
    async fn hung_up(stream: &TcpStream) {
        while let Ok(ready) = stream.ready(Interest::READABLE).await {
            if ready.is_read_closed() {
                return;
            }
            // unread data reports ready all the time. that must not be cleared: the system tells it once, and
            // the reads after this command would wait for it for ever
            sleep(HUNG_UP).await;
        }
    }
}

impl Session {
    /// a blocking command outside MULTI; the subscribed state of RESP2 refuses it like any other
    pub(super) fn waits(&mut self, argv: &[Bytes]) -> bool {
        if self.txn.is_some() || self.in_pubsub_context() {
            return false;
        }
        let route = route(argv);
        self.request_route = super::RequestRoute::from(&route);
        matches!(route, Route::Block(_))
    }

    /// waits for the reply of a blocking command and gives it its place among the pushes of a
    /// subscribed client; None when the connection ends without one
    pub(super) async fn block(
        &mut self,
        argv: Vec<Bytes>,
        stream: &mut Reader,
        input: &mut Input,
        relay: &mut Relay,
        unit: &OutputUnit,
    ) -> Result<Option<Response>> {
        let event = self
            .auth
            .acl()
            .subscribers
            .has_monitors()
            .then(|| argv.clone());
        let (retry, mut ended) = mpsc::channel(1);
        let reply = {
            let mut waiting = pin!(self.wait(argv, stream, input, retry));
            loop {
                let cut = relay
                    .during(async {
                        tokio::select! {
                            reply = &mut waiting => Ok(reply),
                            attempt = ended.recv() => Err(attempt),
                        }
                    })
                    .await?;
                match cut {
                    Ok(reply) => break reply?,
                    Err(Some(continue_waiting)) => {
                        relay.reply(Some(unit.id()), Bytes::new(), false).await?;
                        unit.retry();
                        let _ = continue_waiting.send(());
                    }
                    Err(None) => break relay.during(&mut waiting).await??,
                }
            }
        };
        self.tracking.caching = false;
        match reply {
            Some(reply) => {
                let response = relay.during(self.ordered(Response::Reply(reply))).await?;
                if let Some(argv) = event
                    && super::monitor::admitted(&response, &argv)
                {
                    relay.during(self.monitor_line(self.db, &argv)).await?;
                }
                Ok(Some(response))
            }
            None => Ok(None),
        }
    }

    /// authorize a standalone blocking command and wait from receipt, including actor admission
    async fn wait(
        &mut self,
        argv: Vec<Bytes>,
        stream: &mut Reader,
        input: &mut Input,
        retry: mpsc::Sender<oneshot::Sender<()>>,
    ) -> Result<Option<Bytes>> {
        let received = Instant::now();
        let spec = blocking(&argv, wall_ms()).expect("a blocking route");
        let read = (spec.cmd == BlockCmd::XRead).then(|| spec.without_block(&argv));
        // others wake a pop for nothing again and again by small writes, and each time every node keeps
        // the names in its log
        let longest = spec.keys.iter().map(Bytes::len).max().unwrap_or(0);
        let named = longest + spec.destination.as_ref().map_or(0, Bytes::len);
        // valkey reports an argument error after permission and admission and never blocks for it,
        // whatever timeout it has parsed by then
        let invalid = match (&spec.error, &read) {
            (Some(error), _) => Some(error.0.as_str()),
            (None, Some(read)) if !matches!(route(read), Route::Read) => Some("ERR syntax error"),
            (None, None) if named > FEW_BYTES => Some(LONG_NAMES),
            _ => None,
        };
        let deadline = (spec.timeout_ms > 0 && invalid.is_none())
            .then(|| received.checked_add(Duration::from_millis(spec.timeout_ms)))
            .flatten();
        let first = deadline.map(|timeout| timeout.max(received + FIRST_TRY));
        let mut socket = Socket {
            stream,
            input,
            retry,
            user: None,
            output: self.output.clone(),
            redirect: self.redirect_end(),
            stop: self.stop.clone(),
            over: self.over.clone(),
        };
        let judged = self.auth.acl().generation();
        let argv = match bounded(&mut socket, first, self.authorize(argv)).await {
            Ok(Ok(Gate::Pass(argv))) => argv,
            Ok(Ok(Gate::Done(Response::Reply(reply)))) => return Ok(Some(reply)),
            Ok(Ok(Gate::Done(_))) => unreachable!("authorization of a blocking command"),
            Ok(Err(error)) => return Err(error),
            Err(Turn::Timeout) => return Ok(Some(Bytes::from_static(LOADING))),
            Err(cut) => return Ok(self.cut_short(cut, spec.cmd)),
        };
        let acl = self.auth.acl().clone();
        socket.user = Some(BlockedUser {
            clients: self.clients.clone(),
            changes: acl.subscribe(),
            acl,
            name: self.auth.user.clone(),
            epoch: self.auth.epoch,
        });
        // a valid XREAD captures its initial read at admission in the actor
        if read.is_none() || invalid.is_some() {
            // a pop that waits already waits on, but none begins while no entry is taken
            let check = match spec.cmd {
                BlockCmd::Pop => Request::CheckWrite,
                _ => Request::Check,
            };
            let status = match bounded(&mut socket, first, self.request(check)).await {
                Ok(status) => status?,
                Err(cut) => return Ok(self.cut_short(cut, spec.cmd)),
            };
            if status != OK {
                return Ok(Some(status));
            }
        }
        if let Some(text) = invalid {
            return Ok(Some(error(text)));
        }
        self.record_command(&argv);
        let Some(key_type) = spec.key_type else {
            return self.replicas(spec.replicas, deadline, &mut socket).await;
        };
        let registration = Registration::new(self.clients.clone());
        let bytes: usize = spec.keys.iter().map(Bytes::len).sum();
        let few = match key_type {
            KeyType::Stream => FEW_STREAMS,
            KeyType::List | KeyType::Zset => FEW_KEYS,
        };
        let waiting = Waiting {
            id: registration.id,
            key_type,
            argv,
            read: read.unwrap_or_default(),
            deadline: first,
            timeout: deadline,
            judged,
            reserved: match key_type {
                KeyType::Stream => HashSet::new(),
                KeyType::List | KeyType::Zset => spec.keys.iter().cloned().collect(),
            },
            arrival: true,
            large_first_read: key_type == KeyType::Stream && bytes > PORTION_BYTES,
            wide: false,
            renewed: 0..0,
            later: None,
            many: spec.keys.len() > few || spec.keys.len() > 1 && bytes > FEW_BYTES,
            places: Vec::new(),
            strange: BTreeSet::new(),
            read_mark: None,
            pending_read: None,
            spec,
        };
        self.wait_keys(waiting, &mut socket).await
    }

    fn cut_short(&self, cut: Turn, cmd: BlockCmd) -> Option<Bytes> {
        match cut {
            Turn::Timeout if cmd == BlockCmd::Wait => Some(Bytes::from_static(b":0\r\n")),
            Turn::Timeout => Some(self.nil()),
            Turn::Done(end) => Some(end),
            Turn::Closed => None,
            Turn::Again | Turn::Renewed => {
                unreachable!("bounded wait ends or is cut short")
            }
        }
    }

    async fn tell(&self, request: BlockRequest) -> Result<()> {
        self.clients
            .send(Request::Blocking(request))
            .await
            .map_err(|_| anyhow!("client actor stopped"))
    }

    /// registers with the node and takes the turns it grants until the command is answered
    async fn wait_keys(
        &mut self,
        mut w: Waiting,
        socket: &mut Socket<'_>,
    ) -> Result<Option<Bytes>> {
        let (grant, mut granted) = mpsc::unbounded_channel();
        let mut first = None;
        let first_read = if w.key_type == KeyType::Stream {
            let (admission, status) = oneshot::channel();
            let (reply, frames) = oneshot::channel();
            let reads = w.arrival_reads(self.resp3);
            let first_room = match self.room(&mut w, &reads, socket).await {
                Ok(room) => room,
                Err(cut) => return Ok(self.cut_short(cut, w.spec.cmd)),
            };
            first = Some((status, frames, first_room.is_some()));
            Some(FirstRead {
                admission,
                batch: ReadBatch {
                    reads,
                    pin: self.read_pin(&mut w),
                    first_room,
                    reply,
                },
            })
        } else {
            None
        };
        let register = self.tell(BlockRequest::Register {
            id: w.id,
            db: self.db,
            keys: w.spec.keys.clone(),
            key_type: w.key_type,
            grant,
            first_read,
        });
        match bounded(socket, w.deadline, register).await {
            Ok(sent) => sent?,
            Err(cut) => return Ok(self.cut_short(cut, w.spec.cmd)),
        }
        // registration is the first turn: that of XREAD is the read it carries
        let mut initial = if let Some((status, frames, charged)) = first {
            let read = async {
                let status = status.await.context("node dropped XREAD admission")?;
                if status != OK {
                    return Ok(Err(status));
                }
                frames.await.context("store dropped XREAD arrival read")
            };
            Some(match bounded(socket, w.deadline, read).await {
                Ok(read) => match read? {
                    Ok(frames) => {
                        if charged {
                            self.long_looks.done.fetch_add(1, Ordering::Relaxed);
                        }
                        self.arrival_turn(&mut w, frames, socket).await?
                    }
                    Err(status) => Turn::Done(status),
                },
                Err(cut) => cut,
            })
        } else {
            None
        };
        loop {
            let turn = match initial.take() {
                Some(turn) => turn,
                None => match bounded(socket, w.deadline, granted.recv()).await {
                    Ok(grant) => {
                        let grant = grant.context("node dropped a waiter")?;
                        w.renewed = 0..0;
                        w.wide = matches!(grant.written, Keys::All);
                        if !w.arrival {
                            w.deadline = w.timeout;
                            w.give_time();
                        }
                        match (w.key_type, w.many) {
                            (KeyType::Stream, false) => {
                                let written = w.listed(grant.written);
                                self.read_turn(&mut w, written, socket).await?
                            }
                            (KeyType::Stream, true) => {
                                self.read_turn_of_many(&mut w, &grant.written, socket)
                                    .await?
                            }
                            (_, false) => self.pop_turn(&mut w, grant, socket).await?,
                            (_, true) => self.pop_turn_of_many(&mut w, grant, socket).await?,
                        }
                    }
                    Err(Turn::Timeout) => match self.goes_later(&mut w, socket).await? {
                        Ok(true) => {
                            w.deadline = Some(Instant::now() + FIRST_TRY);
                            continue;
                        }
                        Ok(false) => Turn::Timeout,
                        Err(cut) => cut,
                    },
                    Err(cut) => cut,
                },
            };
            match turn {
                Turn::Done(reply) => {
                    self.tracking.pending_read = w.pending_read;
                    return Ok(Some(reply));
                }
                Turn::Renewed => {}
                Turn::Again => {
                    skip_read_mark(&mut w, socket).await?;
                    w.arrival = false;
                    let step = self.tell(BlockRequest::EndTurn(w.id));
                    // the time of the turn covers its end
                    match bounded(socket, w.deadline, step).await {
                        Ok(sent) => sent?,
                        Err(cut) => return Ok(self.cut_short(cut, w.spec.cmd)),
                    }
                    w.deadline = w.timeout;
                }
                Turn::Timeout => return Ok(Some(self.nil())),
                Turn::Closed => return Ok(None),
            }
        }
    }

    /// at the timeout of a pop: whether an element is there while an earlier waiter goes first. valkey
    /// serves them all at once and would have answered this one in time, so it waits on for its turn.
    /// the earlier ones are served or leave one by one as long as the node serves, and a node that does
    /// not gives this look no answer
    async fn goes_later(
        &self,
        w: &mut Waiting,
        socket: &mut Socket<'_>,
    ) -> Result<Result<bool, Turn>> {
        w.wide = true;
        let keys = w.spec.keys.iter().enumerate();
        let held = keys.filter(|(at, key)| !w.may_pop(key) || w.renewed.contains(at));
        let mut held: Vec<usize> = held.map(|(at, _)| at).collect();
        // the key that showed an element last, and the others only when it no longer does
        let last = w.later.take().filter(|at| held.contains(at));
        held.retain(|at| Some(*at) != last);
        for held in [last.as_slice(), &held] {
            let mut left = held;
            while !left.is_empty() {
                let (at, rest) = left.split_at(w.portion(left));
                left = rest;
                let types = match self.look(w, at, Waiting::type_at, socket).await? {
                    Ok(types) => types,
                    Err(Turn::Timeout) => return Ok(Ok(false)),
                    Err(cut) => return Ok(Err(cut)),
                };
                let shows = |found: &Bytes| *found == w.key_type.reply();
                if let Some(i) = types.iter().position(shows) {
                    w.later = Some(at[i]);
                    return Ok(Ok(true));
                }
            }
        }
        Ok(Ok(false))
    }

    /// the first turn of XREAD, whose read came with its registration. an ACL entry can be applied between
    /// the check of its permissions and that read, and then the read is no answer: they are judged again,
    /// and what is read after that is the reply. each `$` stays the last id of the first read, so no entry
    /// added meanwhile is lost. one that finds nothing waits, as if the ACL had changed just after it
    async fn arrival_turn(
        &mut self,
        w: &mut Waiting,
        mut frames: Vec<Bytes>,
        socket: &mut Socket<'_>,
    ) -> Result<Turn> {
        loop {
            let read = frames.pop().context("store dropped a read")?;
            let error = w.resolve(frames);
            let found = if is_null(&read) { error } else { Some(read) };
            let Some(reply) = found else {
                return Ok(Turn::Again);
            };
            if self.still_judged(w) {
                return Ok(Turn::Done(reply));
            }
            if let Some(end) = self.judge(w, socket).await? {
                return Ok(end);
            }
            let reads = w.arrival_reads(self.resp3);
            frames = match self.reads(w, &reads, true, socket).await? {
                Ok(frames) => frames,
                Err(cut) => return Ok(cut),
            };
        }
    }

    /// a turn of XREAD: valkey runs it again when an entry is added to a stream it waits on. what it
    /// then finds is the reply: entries, NOPERM, WRONGTYPE for another of its keys, or nothing
    async fn read_turn(
        &mut self,
        w: &mut Waiting,
        written: Vec<Bytes>,
        socket: &mut Socket<'_>,
    ) -> Result<Turn> {
        let full = (self.resp3, w.read.clone());
        let mut reads: Vec<_> = written.iter().cloned().map(type_read).collect();
        reads.push(full.clone());
        // the reads ask the written streams for new entries, not for their types
        let mut asked = false;
        loop {
            let mut frames = match self.reads(w, &reads, true, socket).await? {
                Ok(frames) => frames,
                Err(cut) => return Ok(cut),
            };
            let read = frames.pop().context("store dropped a read")?;
            let woken = |found: &Bytes| {
                if asked {
                    !is_null(found) && !found.starts_with(b"-")
                } else {
                    *found == w.key_type.reply()
                }
            };
            if is_null(&read) || !frames.iter().any(woken) {
                return Ok(Turn::Again);
            }
            if read.starts_with(b"-") && !asked {
                // an entry names its keys, not what it changed: after a write that added nothing
                // (XDEL, XTRIM, a refused command) the client waits on. the new entries are looked
                // for at the position of the log the answer is read at
                asked = true;
                reads = new_entries(&w.read, &written);
                reads.push(full.clone());
                continue;
            }
            if !self.still_judged(w) {
                // the read ran before this check of its permissions: it runs again after it
                match self.judge(w, socket).await? {
                    Some(end) => return Ok(end),
                    None => continue,
                }
            }
            return Ok(Turn::Done(read));
        }
    }

    /// a turn of a pop: it proposes only when a local read shows valkey would run the command now,
    /// and once proposed waits for the outcome whatever the timer says
    async fn pop_turn(
        &mut self,
        w: &mut Waiting,
        grant: Grant,
        socket: &mut Socket<'_>,
    ) -> Result<Turn> {
        match grant.freed {
            Keys::All => w.reserved.clear(),
            Keys::Of(keys) => keys.iter().for_each(|key| {
                w.reserved.remove(key);
            }),
        }
        let mut keys = w.listed(grant.written);
        loop {
            // the written keys first: only one of the awaited type runs the command again, and only
            // then do its other keys matter
            let whole = keys.len() == w.spec.keys.len();
            let destination = w.spec.destination.iter().filter(|_| whole);
            let reads: Vec<_> = keys
                .iter()
                .chain(destination)
                .cloned()
                .map(type_read)
                .collect();
            let types = match self.reads(w, &reads, false, socket).await? {
                Ok(types) => types,
                Err(cut) => return Ok(cut),
            };
            let wakes =
                |(key, found): (&Bytes, &Bytes)| *found == w.key_type.reply() && w.may_pop(key);
            if !w.arrival && !keys.iter().zip(&types).any(wakes) {
                return Ok(Turn::Again);
            }
            let judged = self.still_judged(w);
            if let Some(end) = self.judge(w, socket).await? {
                return Ok(end);
            }
            if !whole {
                keys.clone_from(&w.spec.keys);
                continue;
            }
            let (first, wrong_type) = match w.outlook(&types) {
                Outlook::Nothing => return Ok(Turn::Again),
                // the types were read before this check of the permissions
                Outlook::WrongType if !judged => continue,
                Outlook::WrongType => return Ok(Turn::Done(Bytes::from_static(WRONGTYPE))),
                Outlook::Pop { first, wrong_type } => (first, wrong_type),
            };
            let ahead = w.spec.keys[..first].iter().filter(|key| !w.may_pop(key));
            let ahead = ahead.cloned().collect();
            let own = w.spec.keys.iter().filter(|key| w.may_pop(key));
            let own = own.cloned().collect();
            let reply = match self.attempt(w, own, ahead, socket).await? {
                Ok(reply) => reply,
                Err(cut) => return Ok(cut),
            };
            if reply == AGAIN {
                w.renewed = 0..w.spec.keys.len();
                return Ok(Turn::Renewed);
            }
            if reply == NOT_PROPOSED {
                match pause(socket, w.deadline).await {
                    Some(cut) => return Ok(cut),
                    None => continue,
                }
            }
            // empty: another node popped first
            if is_null(&reply) {
                return Ok(Turn::Again);
            }
            if reply.starts_with(b"-WRONGTYPE") && !w.arrival && !wrong_type {
                // a key changed its type before the pop applied; whether the command still has a key
                // to run for decides between this reply and waiting on
                continue;
            }
            return Ok(Turn::Done(reply));
        }
    }

    /// one portion of the keys at these positions, read with `read` for each. a timeout that passes
    /// meanwhile hides nothing: each portion has its time
    async fn look(
        &self,
        w: &mut Waiting,
        at: &[usize],
        read: impl Fn(&Waiting, usize) -> (bool, Vec<Bytes>),
        socket: &mut Socket<'_>,
    ) -> Result<Result<Vec<Bytes>, Turn>> {
        w.give_time();
        let reads: Vec<_> = at.iter().map(|&at| read(w, at)).collect();
        self.reads(w, &reads, false, socket).await
    }

    /// waits until the looks of the other waiters leave room for these reads: however many of them one
    /// write has woken, the store serves everybody else after each portion. the time of a waiter does not
    /// run while the others go on. an arrival goes first unless its stream names together exceed
    /// one portion. a short look and a pop for a written key also go first. a key wakes two pops at most
    async fn room(
        &self,
        w: &mut Waiting,
        reads: &[(bool, Vec<Bytes>)],
        socket: &mut Socket<'_>,
    ) -> Result<Option<OwnedSemaphorePermit>, Turn> {
        if w.arrival && !w.large_first_read {
            return Ok(None);
        }
        let share = share_of(reads);
        let at_once = match w.key_type {
            KeyType::List | KeyType::Zset if !w.wide => FEW_KEYS,
            _ => SHORT_LOOK,
        };
        if share <= at_once {
            return Ok(None);
        }
        let looks = &self.long_looks;
        let mut turn = pin!(looks.room.clone().acquire_many_owned(share as u32));
        loop {
            let done = looks.done.load(Ordering::Relaxed);
            let room = bounded(socket, w.deadline, turn.as_mut()).await;
            let goes_on = looks.done.load(Ordering::Relaxed) != done;
            if room.is_ok() || goes_on {
                w.give_time();
            }
            match room {
                Ok(room) => return Ok(Some(room.expect("it is never closed"))),
                Err(Turn::Timeout) if goes_on => {}
                Err(cut) => return Err(cut),
            }
        }
    }

    /// whether a key before this position still has another type, which refuses the command. each key
    /// looked at refuses it or is no longer strange, so no key is looked at again and again
    async fn refused_before(
        &self,
        w: &mut Waiting,
        before: usize,
        socket: &mut Socket<'_>,
    ) -> Result<Result<bool, Turn>> {
        loop {
            let at: Vec<usize> = w.strange.range(..before).take(PORTION).copied().collect();
            if at.is_empty() {
                return Ok(Ok(false));
            }
            let at = &at[..w.portion(&at)];
            let types = match self.look(w, at, Waiting::type_at, socket).await? {
                Ok(types) => types,
                Err(cut) => return Ok(Err(cut)),
            };
            for (at, found) in at.iter().zip(&types) {
                if w.is_strange(found) {
                    return Ok(Ok(true));
                }
                w.strange.remove(at);
            }
        }
    }

    /// a turn of a pop with many keys. it reads the types of the keys written since it looked last, in
    /// portions: every other key was missing or strange then and has not been written since. the pop
    /// names the one key found, so a write between the look and the apply does not change which key it
    /// is; when it comes back empty, the look goes on behind that key
    async fn pop_turn_of_many(
        &mut self,
        w: &mut Waiting,
        grant: Grant,
        socket: &mut Socket<'_>,
    ) -> Result<Turn> {
        let mut look = grant.written;
        match grant.freed {
            Keys::All => w.reserved.clear(),
            Keys::Of(keys) => {
                for key in &keys {
                    w.reserved.remove(key);
                }
                // their types are news to this waiter
                if let Keys::Of(written) = &mut look {
                    written.extend(keys);
                }
            }
        }
        let look = w.positions(&look);
        let mut from = 0;
        while from < look.len() {
            let at = &look[from..];
            let at = &at[..w.portion(at)];
            let types = match self.look(w, at, Waiting::type_at, socket).await? {
                Ok(types) => types,
                Err(cut) => return Ok(cut),
            };
            let mut first = None;
            for (i, (&at, found)) in at.iter().zip(&types).enumerate() {
                if w.is_strange(found) {
                    w.strange.insert(at);
                } else {
                    w.strange.remove(&at);
                }
                if first.is_none() && *found == w.key_type.reply() && w.may_pop(&w.spec.keys[at]) {
                    first = Some((from + i, at));
                }
            }
            if first.is_none() && !(w.arrival && !w.strange.is_empty()) {
                from += at.len();
                continue;
            }
            if let Some(end) = self.judge(w, socket).await? {
                return Ok(end);
            }
            let before = first.map_or(usize::MAX, |(_, at)| at);
            match self.refused_before(w, before, socket).await? {
                Ok(true) if !self.still_judged(w) => continue,
                Ok(true) => return Ok(Turn::Done(Bytes::from_static(WRONGTYPE))),
                Ok(false) => {}
                Err(cut) => return Ok(cut),
            }
            let Some((i, at)) = first else {
                from += at.len();
                continue;
            };
            let key = vec![w.spec.keys[at].clone()];
            let reply = match self.attempt(w, key, Vec::new(), socket).await? {
                Ok(reply) => reply,
                Err(cut) => return Ok(cut),
            };
            if reply == AGAIN {
                w.renewed = at..at + 1;
                return Ok(Turn::Renewed);
            }
            if reply == NOT_PROPOSED {
                match pause(socket, w.deadline).await {
                    Some(cut) => return Ok(cut),
                    None => continue,
                }
            }
            if is_null(&reply) {
                from = i + 1;
            } else if w.arrival || !reply.starts_with(b"-WRONGTYPE") {
                return Ok(Turn::Done(reply));
            }
        }
        Ok(Turn::Again)
    }

    /// a turn of XREAD with many streams: it asks those written since it looked last for new entries, in
    /// portions, and then reads those that have some. no other stream can have any
    async fn read_turn_of_many(
        &mut self,
        w: &mut Waiting,
        written: &Keys,
        socket: &mut Socket<'_>,
    ) -> Result<Turn> {
        let look = w.positions(written);
        let mut from = 0;
        while from < look.len() {
            let at = &look[from..];
            let at = &at[..w.portion(at)];
            let newer = |w: &Waiting, at: usize| newer(&w.spec.keys[at], w.id_of(at));
            let frames = match self.look(w, at, newer, socket).await? {
                Ok(frames) => frames,
                Err(cut) => return Ok(cut),
            };
            let mut with_entries = Vec::new();
            for (&at, found) in at.iter().zip(&frames) {
                if found.starts_with(b"-WRONGTYPE") {
                    w.strange.insert(at);
                } else {
                    w.strange.remove(&at);
                    if !is_null(found) && !found.starts_with(b"-") {
                        with_entries.push(at);
                    }
                }
            }
            if with_entries.is_empty() {
                from += at.len();
                continue;
            }
            // before the read that is answered, which the permissions have to cover
            if let Some(end) = self.judge(w, socket).await? {
                return Ok(end);
            }
            match self.refused_before(w, usize::MAX, socket).await? {
                Ok(true) if !self.still_judged(w) => continue,
                Ok(true) => return Ok(Turn::Done(Bytes::from_static(WRONGTYPE))),
                Ok(false) => {}
                Err(cut) => return Ok(cut),
            }
            let answer = [(self.resp3, w.read_of(&with_entries))];
            let read = match self.reads(w, &answer, true, socket).await? {
                Ok(mut frames) => frames.pop().context("store dropped a read")?,
                Err(cut) => return Ok(cut),
            };
            // otherwise the entries are gone, or the permissions may be: it looks at them once more
            if self.still_judged(w) && !is_null(&read) && !read.starts_with(b"-") {
                return Ok(Turn::Done(read));
            }
        }
        Ok(Turn::Again)
    }

    fn read_pin(&self, w: &mut Waiting) -> Option<BlockingRead> {
        let pin = self.pubsub.pin.as_ref()?;
        if self
            .tracking
            .mode
            .is_some_and(|mode| mode.caches(self.tracking.caching))
        {
            w.pending_read = self.pending_read(None);
        }
        let mark = Arc::new(AtomicBool::new(false));
        w.read_mark = Some(mark.clone());
        Some(pin.blocking_read(
            w.judged,
            self.tracking.cache_command(),
            w.pending_read.as_ref().map(|read| read.admission.clone()),
            mark,
        ))
    }

    /// one ordered pop of these keys, all of them this waiter's to pop. ahead: the keys before the first
    /// one it found that an earlier waiter goes first at. its reply, AGAIN or NOT_PROPOSED; or the end
    /// of the wait, when that came before the node proposed it
    async fn attempt(
        &mut self,
        w: &Waiting,
        keys: Vec<Bytes>,
        ahead: Vec<Bytes>,
        socket: &mut Socket<'_>,
    ) -> Result<Result<Bytes, Turn>> {
        if passed(w.deadline) {
            return Ok(Err(Turn::Timeout));
        }
        // a timed-out waiter and the actor race to close or send start; once the actor
        // wins that race only the proposal outcome can answer the client
        let (applied, mut slot) = oneshot::channel();
        let (start, mut started) = oneshot::channel();
        let (reply, result) = oneshot::channel();
        let boundary = self
            .pubsub
            .pin
            .as_ref()
            .filter(|_| self.tracking.mode.is_some())
            .and_then(Pin::boundary);
        let submit = self.tell(BlockRequest::Pop {
            id: w.id,
            judged: w.judged,
            ahead,
            deadline: w.deadline,
            db: self.db,
            resp3: self.resp3,
            mode: self.mode,
            command: Command::Checked(Ok(w.spec.pop(&w.argv, keys))),
            boundary: boundary.clone(),
            start,
            reply,
            applied,
        });
        match bounded(socket, w.deadline, submit).await {
            Ok(sent) => sent?,
            Err(cut) => return Ok(Err(cut)),
        }
        if let Err(cut) = bounded(socket, w.deadline, &mut started).await {
            started.close();
            if started.try_recv().is_err() {
                return Ok(Err(cut));
            }
        }
        let reply = result.await.context("client actor dropped pop reply")?;
        if boundary.is_some_and(|boundary| boundary.placed()) {
            self.output.output.expect_backend_boundary();
            if is_null(&reply) || !w.arrival && reply.starts_with(b"-WRONGTYPE") {
                socket.skip_boundary().await?;
            }
        }
        // the node sends the applied slot before the reply
        if let Ok(Some(slot)) = slot.try_recv() {
            self.last_write = Some(slot);
        }
        Ok(Ok(reply))
    }

    /// reads of one turn at one position of the log; a fenced or loading node is asked again
    async fn reads(
        &self,
        w: &mut Waiting,
        reads: &[(bool, Vec<Bytes>)],
        pinned: bool,
        socket: &mut Socket<'_>,
    ) -> Result<Result<Vec<Bytes>, Turn>> {
        skip_read_mark(w, socket).await?;
        loop {
            if passed(w.deadline) {
                return Ok(Err(Turn::Timeout));
            }
            let room = match self.room(w, reads, socket).await {
                Ok(room) => room,
                Err(cut) => return Ok(Err(cut)),
            };
            let pin = pinned.then(|| self.read_pin(w)).flatten();
            let request = self.request(|reply| {
                Request::Blocking(BlockRequest::Reads {
                    db: self.db,
                    batch: ReadBatch {
                        reads: reads.to_vec(),
                        first_room: None,
                        pin,
                        reply,
                    },
                })
            });
            match bounded(socket, w.deadline, request).await {
                Ok(answer) => match answer? {
                    Ok(frames) => {
                        if room.is_some() {
                            self.long_looks.done.fetch_add(1, Ordering::Relaxed);
                        }
                        return Ok(Ok(frames));
                    }
                    // every other refusal can end
                    Err(status) if status == REMOVED || status == ENDED => {
                        return Ok(Err(Turn::Done(status)));
                    }
                    Err(_) => {}
                },
                Err(cut) => return Ok(Err(cut)),
            }
            drop(room);
            if let Some(cut) = pause(socket, w.deadline).await {
                return Ok(Err(cut));
            }
        }
    }

    /// whether no ACL entry was applied since the permissions of a waiter were judged. a reply is made of
    /// a read only if this still holds when the read is back: the read then ran under the permissions
    /// judged. for a pop the node compares the generation when it proposes
    fn still_judged(&self, w: &Waiting) -> bool {
        self.auth.acl().generation() == w.judged
    }

    /// valkey checks the permissions of a waiting command each time it runs it again. None while
    /// they hold; they are read again only after the ACL changed
    async fn judge(&mut self, w: &mut Waiting, socket: &mut Socket<'_>) -> Result<Option<Turn>> {
        loop {
            let generation = self.auth.acl().generation();
            if generation == w.judged {
                return Ok(None);
            }
            match bounded(socket, w.deadline, self.permit(w.argv.clone())).await {
                Ok(gate) => match gate? {
                    Gate::Pass(_) => {
                        w.judged = generation;
                        return Ok(None);
                    }
                    Gate::Done(Response::Reply(reply))
                        if reply.starts_with(b"-NOPERM") || reply == REMOVED || reply == ENDED =>
                    {
                        return Ok(Some(Turn::Done(reply)));
                    }
                    // the local ACL cannot be read now
                    Gate::Done(_) => {}
                },
                Err(cut) => return Ok(Some(cut)),
            }
            if let Some(cut) = pause(socket, w.deadline).await {
                return Ok(Some(cut));
            }
        }
    }

    /// WAIT: the other nodes that applied the connection's last write, as soon as there are
    /// enough of them or at the timeout
    async fn replicas(
        &mut self,
        wanted: i64,
        deadline: Option<Instant>,
        socket: &mut Socket<'_>,
    ) -> Result<Option<Bytes>> {
        let mut count = 0;
        loop {
            let poll = self.request(|reply| {
                Request::Blocking(BlockRequest::Replicas {
                    since: self.last_write,
                    reply,
                })
            });
            match bounded(socket, deadline, poll).await {
                Ok(observed) => match observed? {
                    Ok(observed) => count = observed,
                    Err(refusal) => return Ok(Some(refusal)),
                },
                Err(Turn::Timeout) => break,
                Err(cut) => return Ok(self.cut_short(cut, BlockCmd::Wait)),
            }
            if i64::try_from(count).unwrap_or(i64::MAX) >= wanted || passed(deadline) {
                break;
            }
            match bounded(socket, deadline, sleep(POLL)).await {
                Ok(()) => {}
                Err(Turn::Timeout) => break,
                Err(cut) => return Ok(self.cut_short(cut, BlockCmd::Wait)),
            }
        }
        Ok(Some(Bytes::from(format!(":{count}\r\n"))))
    }

    /// the timeout reply of every blocking command (probe C1)
    fn nil(&self) -> Bytes {
        Bytes::from_static(if self.resp3 { b"_\r\n" } else { b"*-1\r\n" })
    }
}

impl Waiting {
    /// the keys of a turn; all of them in the caller's order
    fn listed(&self, keys: Keys) -> Vec<Bytes> {
        match keys {
            Keys::Of(keys) if keys.len() < self.spec.keys.len() => keys.into_iter().collect(),
            _ => self.spec.keys.clone(),
        }
    }

    fn may_pop(&self, key: &Bytes) -> bool {
        !self.reserved.contains(key)
    }

    /// what it does now has its time, though its timeout may have passed
    fn give_time(&mut self) {
        let least = Instant::now() + FIRST_TRY;
        self.deadline = self.deadline.map(|deadline| deadline.max(least));
    }

    /// where these keys stand in the command, in the caller's order: a key that a pop names twice at its
    /// first place, a stream wherever it is named, for each place has an id
    fn positions(&mut self, keys: &Keys) -> Vec<usize> {
        let all = &self.spec.keys;
        let Keys::Of(keys) = keys else {
            return (0..all.len()).collect();
        };
        if self.places.is_empty() {
            self.places = (0..all.len()).collect();
            self.places.sort_unstable_by_key(|&at| (&all[at], at));
            if self.key_type != KeyType::Stream {
                self.places.dedup_by_key(|at| &all[*at]);
            }
        }
        let places = |key: &Bytes| {
            let first = self.places.partition_point(|&at| all[at] < *key);
            let places = self.places[first..].iter().copied();
            places.take_while(|&at| all[at] == *key).collect::<Vec<_>>()
        };
        let mut at: Vec<usize> = keys.iter().flat_map(places).collect();
        at.sort_unstable();
        at
    }

    /// how many of these positions make one portion, at least one
    fn portion(&self, at: &[usize]) -> usize {
        let at = &at[..at.len().min(PORTION)];
        let mut bytes = 0;
        let fits = at.iter().take_while(|&&at| {
            bytes += self.spec.keys[at].len();
            bytes <= PORTION_BYTES
        });
        fits.count().max(1)
    }

    fn type_at(&self, at: usize) -> (bool, Vec<Bytes>) {
        type_read(self.spec.keys[at].clone())
    }

    /// whether TYPE answered another type than the awaited one
    fn is_strange(&self, found: &Bytes) -> bool {
        *found != NO_KEY && *found != self.key_type.reply()
    }

    /// the first read of XREAD, behind one of the last id of each stream it waits on from `$`
    fn arrival_reads(&self, resp3: bool) -> Vec<(bool, Vec<Bytes>)> {
        let info = [b"XINFO".as_slice(), b"STREAM"].map(Bytes::from_static);
        let last_id = |(_, key)| (false, [&info[..], &[key]].concat());
        let mut reads: Vec<_> = last_ids(&self.read).into_iter().map(last_id).collect();
        reads.push((resp3, self.read.clone()));
        reads
    }

    /// puts the last ids of the streams in the place of `$`, as these replies of XINFO tell them; the
    /// first one that tells none
    fn resolve(&mut self, infos: Vec<Bytes>) -> Option<Bytes> {
        let mut error = None;
        for ((at, _), info) in last_ids(&self.read).into_iter().zip(infos) {
            if info.starts_with(b"-ERR no such key") {
                self.read[at] = Bytes::from_static(b"0-0");
            } else if let Some(last) = last_generated_id(&info) {
                self.read[at] = last;
            } else {
                error.get_or_insert(info);
            }
        }
        error
    }

    /// the id XREAD without BLOCK gives for the stream at this position
    fn id_of(&self, at: usize) -> &Bytes {
        &self.read[self.read.len() - self.spec.keys.len() + at]
    }

    /// XREAD without BLOCK of the streams at these positions only
    fn read_of(&self, at: &[usize]) -> Vec<Bytes> {
        let options = &self.read[..self.read.len() - 2 * self.spec.keys.len()];
        let keys = at.iter().map(|&at| &self.spec.keys[at]);
        let ids = at.iter().map(|&at| self.id_of(at));
        options.iter().chain(keys).chain(ids).cloned().collect()
    }

    /// valkey walks the keys in the caller's order: a missing key is skipped and the first other one
    /// decides. a key of the awaited type that an earlier waiter waits on counts as missing. types
    /// holds the type of every key and, after them, of the destination
    fn outlook(&self, types: &[Bytes]) -> Outlook {
        let awaited = self.key_type.reply();
        let wrong = |found: &Bytes| self.is_strange(found);
        let mut keys = self.spec.keys.iter().zip(types).enumerate();
        let first =
            keys.find(|(_, (key, found))| wrong(found) || **found == awaited && self.may_pop(key));
        match first {
            None => Outlook::Nothing,
            Some((_, (key, found))) if wrong(found) && !self.may_pop(key) => Outlook::WrongType,
            Some((first, (_, found))) => Outlook::Pop {
                first,
                wrong_type: wrong(found) || types.get(self.spec.keys.len()).is_some_and(wrong),
            },
        }
    }
}

fn type_read(key: Bytes) -> (bool, Vec<Bytes>) {
    (false, vec![Bytes::from_static(b"TYPE"), key])
}

/// how many keys of a portion these reads take: those they look at, or what their bytes count for
fn share_of(reads: &[(bool, Vec<Bytes>)]) -> usize {
    let argvs = || reads.iter().map(|(_, argv)| argv);
    let keys: usize = argvs().map(|argv| streams(argv).count().max(1)).sum();
    let bytes: usize = argvs().flatten().map(Bytes::len).sum();
    keys.max(bytes * PORTION / PORTION_BYTES).min(PORTION)
}

/// does this stream hold an entry newer than the id
fn newer(key: &Bytes, id: &Bytes) -> (bool, Vec<Bytes>) {
    let options = [b"XREAD".as_slice(), b"COUNT", b"1", b"STREAMS"];
    let mut argv: Vec<Bytes> = options.map(Bytes::from_static).into();
    argv.extend([key.clone(), id.clone()]);
    (false, argv)
}

async fn skip_read_mark(w: &mut Waiting, socket: &Socket<'_>) -> Result<()> {
    if w.read_mark
        .take()
        .is_some_and(|mark| mark.load(Ordering::Acquire))
    {
        socket.skip_boundary().await?;
    }
    Ok(())
}

/// a step before the proposal, cut short by the deadline, a disconnect or the end of the service here: the answer that
/// the step waits for can be lost with it
async fn bounded<T>(
    socket: &mut Socket<'_>,
    deadline: Option<Instant>,
    step: impl Future<Output = T>,
) -> Result<T, Turn> {
    let mut end = socket.over.clone();
    tokio::select! {
        biased;
        () = socket.closed() => Err(Turn::Closed),
        out = step => Ok(out),
        end = super::over(&mut end) => Err(Turn::Done(Bytes::from_static(end))),
        () = until(deadline) => Err(Turn::Timeout),
    }
}

/// waits RETRY for a fenced or LOADING node to admit the waiter again
async fn pause(socket: &mut Socket<'_>, deadline: Option<Instant>) -> Option<Turn> {
    bounded(socket, deadline, sleep(RETRY)).await.err()
}

/// the streams of an XREAD without BLOCK, whose option loop the check ran: argv position of the id,
/// and stream
fn streams(read: &[Bytes]) -> impl Iterator<Item = (usize, &Bytes)> {
    let options = read.iter().position(|a| a.eq_ignore_ascii_case(b"streams"));
    let (keys, ids) = match options {
        Some(at) => read[at + 1..].split_at((read.len() - at - 1) / 2),
        None => (&[][..], &[][..]),
    };
    let first = read.len() - ids.len();
    keys.iter()
        .enumerate()
        .map(move |(i, key)| (first + i, key))
}

/// the `$` ids of an XREAD without BLOCK: argv position and stream
fn last_ids(read: &[Bytes]) -> Vec<(usize, Bytes)> {
    streams(read)
        .filter(|(at, _)| read[*at].as_ref() == b"$")
        .map(|(at, key)| (at, key.clone()))
        .collect()
}

/// one read for each written stream: does it hold an entry this XREAD waits for
fn new_entries(read: &[Bytes], written: &[Bytes]) -> Vec<(bool, Vec<Bytes>)> {
    let written: HashSet<&Bytes> = written.iter().collect();
    streams(read)
        .filter(|(_, key)| written.contains(key))
        .map(|(at, key)| newer(key, &read[at]))
        .collect()
}

async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn passed(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// last-generated-id of an XINFO STREAM reply (RESP2: field, value, ...)
fn last_generated_id(info: &Bytes) -> Option<Bytes> {
    let parts = split_array(info).ok()?;
    let at = parts
        .iter()
        .position(|p| parse_bulk(p).is_some_and(|f| f == b"last-generated-id"))?;
    let id = parse_bulk(parts.get(at + 1)?)?;
    Some(Bytes::copy_from_slice(id))
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::pin::pin;

    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::*;

    // command arguments are already in memory. the empty sockets only report disconnects.
    // one stub handles the node mailbox and the store replies. no cluster or backend runs here.
    async fn initial_stream_reads(count: usize, bytes: usize, names: usize) {
        let (clients, mut requests) = crate::api::clients(count * 2);
        let looks = Arc::new(LongLooks::default());
        let acl = Arc::new(Acl::open());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let name = Bytes::from(vec![b'x'; bytes]);
        let expected = Bytes::copy_from_slice(&name);
        let start = Arc::new(tokio::sync::Barrier::new(count + 1));
        let mut tasks = tokio::task::JoinSet::new();
        let mut sockets = Vec::new();
        for i in 0..count {
            sockets.push(TcpStream::connect(addr).await.unwrap());
            let (server, _) = listener.accept().await.unwrap();
            let (mut socket, writer) =
                crate::client::ClientIo::from(server).split(crate::client::relay::WRITE_STALL);
            let mut session = Session::new(
                clients.clone(),
                valkeyraft_proto::Mode::Quorum,
                i as i64,
                addr,
                addr,
                acl.clone(),
                None,
                Arc::new(valkeyraft_backend::Hints::new("")),
            );
            session.auth.become_user(Bytes::from_static(b"default"), 0);
            session.long_looks = looks.clone();
            let mut argv = ["XREAD", "BLOCK", "0", "STREAMS"].map(Bytes::from).to_vec();
            argv.extend(std::iter::repeat_n(name.clone(), names));
            argv.extend(std::iter::repeat_n(Bytes::from_static(b"0-0"), names));
            let start = start.clone();
            tasks.spawn(async move {
                let (retry, _relay) = mpsc::channel(1);
                let mut input = Input::new(session.memory.clone());
                start.wait().await;
                let response = session
                    .wait(argv, &mut socket, &mut input, retry)
                    .await
                    .unwrap();
                drop(writer);
                assert_eq!(response.as_deref(), Some(b"*0\r\n".as_slice()));
            });
        }
        let began = Instant::now();
        let (stop, mut stopped) = watch::channel(false);
        let clock = tokio::spawn(async move {
            let mut ticks = 0;
            let mut peak = Duration::ZERO;
            loop {
                let due = Instant::now() + Duration::from_millis(1);
                tokio::select! {
                    _ = stopped.changed() => return (ticks, peak),
                    () = sleep_until(due) => {
                        ticks += 1;
                        peak = peak.max(Instant::now().saturating_duration_since(due));
                    }
                }
            }
        });
        start.wait().await;
        let mut peak_compare = Duration::ZERO;
        let charged = bytes * names > PORTION_BYTES;
        for _ in 0..count {
            let first = loop {
                match requests.recv().await.unwrap() {
                    Request::Blocking(BlockRequest::Remove(_)) => {}
                    Request::Blocking(BlockRequest::Register {
                        first_read: Some(first),
                        ..
                    }) => break first,
                    _ => panic!("unexpected request before the initial stream read"),
                }
            };
            assert_eq!(first.batch.first_room.is_some(), charged);
            if charged {
                assert_eq!(looks.room.available_permits(), 0);
                tokio::task::yield_now().await;
                while let Ok(pending) = requests.try_recv() {
                    assert!(
                        matches!(pending, Request::Blocking(BlockRequest::Remove(_))),
                        "two initial reads reached the store together"
                    );
                }
            }
            let at = Instant::now();
            for key in &first.batch.reads[0].1[2..2 + names] {
                assert_eq!(*key, expected);
            }
            peak_compare = peak_compare.max(at.elapsed());
            first.admission.send(OK).unwrap();
            first
                .batch
                .reply
                .send(Ok(vec![Bytes::from_static(b"*0\r\n")]))
                .unwrap();
            assert_eq!(
                looks.room.available_permits(),
                if charged { 0 } else { PORTION }
            );
        }
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
        assert_eq!(
            looks.done.load(Ordering::Relaxed),
            if charged { count as u64 } else { 0 }
        );
        assert_eq!(looks.room.available_permits(), PORTION);
        stop.send(true).unwrap();
        let (ticks, late) = clock.await.unwrap();
        if bytes >= 1024 * 1024 {
            assert!(ticks > 0 && late < Duration::from_millis(250));
            eprintln!(
                "initial_XREAD_sessions={count} stream_names={names} bytes_per_name={bytes} max_store_batches=1 total={:?} full_name_compare_peak={peak_compare:?} runtime_ticks={ticks} max_tick_lateness={late:?}",
                began.elapsed()
            );
        }
        drop(sockets);
    }

    #[tokio::test]
    async fn first_reads_of_oversized_stream_names_share_one_store_portion() {
        initial_stream_reads(2, PORTION_BYTES + 1, 1).await;
        initial_stream_reads(2, PORTION_BYTES / 2 + 1, 2).await;
        initial_stream_reads(2, PORTION_BYTES / 2, 2).await;
    }

    #[tokio::test]
    #[ignore = "isolated measurements under the host lock"]
    async fn offline_initial_stream_reads() {
        initial_stream_reads(20, 15 * 1024 * 1024, 1).await;
    }

    /// the node learns that a wait is over even when its mailbox is full at that moment
    #[tokio::test]
    async fn a_full_mailbox_does_not_lose_the_end_of_a_wait() {
        let (clients, mut requests) = crate::api::clients(1);
        let registration = Registration::new(clients.clone());
        let id = registration.id;
        let (reply, _admission) = oneshot::channel();
        clients.try_send(Request::Check(reply)).ok().unwrap();
        drop(registration);
        assert!(matches!(requests.recv().await, Some(Request::Check(_))));
        assert!(matches!(
            requests.recv().await,
            Some(Request::Blocking(BlockRequest::Remove(gone))) if gone == id
        ));
    }

    #[tokio::test]
    async fn a_waiting_socket_yields_after_one_portion_of_buffered_input() {
        let portion = super::super::PORTION;
        let listener = tokio::net::TcpSocket::new_v4().unwrap();
        listener.set_recv_buffer_size((4 * portion) as u32).unwrap();
        listener.bind(([127, 0, 0, 1], 0).into()).unwrap();
        let listener = listener.listen(1).unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let size = portion + super::super::READ;
        client.write_all(&vec![0; size]).await.unwrap();
        timeout(crate::testing::WAIT, async {
            while rustix::io::ioctl_fionread(&server).unwrap() < size as u64 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        server.readable().await.unwrap();
        let (mut server, _output) =
            crate::client::ClientIo::from(server).split(crate::client::relay::WRITE_STALL);
        let mut input = Input::new(super::super::Account::new(
            super::super::RequestMemory::new(usize::MAX),
        ));
        tokio::select! {
            biased;
            () = Socket::disconnected(&mut server, &mut input) => panic!("socket is open"),
            () = std::future::ready(()) => {},
        }
        assert_eq!(input.bytes.len(), portion);
    }

    /// a connection whose buffer is full is watched for its close without reading it: data waiting
    /// in the kernel neither ends the watch nor keeps it busy
    #[tokio::test]
    async fn a_full_buffer_is_watched_without_spinning() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        client.write_all(b"unread").await.unwrap();
        let mut polls = 0;
        let mut hung_up = pin!(Socket::hung_up(&server));
        let mut watch = poll_fn(|cx| {
            polls += 1;
            hung_up.as_mut().poll(cx)
        });
        let quiet = timeout(Duration::from_millis(200), &mut watch).await;
        assert!(quiet.is_err(), "unread data is not a close");
        drop(client);
        timeout(crate::testing::WAIT, watch)
            .await
            .expect("the close is seen");
        assert!(polls < 20, "{polls} polls");
    }
}
