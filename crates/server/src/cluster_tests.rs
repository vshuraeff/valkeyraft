//! blocking commands (docs/decisions.md B2) on nodes in this process: the real client layer, node and
//! peer links, over a backend in memory or (valkey.rs) over real valkey

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, interval, sleep, timeout, timeout_at};
use valkeyraft_backend::Hints;
use valkeyraft_core::config::LEAD;
use valkeyraft_proto::{Mode, Slot, Value};
use valkeyraft_resp::{encode, frame_len, parse_bulk, split_array};

use crate::api::{
    AppliedReplies, BlockRequest, Delivery, LOADING, ReadBatch, Request, StoreEvent, StoreRequest,
};
use crate::auth::Acl;
use crate::client::tests::getuser;
use crate::config::{Config, Fsync, Lifecycle, Peer};
use crate::failpoints::Failpoints;
use crate::status::Status;
use crate::testing::WAIT;

mod commands;
mod members;
mod valkey;

/// the keys of one memory backend
type Data = HashMap<(u8, Bytes), Held>;

enum Held {
    Text,
    List(VecDeque<Bytes>),
    /// the ids of its entries
    Stream(Vec<Bytes>),
}

struct Node {
    config: Config,
    memory: Arc<Memory>,
    status: Arc<Status>,
    requests: crate::api::Clients,
    /// its process
    _tasks: JoinSet<()>,
    wal: tempfile::TempDir,
}

impl Node {
    async fn start(mut config: Config, wal: tempfile::TempDir) -> Node {
        let mut tasks = JoinSet::new();
        let listener = TcpListener::bind(&config.client_addr).await.unwrap();
        config.client_addr = listener.local_addr().unwrap().to_string();
        let (clients, requests) = crate::api::clients(128);
        let (to_store, store) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let memory = Arc::new(Memory::default());
        let points = Arc::new(Failpoints::new(false));
        let real = !config.backend_addr.is_empty();
        let arbiter = config.arbiter;
        let requests = if real {
            late_readers(requests, memory.clone(), &mut tasks)
        } else {
            requests
        };
        let acl = Arc::new(if real {
            Acl::new(&config).unwrap()
        } else {
            Acl::open()
        });
        let hints = Arc::new(Hints::new(&config.backend_addr));
        let status = Arc::new(Status::new(&config));
        if real {
            let (config, points, acl) = (config.clone(), points.clone(), acl.clone());
            let status = status.clone();
            let store =
                crate::store::run(config, store, events, points, acl, hints.clone(), status);
            tasks.spawn(async move { store.await.expect("store") });
        } else if arbiter {
            // whatever the node sends to a store ends it
            drop(store);
            tasks.spawn(async move { events.closed().await });
        } else {
            tasks.spawn(memory_store(store, events, memory.clone()));
        }
        let node = crate::node::run(
            config.clone(),
            requests,
            to_store,
            from_store,
            points,
            acl.clone(),
            status.clone(),
        );
        let id = config.node_id;
        // a store that goes first in a stop ends its node so too
        tasks.spawn(async move {
            node.await
                .unwrap_or_else(|error| panic!("node {id}: {error}"))
        });
        let (served, sender) = (status.clone(), clients.clone());
        let settings = config.clone();
        let serves = async move {
            let memory = crate::client::RequestMemory::new(settings.request_memory());
            let _ = crate::client::serve(
                listener.into(),
                settings,
                sender,
                acl,
                hints,
                served,
                memory,
            )
            .await;
        };
        if !arbiter {
            tasks.spawn(serves);
        }
        Node {
            config,
            memory,
            status,
            requests: clients,
            _tasks: tasks,
            wal,
        }
    }
}

/// what a test makes of a memory backend
#[derive(Default)]
struct Memory {
    /// it applies and reads nothing while set
    stalled: AtomicBool,
    /// its node waits for the log while set (A9): nothing is applied or read, and what was delivered
    /// meanwhile is applied at the end, its replies lost
    waiting: AtomicBool,
    /// the node has not heard yet that it waits, and admits clients
    unnoticed: AtomicBool,
    /// how many times a waiter of its node read its keys, which it does only once it is registered
    waiter_reads: AtomicUsize,
    /// how many keys its waiters looked at in all, and in the largest request
    looked: AtomicUsize,
    largest_look: AtomicUsize,
    /// the arguments of the longest pop it applied
    longest_pop: AtomicUsize,
    /// an XREAD BLOCK that arrives does not reach its node while set
    late: AtomicBool,
    /// how many did not
    held: AtomicUsize,
}

/// how many keys a read of a waiter looks at
fn keys_of(read: &[Bytes]) -> usize {
    match streams_at(read) {
        Some(first) => (read.len() - first) / 2,
        None => 1,
    }
}

/// where the keys of an XREAD begin
fn streams_at(argv: &[Bytes]) -> Option<usize> {
    let word = |arg: &Bytes| arg.eq_ignore_ascii_case(b"streams");
    argv.iter().position(word).map(|at| at + 1)
}

impl Memory {
    fn stall(&self, on: bool) {
        self.stalled.store(on, Ordering::SeqCst);
    }

    fn wait(&self, on: bool) {
        self.waiting.store(on, Ordering::SeqCst);
    }

    fn hide_the_wait(&self, on: bool) {
        self.unnoticed.store(on, Ordering::SeqCst);
    }
}

struct Cluster {
    nodes: Vec<Node>,
}

fn bulks(items: &[&[u8]]) -> Bytes {
    let mut out = BytesMut::new();
    encode::array_header(&mut out, items.len());
    for item in items {
        encode::bulk(&mut out, item);
    }
    out.freeze()
}

/// the commands these tests send, as valkey answers them in RESP2
fn exec(data: &mut Data, db: u8, argv: &[Bytes]) -> Bytes {
    const WRONGTYPE: Bytes = Bytes::from_static(
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    );
    let name = String::from_utf8_lossy(&argv[0]).to_ascii_uppercase();
    let int = |n: usize| Bytes::from(format!(":{n}\r\n"));
    match name.as_str() {
        "ACL" => getuser(&["on", "nopass"], "+@all", "~*").into(),
        "SET" => {
            data.insert((db, argv[1].clone()), Held::Text);
            Bytes::from_static(b"+OK\r\n")
        }
        "DEL" => int(argv[1..]
            .iter()
            .filter(|key| data.remove(&(db, (*key).clone())).is_some())
            .count()),
        "TYPE" => Bytes::from_static(match data.get(&(db, argv[1].clone())) {
            None => b"+none\r\n",
            Some(Held::Text) => b"+string\r\n",
            Some(Held::List(_)) => b"+list\r\n",
            Some(Held::Stream(_)) => b"+stream\r\n",
        }),
        "LLEN" => match data.get(&(db, argv[1].clone())) {
            None => int(0),
            Some(Held::List(list)) => int(list.len()),
            Some(_) => WRONGTYPE,
        },
        "RPUSH" => {
            let value = data.entry((db, argv[1].clone()));
            let Held::List(list) = value.or_insert_with(|| Held::List(VecDeque::new())) else {
                return WRONGTYPE;
            };
            list.extend(argv[2..].iter().cloned());
            int(list.len())
        }
        "LPOP" => match data.get_mut(&(db, argv[1].clone())) {
            None => Bytes::from_static(b"$-1\r\n"),
            Some(Held::List(_)) => exec(data, db, &["BLPOP".into(), argv[1].clone(), "0".into()]),
            Some(_) => WRONGTYPE,
        },
        "BLPOP" => {
            for key in &argv[1..argv.len() - 1] {
                let at = (db, key.clone());
                let Some(value) = data.get_mut(&at) else {
                    continue;
                };
                let Held::List(list) = value else {
                    return WRONGTYPE;
                };
                let element = list.pop_front().expect("an element");
                if list.is_empty() {
                    data.remove(&at);
                }
                return bulks(&[key, &element]);
            }
            Bytes::from_static(b"*-1\r\n")
        }
        "XADD" => {
            let value = data.entry((db, argv[1].clone()));
            let Held::Stream(ids) = value.or_insert_with(|| Held::Stream(Vec::new())) else {
                return WRONGTYPE;
            };
            if ids.last().is_some_and(|last| *last >= argv[2]) {
                return Bytes::from_static(
                    b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n",
                );
            }
            ids.push(argv[2].clone());
            bulks(&[&argv[2]])
        }
        // answered with the ids alone, which are compared as text
        "XREAD" => {
            let (keys, after) = argv[streams_at(argv).expect("streams")..].split_at(keys_of(argv));
            let mut found = Vec::new();
            for (key, after) in keys.iter().zip(after) {
                match data.get(&(db, key.clone())) {
                    None => {}
                    Some(Held::Stream(ids)) => found.extend(ids.iter().filter(|id| *id > after)),
                    Some(_) => return WRONGTYPE,
                }
            }
            match &found[..] {
                [] => Bytes::from_static(b"*-1\r\n"),
                ids => bulks(&ids.iter().map(|id| &id[..]).collect::<Vec<_>>()),
            }
        }
        "SWAPDB" => {
            let db = |at: usize| -> u8 { std::str::from_utf8(&argv[at]).unwrap().parse().unwrap() };
            let (a, b) = (db(1), db(2));
            let swapped = std::mem::take(data).into_iter().map(|((db, key), held)| {
                let db = match db {
                    db if db == a => b,
                    db if db == b => a,
                    db => db,
                };
                ((db, key), held)
            });
            *data = swapped.collect();
            Bytes::from_static(b"+OK\r\n")
        }
        // the peers of a node over real valkey order its commands; nobody reads what they hold
        _ => Bytes::from_static(b"+OK\r\n"),
    }
}

/// applies deliveries in order; unanswered: with their replies lost, as after a rebuild
fn apply(
    data: &mut Data,
    events: &mpsc::UnboundedSender<StoreEvent>,
    memory: &Memory,
    deliveries: Vec<Delivery>,
    answered: bool,
) {
    for Delivery { slot, value, .. } in deliveries {
        let (id, replies, t_eff) = match value {
            Value::Entry(entry) => {
                for cmd in entry.cmds.iter().filter(|cmd| cmd[0] == b"BLPOP"[..]) {
                    memory.longest_pop.fetch_max(cmd.len(), Ordering::SeqCst);
                }
                let frames = entry.cmds.iter().map(|c| exec(data, entry.db, c));
                let replies = AppliedReplies::Backend(frames.collect());
                (Some(entry.id), Some(replies), entry.ts_ms)
            }
            Value::Noop | Value::Config(_) | Value::Control { .. } => (None, None, 0),
        };
        let _ = events.send(StoreEvent::Applied {
            slot,
            id,
            replies: replies.filter(|_| answered),
            t_eff,
        });
    }
}

/// what the clients of a node ask it for, with each XREAD BLOCK that arrives held back while the test
/// wants it: its client has judged it by then, and its first read runs after all that comes before it
fn late_readers(
    mut requests: crate::api::Requests,
    memory: Arc<Memory>,
    tasks: &mut JoinSet<()>,
) -> crate::api::Requests {
    let (node, passed) = crate::api::clients(128);
    tasks.spawn(async move {
        let mut readers = Vec::new();
        let mut check = interval(Duration::from_millis(5));
        loop {
            let request = tokio::select! {
                _ = check.tick() => None,
                request = requests.recv() => match request {
                    Some(request) => Some(request),
                    None => return,
                },
            };
            let late = memory.late.load(Ordering::SeqCst);
            let mut next = if late {
                Vec::new()
            } else {
                std::mem::take(&mut readers)
            };
            match request {
                Some(Request::Blocking(
                    reader @ BlockRequest::Register {
                        first_read: Some(_),
                        ..
                    },
                )) if late => {
                    readers.push(Request::Blocking(reader));
                    memory.held.fetch_add(1, Ordering::SeqCst);
                }
                request => next.extend(request),
            }
            for request in next {
                let _ = node.send(request).await;
            }
        }
    });
    passed
}

/// a store begins at the first slot that is not applied, and the node gives the log from there
async fn memory_log(events: &mpsc::UnboundedSender<StoreEvent>, next: Slot) -> Vec<Delivery> {
    let (log, given) = oneshot::channel();
    let t_eff = 0;
    let _ = events.send(StoreEvent::Started { next, t_eff, log });
    given.await.unwrap_or_default()
}

async fn memory_store(
    mut requests: mpsc::UnboundedReceiver<StoreRequest>,
    events: mpsc::UnboundedSender<StoreEvent>,
    memory: Arc<Memory>,
) {
    const REFUSED: Bytes = Bytes::from_static(LOADING);
    let mut data = Data::new();
    let given = memory_log(&events, 0).await;
    let mut next = given.len() as Slot;
    apply(&mut data, &events, &memory, given, true);
    let _ = events.send(StoreEvent::Online { marker: None });
    let mut waits = false;
    let mut told = false;
    let mut check = interval(Duration::from_millis(5));
    loop {
        let request = tokio::select! {
            biased;
            _ = check.tick() => None,
            request = requests.recv() => match request {
                Some(request) => Some(request),
                None => return,
            },
        };
        while memory.stalled.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(5)).await;
        }
        if memory.waiting.load(Ordering::SeqCst) {
            waits = true;
            if !told && !memory.unnoticed.load(Ordering::SeqCst) {
                told = true;
                let _ = events.send(StoreEvent::Recovering);
                let _ = events.send(StoreEvent::Waiting);
            }
        } else if waits {
            (waits, told) = (false, false);
            let given = memory_log(&events, next).await;
            next += given.len() as Slot;
            apply(&mut data, &events, &memory, given, false);
            let _ = events.send(StoreEvent::Online { marker: None });
        }
        match request {
            None => {}
            // what comes in a wait, or was sent before the last start, comes again
            Some(StoreRequest::Apply(_)) if waits => {}
            Some(StoreRequest::Apply(mut deliveries)) => {
                deliveries.retain(|delivery| delivery.slot >= next);
                next += deliveries.len() as Slot;
                apply(&mut data, &events, &memory, deliveries, true);
            }
            Some(StoreRequest::Read {
                db, argv, reply, ..
            }) => drop(reply.send(match waits {
                true => REFUSED,
                false => exec(&mut data, db, &argv),
            })),
            Some(StoreRequest::Reads {
                db,
                batch: ReadBatch { reads, reply, .. },
            }) => {
                memory.waiter_reads.fetch_add(1, Ordering::SeqCst);
                let keys = reads.iter().map(|(_, argv)| keys_of(argv)).sum();
                memory.looked.fetch_add(keys, Ordering::SeqCst);
                memory.largest_look.fetch_max(keys, Ordering::SeqCst);
                let _ = reply.send(match waits {
                    true => Err(REFUSED),
                    false => Ok(reads
                        .iter()
                        .map(|(_, argv)| exec(&mut data, db, argv))
                        .collect()),
                });
            }
            Some(_) => panic!("the memory backend has no such request"),
        }
    }
}

impl Cluster {
    /// three nodes over memory backends, ready for clients
    async fn start() -> Cluster {
        Self::start_over(None).await
    }

    /// node 0 over the valkey at this address, if there is one
    async fn start_over(valkey: Option<&str>) -> Cluster {
        let cluster = Self::of(&[0, 1, 2], valkey).await;
        for node in 0..3 {
            cluster.is_ready(node).await;
        }
        cluster
    }

    /// nodes with these ids, which make their first start
    async fn of(ids: &[u16], valkey: Option<&str>) -> Cluster {
        Self::with_times(ids, valkey, (500, 1500)).await
    }

    /// two masters, and the arbiter 2
    async fn dual() -> Cluster {
        Self::with(&[0, 1, 2], None, (500, 1500), Some(2)).await
    }

    /// `suspect_ms` and `lease_ms`
    async fn with_times(ids: &[u16], valkey: Option<&str>, times: (u64, u64)) -> Cluster {
        Self::with(ids, valkey, times, None).await
    }

    async fn with(
        ids: &[u16],
        valkey: Option<&str>,
        times: (u64, u64),
        arbiter: Option<u16>,
    ) -> Cluster {
        let mut configs = Vec::new();
        for &id in ids {
            let backend = valkey.filter(|_| id == 0).unwrap_or_default();
            let (mut config, wal) = config(id, backend.into()).await;
            (config.arbiter, config.first_arbiter) = (arbiter == Some(id), arbiter);
            configs.push((config, wal));
        }
        let peers: Vec<Peer> = configs
            .iter()
            .map(|(config, _)| Peer {
                id: config.node_id,
                addr: config.peer_addr.clone(),
            })
            .collect();
        let mut nodes = Vec::new();
        for (mut config, wal) in configs {
            let me = config.node_id;
            config.peers = peers.iter().filter(|p| p.id != me).cloned().collect();
            (config.suspect_ms, config.lease_ms) = times;
            nodes.push(Node::start(config, wal).await);
        }
        Cluster { nodes }
    }

    async fn is_ready(&self, node: usize) {
        let mut client = self.client(node).await;
        let until = Instant::now() + Duration::from_secs(120);
        while client.call("SET ready 1").await != b"+OK\r\n".as_slice() {
            let status = &self.nodes[node].status;
            assert!(Instant::now() < until, "node {node}: {}", status.json());
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn client(&self, node: usize) -> Client {
        Client {
            stream: TcpStream::connect(&self.nodes[node].config.client_addr)
                .await
                .unwrap(),
            input: BytesMut::new(),
            status: Some(self.nodes[node].status.clone()),
        }
    }

    /// sends a command that has to wait, and returns once this node, over a memory backend, has
    /// registered it. the order of the sends alone does not fix the order of the registrations. the
    /// other waiters of the node have to be idle, for their reads count as well
    async fn block(&self, node: usize, client: &mut Client, line: &str) {
        let reads = &self.nodes[node].memory.waiter_reads;
        let before = reads.load(Ordering::SeqCst);
        client.send(line).await;
        let until = Instant::now() + WAIT;
        while reads.load(Ordering::SeqCst) == before {
            assert!(Instant::now() < until, "not registered in time: {line}");
            sleep(Duration::from_millis(1)).await;
            client.insist(&words(line)).await;
        }
    }
}

/// where a backend in a container reaches a node on its host. on linux that is the bridge gateway, which does
/// not lead to the loopback interface
pub(crate) fn container_feed() -> Lifecycle {
    let host = if cfg!(target_os = "linux") {
        "0.0.0.0"
    } else {
        "127.0.0.1"
    };
    Lifecycle {
        feed_listen: format!("{host}:0"),
        feed_advertise: Some("host.docker.internal".into()),
        ..Lifecycle::default()
    }
}

/// a node of this process on free ports, without peers
async fn config(id: u16, backend_addr: String) -> (Config, tempfile::TempDir) {
    let free = async || {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().to_string()
    };
    let wal = tempfile::tempdir().unwrap();
    let config = Config {
        cluster_name: "test".into(),
        node_id: id,
        arbiter: false,
        first_arbiter: None,
        arbiter_backlog_max_mb: 1024,
        client_addr: "127.0.0.1:0".into(),
        peer_addr: free().await,
        backend_addr,
        wal_dir: wal.path().to_path_buf(),
        admin_addr: None,
        control_socket: None,
        fsync: Fsync::Never,
        default_mode: Mode::Quorum,
        apply_reaps: Default::default(),
        debug_faults: true,
        peer_tls: None,
        client_tls: None,
        allow_insecure: BTreeSet::from(["backend".into()]),
        heartbeat_ms: 50,
        suspect_ms: 500,
        lease_ms: 1500,
        max_skew_ms: 2000,
        max_clients: 256,
        log_format: Default::default(),
        read_pool: 2,
        reap_interval_ms: 0,
        reap_batch: 256,
        order: Default::default(),
        subscriber_memory_mb: 0,
        drain_delay_ms: 0,
        drain_timeout_ms: 8000,
        request_memory_mb: 512,
        password_file: None,
        password_env: None,
        peer_addrs: Default::default(),
        seeds: Vec::new(),
        join: false,
        lifecycle: container_feed(),
        peers: Vec::new(),
        members: Vec::new(),
    };
    (config, wal)
}

/// whether the node did not run a command or, for a write, may not have run it
fn refused(reply: &Bytes) -> bool {
    reply.starts_with(b"-CLUSTERDOWN") || reply == LOADING
}

fn open_slot(status: &Status) -> Slot {
    let shown: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
    shown["first_open_slot"].as_u64().unwrap_or(0)
}

/// the time for what comes when the log of a node has got there. a ring change goes through `LEAD` slots, and so does a
/// write that comes meanwhile. those of a dead voter are revoked one range after the other, and with a slow disk that
/// takes minutes. so each new slot on this way begins the time again. one behind it does not, or the writes of others
/// would hold up the end for ever
struct Patience<'a> {
    status: &'a Status,
    time: Duration,
    slot: Slot,
    last: Slot,
    until: Instant,
}

impl<'a> Patience<'a> {
    fn new(status: &'a Status, way: u64, time: Duration) -> Self {
        let slot = open_slot(status);
        Self {
            status,
            time,
            slot,
            last: slot + way,
            until: Instant::now() + time,
        }
    }

    fn until(&mut self) -> Instant {
        let slot = open_slot(self.status).min(self.last);
        if slot > self.slot {
            (self.slot, self.until) = (slot, Instant::now() + self.time);
        }
        self.until
    }

    async fn gets<T>(mut self, answer: impl Future<Output = T>) -> Option<T> {
        let mut answer = std::pin::pin!(answer);
        loop {
            let until = self.until();
            if let Ok(answer) = timeout_at(until, &mut answer).await {
                return Some(answer);
            }
            if self.until() == until {
                return None;
            }
        }
    }
}

async fn gets<T>(status: &Status, what: &str, answer: impl Future<Output = T>) -> T {
    let got = Patience::new(status, LEAD, members::LONG).gets(answer);
    got.await
        .unwrap_or_else(|| panic!("no answer in time: {what}: {}", status.json()))
}

struct Client {
    stream: TcpStream,
    input: BytesMut,
    /// of its node. a plain valkey has none
    status: Option<Arc<Status>>,
}

fn words(line: &str) -> Vec<&[u8]> {
    line.split(' ').map(str::as_bytes).collect()
}

impl Client {
    /// closes with a reset: a close leaves the port in TIME_WAIT, for 30 s on macos, and repeated runs
    /// of these tests used up the ports of a host
    fn reset(self) {
        self.stream.set_zero_linger().unwrap();
    }

    /// sends one command, its arguments split at single spaces
    async fn send(&mut self, line: &str) {
        self.send_args(&words(line)).await;
    }

    /// sends a command that has to wait again if the node refused it: on a busy host a node can lose its
    /// quorum for a moment, and then it admits nothing
    async fn insist(&mut self, args: &[&[u8]]) {
        if let Ok(reply) = timeout(Duration::ZERO, self.reply()).await {
            let reply = reply.expect("an open connection");
            assert!(refused(&reply), "answered instead of waiting: {reply:?}");
            self.send_args(args).await;
        }
    }

    /// a write that has to run and may run twice
    async fn write(&mut self, line: &str) {
        let until = Instant::now() + Duration::from_secs(50);
        while refused(&self.call(line).await) {
            assert!(Instant::now() < until, "refused all the time: {line}");
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn send_args(&mut self, args: &[&[u8]]) {
        let mut out = BytesMut::new();
        encode::command(&mut out, args);
        self.stream.write_all(&out).await.unwrap();
    }

    /// the next reply frame; none when the connection is closed
    async fn reply(&mut self) -> Option<Bytes> {
        loop {
            if let Some(len) = frame_len(&self.input).unwrap() {
                return Some(self.input.split_to(len).freeze());
            }
            if self.stream.read_buf(&mut self.input).await.ok()? == 0 {
                return None;
            }
        }
    }

    /// whether the command sent last has no answer yet
    async fn waits(&mut self) -> bool {
        let soon = Duration::from_millis(50);
        timeout(soon, self.reply()).await.is_err()
    }

    async fn call(&mut self, line: &str) -> Bytes {
        self.send(line).await;
        timeout(WAIT, self.reply())
            .await
            .unwrap_or_else(|_| panic!("no reply in time: {line}"))
            .expect("an open connection")
    }

    /// `call` for a ring change, or for a write that can wait for one
    async fn call_beside_a_change(&mut self, line: &str) -> Bytes {
        self.send(line).await;
        let status = self.status.clone().expect("a node");
        let reply = gets(&status, line, self.reply()).await;
        reply.expect("an open connection")
    }

    /// the key and element of the pop this client waits in
    async fn popped(&mut self) -> (String, String) {
        let reply = timeout(WAIT, self.reply()).await.expect("a pop in time");
        element(&reply.expect("an open connection")).expect("an element")
    }
}

/// key and element of a pop's reply; none for nil or an error
fn element(reply: &Bytes) -> Option<(String, String)> {
    if !reply.starts_with(b"*2") {
        return None;
    }
    let parts = split_array(reply).unwrap();
    let text = |i: usize| String::from_utf8(parse_bulk(parts[i]).unwrap().to_vec()).unwrap();
    Some((text(0), text(1)))
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }

    /// one or more of a, b and c, in their order
    fn keys(&mut self) -> Vec<&'static str> {
        let mask = self.below(7) + 1;
        let keys = ["a", "b", "c"].into_iter().enumerate();
        keys.filter(|(i, _)| mask >> i & 1 == 1)
            .map(|(_, key)| key)
            .collect()
    }
}

async fn until_empty(client: &mut Client, key: &str) {
    let until = Instant::now() + WAIT;
    while client.call(&format!("LLEN {key}")).await != b":0\r\n".as_slice() {
        assert!(Instant::now() < until, "an element of {key} is left");
        sleep(Duration::from_millis(5)).await;
    }
}

/// how long the slowest SET of another client takes while so many clients each send these commands at
/// once and read their replies: the longest time the node leaves the others without an answer. none when
/// it lost its quorum meanwhile
async fn slowest_beside(
    cluster: &Cluster,
    clients: usize,
    commands: &[Vec<&str>],
) -> Option<Duration> {
    let mut out = BytesMut::new();
    for command in commands {
        encode::command(&mut out, command);
    }
    let (out, replies) = (out.freeze(), commands.len());
    let mut other = cluster.client(0).await;
    other.call("SET other 1").await;
    let mut senders = JoinSet::new();
    for _ in 0..clients {
        let Client {
            stream, mut input, ..
        } = cluster.client(0).await;
        let out = out.clone();
        senders.spawn(async move {
            let (mut read, mut write) = stream.into_split();
            let writer = tokio::spawn(async move { write.write_all(&out).await.map(|()| write) });
            let mut quorum = true;
            for _ in 0..replies {
                while frame_len(&input).unwrap().is_none() {
                    assert_ne!(read.read_buf(&mut input).await.unwrap(), 0, "closed");
                }
                let reply = input.split_to(frame_len(&input).unwrap().unwrap());
                quorum &= !reply.starts_with(b"-CLUSTERDOWN");
            }
            drop(writer.await);
            quorum
        });
    }
    let (mut slowest, mut quorum) = (Duration::ZERO, true);
    let guard = Instant::now() + Duration::from_secs(50);
    while !senders.is_empty() {
        assert!(Instant::now() < guard, "no end");
        let at = Instant::now();
        quorum &= other.call("SET other 1").await == b"+OK\r\n".as_slice();
        slowest = slowest.max(at.elapsed());
        while let Some(sent) = senders.try_join_next() {
            quorum &= sent.unwrap();
        }
    }
    quorum.then_some(slowest)
}

/// fails if these commands, of so many clients, leave another one without an answer for longer than
/// plain commands of their size do. a node that walks the waited keys for each write, or parses the
/// arguments of a blocking command itself, does so for seconds, and every time: a busy host only now and
/// then
async fn hold_up_nobody(
    cluster: &Cluster,
    clients: usize,
    plain: &[Vec<&str>],
    blocking: &[Vec<&str>],
) {
    let mut tries = Vec::new();
    while tries.len() < 3 {
        let plain = slowest_beside(cluster, clients, plain).await;
        let blocking = slowest_beside(cluster, clients, blocking).await;
        if let (Some(plain), Some(blocking)) = (plain, blocking)
            && blocking < plain.max(Duration::from_millis(100)) * 20
        {
            return;
        }
        tries.push((plain, blocking));
    }
    panic!("beside plain and beside blocking commands: {tries:?}");
}

fn in_transaction<'a>(command: &[&'a str], n: usize) -> Vec<Vec<&'a str>> {
    let mut commands = vec![vec!["MULTI"]];
    commands.extend(std::iter::repeat_n(command.to_vec(), n));
    commands.push(vec!["EXEC"]);
    commands
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_digits_of_queued_timeouts_hold_up_nobody() {
    let cluster = Cluster::start().await;
    let digits = format!("0.{}", "123".repeat(1701));
    let plain = in_transaction(&["SETRANGE", "k", "0", &digits], 1_000);
    let blocking = in_transaction(&["BLPOP", "k", &digits], 1_000);
    hold_up_nobody(&cluster, 1, &plain, &blocking).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_options_of_a_queued_xread_hold_up_nobody() {
    let cluster = Cluster::start().await;
    let [plain, blocking] = ["COUNT", "BLOCK"].map(|option| {
        let mut command = vec!["XREAD"];
        command.extend([option, "1"].repeat(50_000));
        command.extend(["STREAMS", "s", "0"]);
        in_transaction(&command, 1)
    });
    hold_up_nobody(&cluster, 1, &plain, &blocking).await;
}

/// clients that wait in these commands, each once it is registered
async fn waiting(cluster: &Cluster, commands: &[Vec<&str>]) -> Vec<Client> {
    fn args<'a>(command: &[&'a str]) -> Vec<&'a [u8]> {
        command.iter().map(|arg| arg.as_bytes()).collect()
    }
    let mut waiters = Vec::new();
    for command in commands {
        let mut waiter = cluster.client(0).await;
        waiter.send_args(&args(command)).await;
        waiters.push(waiter);
    }
    let reads = &cluster.nodes[0].memory.waiter_reads;
    let until = Instant::now() + Duration::from_secs(50);
    while reads.load(Ordering::SeqCst) < commands.len() {
        assert!(Instant::now() < until, "not registered in time");
        sleep(Duration::from_millis(5)).await;
        for (waiter, command) in waiters.iter_mut().zip(commands) {
            waiter.insist(&args(command)).await;
        }
    }
    waiters
}

/// the same writes of many keys beside many clients that read all of them
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wide_writes_beside_many_wide_readers_hold_up_nobody() {
    let cluster = Cluster::start().await;
    let names = |prefix| -> Vec<String> { (0..1_000).map(|i| format!("{prefix}{i}")).collect() };
    let (read, unread) = (names("read"), names("unread"));
    let mut xread = vec!["XREAD", "BLOCK", "0", "STREAMS"];
    xread.extend(read.iter().map(|key| &key[..]));
    xread.extend(["0"].repeat(read.len()));
    let mut waiters = waiting(&cluster, &vec![xread; 180]).await;
    let [plain, writes] = [&unread, &read].map(|keys| {
        let mut del = vec!["DEL"];
        del.extend(keys.iter().map(|key| &key[..]));
        vec![del]
    });
    hold_up_nobody(&cluster, 20, &plain, &writes).await;
    assert!(waiters[0].waits().await);
}

/// waits until the waiters of node 0 have looked at this many keys in all, and a little longer for those
/// that look at more, and returns how many it were. a host that stops for a while makes it later, or hides
/// that they look at more; it never makes them more
async fn looked(cluster: &Cluster, keys: usize) -> usize {
    let looked = &cluster.nodes[0].memory.looked;
    let until = Instant::now() + Duration::from_secs(50);
    while looked.load(Ordering::SeqCst) < keys {
        assert!(Instant::now() < until, "{looked:?} keys of {keys}");
        sleep(Duration::from_millis(5)).await;
    }
    sleep(Duration::from_millis(100)).await;
    looked.load(Ordering::SeqCst)
}

/// a command that waits on many keys and is not served pays for them when it arrives, and not again
/// with each small write that wakes it for nothing: neither in what it looks at nor in what it orders
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_write_beside_a_wide_waiter_stays_small() {
    const KEYS: usize = 3_000;
    let names: Vec<String> = (0..KEYS).map(|i| format!("f{i}")).collect();
    let mut blpop = vec!["BLPOP"];
    blpop.extend(names.iter().map(|key| &key[..]));
    blpop.extend(["z", "0"]);
    let mut xread = vec!["XREAD", "BLOCK", "0", "STREAMS"];
    xread.extend(names.iter().map(|key| &key[..]));
    xread.push("z");
    xread.extend(["5"].repeat(KEYS + 1));
    // a list that is empty again before the pop, and a stream entry that is not newer than the id
    for (wait, writes, last) in [
        (blpop, ["RPUSH z x", "LPOP z"], "RPUSH z x"),
        (xread, ["XADD z 1-1 f v", "DEL z"], "XADD z 6-1 f v"),
    ] {
        let cluster = Cluster::start().await;
        let mut waiter = waiting(&cluster, &[wait]).await.remove(0);
        // its arrival looks at all of them
        let before = looked(&cluster, KEYS + 1).await;
        assert_eq!(before, KEYS + 1);
        let mut writer = cluster.client(0).await;
        let mut rounds = 0;
        while rounds < 30 && waiter.waits().await {
            for write in writes {
                writer.call(write).await;
            }
            rounds += 1;
        }
        writer.write(last).await;
        // it was still there, or had won an element before
        if rounds == 30 {
            assert!(timeout(WAIT, waiter.reply()).await.unwrap().is_some());
        }
        // it has its reply, so it looks at nothing any more
        let after = cluster.nodes[0].memory.looked.load(Ordering::SeqCst) - before;
        assert!(
            after <= 10 * (rounds + 1),
            "{after} keys in {rounds} rounds"
        );
        for node in &cluster.nodes {
            let longest = node.memory.longest_pop.load(Ordering::SeqCst);
            assert!(longest <= 3, "a pop of {longest} arguments");
        }
    }
}

/// what makes every waiter look at all its keys, a write to a whole database or more marks than a pass
/// makes, is looked at in portions: the store serves the other clients between two of them
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_look_at_very_many_keys_in_portions() {
    let mut rounds = 1;
    while !each_looks_once_in_portions().await {
        rounds += 1;
        assert!(rounds <= 5, "a write was refused in every round");
    }
}

/// a round of it. false: a node that loses its quorum for a moment refuses a write or does not know whether
/// it ran, and then it can run much later, so nobody can say how many looks are right
async fn each_looks_once_in_portions() -> bool {
    const KEYS: usize = 2_000;
    const READERS: usize = 25;
    let cluster = Cluster::start().await;
    let names: Vec<String> = (0..KEYS).map(|i| format!("s{i}")).collect();
    let mut xread = vec!["XREAD", "BLOCK", "0", "STREAMS"];
    xread.extend(names.iter().map(|key| &key[..]));
    xread.extend(["5"].repeat(KEYS));
    let mut blpop = vec!["BLPOP"];
    blpop.extend(names.iter().map(|key| &key[..]));
    blpop.push("0");
    let mut commands = vec![xread; READERS];
    commands.push(blpop);
    let mut waiters = waiting(&cluster, &commands).await;
    let all = KEYS * commands.len();
    let mut before = looked(&cluster, all).await;
    assert_eq!(before, all, "their arrival");
    let largest = &cluster.nodes[0].memory.largest_look;
    let mut writer = cluster.client(1).await;
    let del = format!("DEL {}", names[..200].join(" "));
    for write in ["SWAPDB 0 1", &del] {
        // the read of an XREAD that arrives is one command
        largest.store(0, Ordering::SeqCst);
        if refused(&writer.call(write).await) {
            return false;
        }
        let after = looked(&cluster, before + all).await;
        assert_eq!(after, before + all, "{write}: each waiter looks once");
        assert!(largest.load(Ordering::SeqCst) <= 512, "{write}");
        before = after;
    }
    let mut pop = waiters.pop().unwrap();
    writer.write(&format!("XADD s{} 6-1 f v", KEYS - 1)).await;
    for mut reader in waiters {
        let read = timeout(WAIT, reader.reply()).await.expect("the entry");
        assert_eq!(read.unwrap(), bulks(&[b"6-1"]));
    }
    // a reader that looks this late would find a list among its streams
    writer.write("RPUSH s7 x").await;
    assert_eq!(pop.popped().await, ("s7".into(), "x".into()));
    true
}

/// a list that holds elements all the time never looks empty to its consumers, however short their
/// timeouts are and however many of them the node serves one after the other
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn consumers_of_a_full_list_get_its_elements() {
    const CONSUMERS: usize = 20;
    const EACH: usize = 10;
    // a host that stops for 100 ms hides the list from those that look at it then (B2): some replies may be
    // nil, and a bad round is played again. a node that lets the timeouts run out in the queue answers three
    // of four with nil in every round
    let mut nils = Vec::new();
    while nils.len() < 5 {
        let cluster = Cluster::start().await;
        let mut producer = cluster.client(1).await;
        let elements = vec!["x"; 2 * CONSUMERS * EACH].join(" ");
        producer.call(&format!("RPUSH full {elements}")).await;
        producer.call("RING SYNC").await;
        let mut consumers = JoinSet::new();
        for _ in 0..CONSUMERS {
            let mut client = cluster.client(0).await;
            client.call("RING SYNC").await;
            consumers.spawn(async move {
                let mut nil = 0;
                for _ in 0..EACH {
                    let got = client.call("BLPOP full 0.001").await;
                    nil += usize::from(element(&got).is_none());
                }
                nil
            });
        }
        let nil: usize = consumers.join_all().await.into_iter().sum();
        if nil <= CONSUMERS * EACH / 4 {
            return;
        }
        nils.push(nil);
    }
    panic!("{nils:?} times nil");
}

/// writes to a whole database beside 60000 waited keys: a hundred in one entry, or of fifty clients
async fn beside_many_waited_keys(write: &[&str], one_entry: bool) {
    let cluster = Cluster::start().await;
    let keys: Vec<String> = (0..60_000).map(|i| format!("waited{i}")).collect();
    let mut blpop = vec!["BLPOP"];
    blpop.extend(keys.iter().map(|key| &key[..]));
    blpop.push("0");
    let mut waiters = waiting(&cluster, &[blpop]).await;
    let (clients, writes) = if one_entry {
        (1, in_transaction(write, 100))
    } else {
        (50, vec![write.to_vec(); 5])
    };
    let plain = vec![vec!["SET", "k", "v"]; writes.len()];
    hold_up_nobody(&cluster, clients, &plain, &writes).await;
    assert!(waiters[0].waits().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_flushes_of_one_transaction_beside_many_waited_keys_hold_up_nobody() {
    beside_many_waited_keys(&["FLUSHDB"], true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_swaps_of_one_transaction_beside_many_waited_keys_hold_up_nobody() {
    beside_many_waited_keys(&["SWAPDB", "0", "1"], true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_flushes_of_many_clients_beside_many_waited_keys_hold_up_nobody() {
    beside_many_waited_keys(&["FLUSHDB"], false).await;
}

/// a full-mode pop holds its key until it applied here, not until the other nodes applied it: the
/// next waiter goes on while a peer is stalled, and only the full-mode reply waits for that peer
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_mode_pop_frees_its_key_at_the_local_apply() {
    let cluster = Cluster::start().await;
    let mut full = cluster.client(0).await;
    let mut quorum = cluster.client(0).await;
    let mut producer = cluster.client(0).await;
    assert_eq!(full.call("RING MODE full").await, b"+OK\r\n".as_slice());
    cluster.block(0, &mut full, "BLPOP k 0").await;
    cluster.block(0, &mut quorum, "BLPOP k 0").await;
    cluster.nodes[2].memory.stall(true);
    let pushed = producer.call("RPUSH k first second").await;
    assert_eq!(pushed, b":2\r\n".as_slice());
    let k = |e: &str| ("k".to_string(), e.to_string());
    assert_eq!(quorum.popped().await, k("second"));
    let early = timeout(Duration::from_millis(100), full.reply()).await;
    assert!(early.is_err(), "answered before every node applied it");
    cluster.nodes[2].memory.stall(false);
    assert_eq!(full.popped().await, k("first"));
}

/// a full-mode pop that applied empty changed nothing: its waiter does not wait for the stalled peer
/// and takes the next element
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_full_mode_pop_waits_on_without_its_peers() {
    let cluster = Cluster::start().await;
    let mut waiters = [cluster.client(0).await, cluster.client(1).await];
    for (node, waiter) in waiters.iter_mut().enumerate() {
        waiter.call("RING MODE full").await;
        cluster.block(node, waiter, "BLPOP k 0").await;
    }
    cluster.nodes[2].memory.stall(true);
    // both nodes propose a pop for the first element; one of them applies empty
    let mut producer = cluster.client(0).await;
    for element in ["first", "second"] {
        producer.call(&format!("RPUSH k {element}")).await;
        until_empty(&mut producer, "k").await;
    }
    cluster.nodes[2].memory.stall(false);
    let mut got = [waiters[0].popped().await.1, waiters[1].popped().await.1];
    got.sort();
    assert_eq!(got, ["first", "second"]);
}

/// a node that waits for its log (A9) keeps the clients that wait: their timeouts run, whether they own
/// their key or sleep behind its owner, and those that are left get what the others wrote meanwhile once
/// the node serves again. a pop proposed before has an unknown outcome, for the rebuild loses its reply;
/// a new blocking command is refused
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_outlive_a_wait_for_the_log() {
    let cluster = Cluster::start().await;
    let mut producer = cluster.client(1).await;
    let mut observer = cluster.client(0).await;
    let mut full = cluster.client(0).await;
    full.call("RING MODE full").await;
    cluster.nodes[2].memory.stall(true);
    full.send("BLPOP full 0").await;
    producer.call("RPUSH full e").await;
    // popped here, and not answered: node 2 has not applied it. an empty list is no proof of the pop,
    // because this node can apply the push after the one that answered it
    let popped = &cluster.nodes[0].memory.longest_pop;
    let until = Instant::now() + WAIT;
    while popped.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < until, "no pop at this node");
        sleep(Duration::from_millis(1)).await;
    }
    let (mut waiters, mut begun) = (Vec::new(), Vec::new());
    for line in [
        "BLPOP k 3",
        "BLPOP k 0",
        "BLPOP k 0",
        "XREAD BLOCK 0 STREAMS s 0",
        // the owner of its key never leaves
        "BLPOP held 0",
        "BLPOP held 3",
    ] {
        let mut client = cluster.client(0).await;
        begun.push(Instant::now());
        cluster.block(0, &mut client, line).await;
        waiters.push(client);
    }
    cluster.nodes[0].memory.wait(true);
    // both are read from now on, each with a time of its own: an answer that comes too soon does not pass behind the
    // wait for the other
    let timed = [5, 0].map(|at| {
        let (mut client, begun) = (waiters.remove(at), begun[at]);
        tokio::spawn(async move {
            let nil = timeout(WAIT, client.reply()).await;
            let took = begun.elapsed();
            let nil = nil.expect("its timeout").unwrap();
            assert_eq!(nil, b"*-1\r\n".as_slice(), "waiter {at}");
            assert!(took >= Duration::from_secs(3), "waiter {at}: {took:?}");
        })
    });
    let lost = timeout(WAIT, full.reply()).await.expect("an answer now");
    assert!(lost.unwrap().starts_with(b"-CLUSTERDOWN"));
    for refused in ["LLEN k", "BLPOP k 0", "XREAD BLOCK 0 STREAMS s 0"] {
        assert_eq!(observer.call(refused).await, LOADING, "{refused}");
    }
    for waiter in &mut waiters {
        assert!(waiter.waits().await, "answered by a node that waits");
    }
    cluster.nodes[2].memory.stall(false);
    // it gives the owner a turn, whose reads the node refuses until the timeout
    let pushed = producer.call("RPUSH k first second").await;
    assert_eq!(pushed, b":2\r\n".as_slice());
    producer.call("XADD s 1-1 f v").await;
    for timed in timed {
        timed.await.unwrap();
    }
    for waiter in &mut waiters {
        assert!(waiter.waits().await, "answered by a node that waits");
    }
    cluster.nodes[0].memory.wait(false);
    for (at, element) in [(0, "first"), (1, "second")] {
        assert_eq!(waiters[at].popped().await, ("k".into(), element.into()));
    }
    let read = timeout(WAIT, waiters[2].reply()).await.expect("the entry");
    assert_eq!(read.unwrap(), bulks(&[b"1-1"]));
}

/// the same for commands the node admitted just before it heard that its backend is gone. a pop is
/// registered then: it times out in the wait or is served after it. an XREAD is admitted with its first
/// read, so it is refused
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_that_arrive_as_the_backend_goes_outlive_the_wait() {
    let cluster = Cluster::start().await;
    let memory = &cluster.nodes[0].memory;
    let mut producer = cluster.client(1).await;
    let mut clients = Vec::new();
    for _ in 0..4 {
        let mut client = cluster.client(0).await;
        // signed in before the backend goes
        assert_eq!(client.call("LLEN k").await, b":0\r\n".as_slice());
        clients.push(client);
    }
    let [timed, parked, reader, observer] = &mut clients[..] else {
        unreachable!("four clients");
    };
    memory.hide_the_wait(true);
    memory.wait(true);
    while observer.call("LLEN k").await != LOADING {
        sleep(Duration::from_millis(5)).await;
    }
    let started = Instant::now();
    cluster.block(0, timed, "BLPOP k 2").await;
    parked.send("BLPOP k 0").await;
    // the reads of the first one, refused and tried again, hide the registration of this one
    sleep(Duration::from_millis(200)).await;
    assert_eq!(reader.call("XREAD BLOCK 0 STREAMS s 0").await, LOADING);
    // the timeout of the other one can be over by now. a refusal is no nil
    assert!(parked.waits().await, "not admitted");
    memory.hide_the_wait(false);
    producer.call("RPUSH k e").await;
    let nil = timeout(WAIT, timed.reply()).await.expect("its timeout");
    assert_eq!(nil.unwrap(), b"*-1\r\n".as_slice());
    assert!(started.elapsed() >= Duration::from_secs(2));
    assert!(parked.waits().await, "answered by a node that waits");
    memory.wait(false);
    assert_eq!(parked.popped().await, ("k".into(), "e".into()));
}

/// waiters of one node with overlapping key sets: each push goes to the oldest waiter of its key
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_with_overlapping_keys_are_served_in_arrival_order() {
    let cluster = Cluster::start().await;
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut producers = Vec::new();
    for node in 0..3 {
        producers.push(cluster.client(node).await);
    }
    for round in 0..10 {
        let mut waiting: Vec<(Client, Vec<&str>)> = Vec::new();
        for _ in 0..8 {
            let mut keys = rng.keys();
            if rng.below(2) == 0 {
                keys.reverse();
            }
            let mut client = cluster.client(0).await;
            let line = format!("BLPOP {} 0", keys.join(" "));
            cluster.block(0, &mut client, &line).await;
            waiting.push((client, keys));
        }
        let mut n = 0;
        while !waiting.is_empty() {
            let waited: Vec<&str> = waiting.iter().flat_map(|(_, keys)| keys).copied().collect();
            let key = rng.pick(&waited);
            let oldest = waiting.iter().position(|(_, keys)| keys.contains(&key));
            let (mut client, keys) = waiting.remove(oldest.expect("a waiter of the key"));
            let sent = format!("{round}-{n}");
            let pushed = producers[rng.below(3)]
                .call(&format!("RPUSH {key} {sent}"))
                .await;
            assert_eq!(pushed, b":1\r\n".as_slice(), "{sent} to {key}");
            let got = client.popped().await;
            assert_eq!(got, (key.to_string(), sent), "{keys:?}, then {waited:?}");
            client.reset();
            n += 1;
        }
    }
}

/// what happens to node 0 while the others go on
#[derive(Clone, Copy, PartialEq)]
enum Trouble {
    None,
    Partition,
    /// it waits for its log three times (A9)
    Wait,
}

/// producers and consumers on three nodes with random key sets, timeouts and disconnects, and with
/// trouble on node 0 when asked: no element is delivered twice, none is lost without a client that
/// left or got an unknown outcome, no wait outlives its timeout and no element is left while waiters
/// that never time out are there
async fn exactly_once(seed: u64, trouble: Trouble) {
    const PRODUCERS: usize = 6;
    const EACH: usize = 80;
    let cluster = Arc::new(Cluster::start().await);
    let seen: Arc<Mutex<HashMap<String, usize>>> = Arc::default();
    let unknown = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let mut consumers = JoinSet::new();
    for w in 0..18 {
        let (cluster, seen) = (cluster.clone(), seen.clone());
        let (unknown, stop) = (unknown.clone(), stop.clone());
        consumers.spawn(async move {
            let mut rng = Rng(seed ^ (w as u64 + 1).wrapping_mul(0x2545_f491_4f6c_dd1d));
            let patient = w < 3;
            let mut client = cluster.client(w % 3).await;
            while !stop.load(Ordering::SeqCst) {
                if patient {
                    client.send("BLPOP a b c 0").await;
                } else {
                    let keys = rng.keys().join(" ");
                    client
                        .send(&format!("BLPOP {keys} 0.0{}", rng.below(9) + 1))
                        .await;
                }
                if !patient && rng.below(12) == 0 {
                    // leaves, perhaps with an element on its way
                    sleep(Duration::from_millis(rng.below(15) as u64)).await;
                    unknown.fetch_add(1, Ordering::SeqCst);
                    let left = std::mem::replace(&mut client, cluster.client(w % 3).await);
                    if w % 2 == 0 {
                        left.reset();
                    }
                    continue;
                }
                let sent = Instant::now();
                let reply = loop {
                    match timeout(Duration::from_millis(300), client.reply()).await {
                        Ok(reply) => break reply.expect("an open connection"),
                        Err(_) if stop.load(Ordering::SeqCst) => return,
                        Err(_) => {
                            let late = sent.elapsed() > Duration::from_secs(8);
                            let excused = patient || trouble != Trouble::None;
                            assert!(excused || !late, "a wait hangs");
                        }
                    }
                };
                if let Some((_, element)) = element(&reply) {
                    *seen.lock().unwrap().entry(element).or_default() += 1;
                } else if reply != b"*-1\r\n".as_slice() {
                    let refused = reply.starts_with(b"-CLUSTERDOWN");
                    assert!(refused || reply.starts_with(b"-LOADING"), "{reply:?}");
                    unknown.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_millis(20)).await;
                }
            }
        });
    }
    let pushed_unknown: Arc<Mutex<BTreeSet<String>>> = Arc::default();
    let mut producers = JoinSet::new();
    for p in 0..PRODUCERS {
        let (cluster, pushed_unknown) = (cluster.clone(), pushed_unknown.clone());
        producers.spawn(async move {
            let mut rng = Rng(seed ^ (p as u64 + 77).wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let mut client = cluster.client(p % 3).await;
            for i in 0..EACH {
                let key = rng.pick(&["a", "b", "c"]);
                let element = format!("{p}-{i}");
                let reply = client.call(&format!("RPUSH {key} {element}")).await;
                if !reply.starts_with(b":") {
                    pushed_unknown.lock().unwrap().insert(element);
                    sleep(Duration::from_millis(30)).await;
                }
                let pace = if trouble == Trouble::None { 6 } else { 60 };
                sleep(Duration::from_millis(rng.below(pace) as u64)).await;
            }
        });
    }
    match trouble {
        Trouble::None => {}
        Trouble::Partition => {
            let mut control = cluster.client(0).await;
            sleep(Duration::from_millis(500)).await;
            for peer in ["1", "2"] {
                control.call(&format!("RING DEBUG ISOLATE {peer}")).await;
            }
            sleep(Duration::from_millis(2300)).await;
            control.call("RING DEBUG HEAL").await;
        }
        Trouble::Wait => {
            for _ in 0..3 {
                sleep(Duration::from_millis(400)).await;
                cluster.nodes[0].memory.wait(true);
                sleep(Duration::from_millis(400)).await;
                cluster.nodes[0].memory.wait(false);
            }
        }
    }
    while let Some(done) = producers.join_next().await {
        done.unwrap();
    }
    let mut reader = cluster.client(1).await;
    for key in ["a", "b", "c"] {
        until_empty(&mut reader, key).await;
    }
    // the replies of the last pops
    sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    while let Some(done) = consumers.join_next().await {
        done.unwrap();
    }
    let seen = seen.lock().unwrap();
    let twice: Vec<_> = seen.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "delivered twice: {twice:?}");
    let pushes = pushed_unknown.lock().unwrap();
    let unseen_pushes = pushes.iter().filter(|e| !seen.contains_key(*e)).count();
    let lost = PRODUCERS * EACH - seen.len();
    let excused = unknown.load(Ordering::SeqCst) + unseen_pushes;
    assert!(lost <= excused, "{lost} lost, {excused} unknown outcomes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_and_consumers_on_three_nodes() {
    exactly_once(1, Trouble::None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_and_consumers_through_a_partition() {
    exactly_once(11, Trouble::Partition).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_and_consumers_through_waits_for_the_log() {
    exactly_once(5, Trouble::Wait).await;
}
