use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use valkeyraft_resp::{encode, parse_request};

use super::*;
use crate::testing::WAIT;

/// a backend that answers a flagged reader and records what it was sent
#[derive(Default)]
struct Backend {
    dbs: BTreeMap<u8, BTreeMap<Bytes, i64>>,
    commands: std::sync::Mutex<Vec<(Instant, String)>>,
    connections: AtomicUsize,
    /// the next SCAN closes its connection
    drop_scan: AtomicBool,
    /// a connection closes instead of answering another SCAN after this many; 0 is no limit
    scans_per_connection: AtomicUsize,
    /// every SCAN of this db, plus one, closes its connection; 0 is none
    broken_db: AtomicUsize,
    /// a SCAN of this db, plus one, is never answered; 0 is none
    silent_db: AtomicUsize,
    /// this many connections after the first are closed at once
    refused: AtomicUsize,
}

impl Backend {
    fn new(dbs: impl IntoIterator<Item = (u8, Vec<(Bytes, i64)>)>) -> Arc<Self> {
        Arc::new(Self {
            dbs: dbs
                .into_iter()
                .map(|(db, keys)| (db, keys.into_iter().collect()))
                .collect(),
            ..Self::default()
        })
    }

    async fn serve(self: Arc<Self>, mut stream: TcpStream) {
        let earlier = self.connections.fetch_add(1, Ordering::Relaxed);
        if (1..=self.refused.load(Ordering::Relaxed)).contains(&earlier) {
            return;
        }
        let (mut input, mut db, mut scans) = (BytesMut::new(), 0, 0);
        while stream.read_buf(&mut input).await.is_ok_and(|n| n > 0) {
            let mut reply = BytesMut::new();
            while let Some((argv, used)) = parse_request(&input).unwrap() {
                input.advance(used);
                let words: Vec<_> = argv.iter().map(|a| String::from_utf8_lossy(a)).collect();
                let line = words.join(" ");
                self.commands.lock().unwrap().push((Instant::now(), line));
                match &*words[0] {
                    "CLIENT" => reply.extend_from_slice(b"+OK\r\n"),
                    "SELECT" => {
                        db = words[1].parse().unwrap();
                        reply.extend_from_slice(b"+OK\r\n");
                    }
                    "INFO" => {
                        let mut text = String::from("# Keyspace\r\n");
                        for (db, keys) in &self.dbs {
                            let expires = keys.values().filter(|d| **d != -1).count();
                            text += &format!(
                                "db{db}:keys={},expires={expires},avg_ttl=0\r\n",
                                keys.len()
                            );
                        }
                        encode::bulk(&mut reply, text.as_bytes());
                    }
                    "SCAN" => {
                        let limit = self.scans_per_connection.load(Ordering::Relaxed);
                        if self.drop_scan.swap(false, Ordering::Relaxed)
                            || limit > 0 && scans == limit
                            || self.broken_db.load(Ordering::Relaxed) == usize::from(db) + 1
                        {
                            return;
                        }
                        scans += 1;
                        if self.silent_db.load(Ordering::Relaxed) == usize::from(db) + 1 {
                            continue;
                        }
                        let (at, count): (usize, usize) =
                            (words[1].parse().unwrap(), words[3].parse().unwrap());
                        let keys = &self.dbs[&db];
                        let end = keys.len().min(at + count);
                        let next = if end == keys.len() { 0 } else { end };
                        encode::array_header(&mut reply, 2);
                        encode::bulk(&mut reply, next.to_string().as_bytes());
                        encode::array_header(&mut reply, end - at);
                        for key in keys.keys().skip(at).take(count) {
                            encode::bulk(&mut reply, key);
                        }
                    }
                    "PEXPIRETIME" => {
                        let deadline = self.dbs[&db].get(&argv[1]).unwrap_or(&-2);
                        reply.extend_from_slice(format!(":{deadline}\r\n").as_bytes());
                    }
                    _ => panic!("a scan connection sent {words:?}"),
                }
            }
            stream.write_all(&reply).await.unwrap();
        }
    }

    fn sent(&self, command: &str) -> Vec<Instant> {
        let commands = self.commands.lock().unwrap();
        commands
            .iter()
            .filter(|(_, line)| line.split(' ').next() == Some(command))
            .map(|(at, _)| *at)
            .collect()
    }
}

/// database and cursor of every SCAN in `commands`
fn steps(commands: &[(Instant, String)]) -> Vec<(&str, &str)> {
    let mut db = "";
    let mut steps = Vec::new();
    for (_, line) in commands {
        if let Some(selected) = line.strip_prefix("SELECT ") {
            db = selected;
        } else if let Some(step) = line.strip_prefix("SCAN ") {
            steps.push((db, step.split(' ').next().unwrap()));
        }
    }
    steps
}

/// the reaper under test; the test plays the node actor, and a task plays the store
struct Harness {
    node: crate::api::Requests,
    leases: Arc<std::sync::Mutex<Vec<Arc<Lease>>>>,
    /// what the reaper said of itself when it last asked for the turn
    failed_passes: u32,
}

async fn harness(backend: &Arc<Backend>, options: &str) -> Harness {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = backend.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            // as the node does on its own connections. without it a delayed acknowledgement of linux
            // holds a small reply back for longer than some intervals here
            stream.set_nodelay(true).unwrap();
            tokio::spawn(served.clone().serve(stream));
        }
    });
    let config = Config::parse(&format!(
        "cluster_name = \"test\"\nnode_id = 0\nclient_addr = \"127.0.0.1:7000\"\npeer_addr = \"127.0.0.1:7100\"\n\
         backend_addr = \"{addr}\"\nwal_dir = \"unused\"\n{options}\n\
         [[members]]\nid = 0\naddr = \"127.0.0.1:7100\"\n\
         [[members]]\nid = 1\naddr = \"127.0.0.1:7101\"\n\
         [[members]]\nid = 2\naddr = \"127.0.0.1:7102\"\n"
    ))
    .unwrap();
    let (to_node, node) = crate::api::clients(8);
    let (to_store, mut store) = mpsc::unbounded_channel();
    let leases = Arc::<std::sync::Mutex<Vec<Arc<Lease>>>>::default();
    let given = leases.clone();
    tokio::spawn(async move {
        while let Some(StoreRequest::Scanner { reader, reply }) = store.recv().await {
            let lease = Lease::new(reader);
            given.lock().unwrap().push(lease.clone());
            drop(reply.send(lease));
        }
    });
    tokio::spawn(run(config, to_node, to_store, Arc::default()));
    Harness {
        node,
        leases,
        failed_passes: 0,
    }
}

impl Harness {
    /// the next proposal and its reply channel, with every turn question answered `turn`
    async fn proposal(&mut self, turn: bool) -> (u8, Vec<Bytes>, oneshot::Sender<Bytes>) {
        loop {
            match self.node.recv().await.expect("the reaper runs") {
                Request::ReapTurn {
                    failed_passes,
                    reply,
                } => {
                    self.failed_passes = failed_passes;
                    let _ = reply.send(turn);
                }
                Request::Submit {
                    db,
                    kind: EntryKind::Reap,
                    mut commands,
                    reply,
                    // B4: marks go with the entries of clients only
                    boundary: None,
                    ..
                } => {
                    assert_eq!(commands.len(), 1);
                    let Some(Command::Plain(keys)) = commands.pop() else {
                        panic!("the keys to reap");
                    };
                    return (db, keys, reply);
                }
                _ => panic!("the reaper sent another request"),
            }
        }
    }

    /// asserts that nothing is proposed for `span`
    async fn idle(&mut self, turn: bool, span: Duration) {
        if let Ok((db, keys, _)) = timeout(span, self.proposal(turn)).await {
            panic!("proposed {} keys of db {db}", keys.len());
        }
    }

    /// waits until the backend was sent `n` of `command`; nothing is proposed meanwhile
    async fn sent(&mut self, backend: &Backend, command: &str, n: usize) {
        let sent = async {
            while backend.sent(command).len() < n {
                self.idle(true, Duration::from_millis(5)).await;
            }
        };
        timeout(WAIT, sent).await.expect(command);
    }
}

fn keys(prefix: &str, n: usize, deadline: i64) -> Vec<(Bytes, i64)> {
    (0..n)
        .map(|i| (Bytes::from(format!("{prefix}{i}")), deadline))
        .collect()
}

fn ok(reply: oneshot::Sender<Bytes>) {
    reply.send(Bytes::from_static(b"+OK\r\n")).unwrap();
}

#[test]
fn only_passed_deadlines_are_due() {
    for (deadline, want) in [
        (-2, false),
        (-1, false),
        (0, true),
        (100, true),
        (101, false),
    ] {
        assert_eq!(due(deadline, 100), want, "{deadline}");
    }
}

#[test]
fn a_batch_is_bounded_by_keys_and_by_bytes() {
    let key = |n| Bytes::from(vec![b'k'; n]);
    let mut batch = Batch::new(2);
    assert!(batch.fits(&key(1)));
    batch.push(&key(1));
    batch.push(&key(1));
    assert!(!batch.fits(&key(1)), "two keys at most");

    let mut batch = Batch::new(4096);
    batch.push(&key(ENTRY_BYTES - 1));
    assert!(batch.fits(&key(1)));
    assert!(!batch.fits(&key(2)));
    batch.clear();
    // larger than the bound: alone in its entry, not skipped for ever
    assert!(batch.fits(&key(ENTRY_BYTES + 1)));
    batch.push(&key(ENTRY_BYTES + 1));
    assert!(!batch.fits(&key(1)));
}

/// the entry made from a batch stays in the log, so a kept key must not hold the scan reply it was
/// cut from, which is a view into the connection's read buffer
#[test]
fn a_kept_key_does_not_hold_the_scan_reply() {
    let reply = Bytes::from(vec![b'k'; 16 * 1024]);
    let mut batch = Batch::new(1);
    batch.push(&reply.slice(100..105));
    assert_eq!(batch.keys, ["kkkkk"]);
    let buffer = reply.as_ptr_range();
    assert!(!buffer.contains(&batch.keys[0].as_ptr()));
}

#[test]
fn repeated_failures_are_warned_about_once() {
    let mut failures = Failures::default();
    for _ in 0..2 {
        let warned: Vec<_> = (0..2 * FAILED_PASSES).map(|_| failures.failed()).collect();
        assert_eq!(warned.iter().filter(|&&warned| warned).count(), 1);
        assert!(warned[FAILED_PASSES as usize - 1]);
        assert!(failures.completed(), "it works again");
        assert!(!failures.completed(), "said once");
    }
    assert!(!failures.failed());
    assert!(!failures.completed(), "a single failure is not news");
}

/// every expired key of the client databases is proposed once per pass, in bounded entries, the next
/// one only after the last was answered; live keys and db 16 are left alone, and the connection
/// carries nothing but reads
#[tokio::test]
async fn expired_keys_are_proposed_in_bounded_entries_one_at_a_time() {
    let mut first = keys("old", 600, 1);
    first.extend(keys("forever", 5, -1));
    first.extend(keys("later", 5, i64::MAX));
    let backend = Backend::new([
        (0, first),
        (2, keys("plain", 300, -1)),
        (15, keys("last", 3, 0)),
        (16, keys("state", 3, 1)),
    ]);
    let mut h = harness(&backend, "reap_interval_ms = 60000\nreap_batch = 100").await;
    let mut proposed = BTreeSet::new();
    let mut sizes = Vec::new();
    while proposed.len() < 603 {
        let (db, keys, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
        sizes.push(keys.len());
        for key in keys {
            assert!(proposed.insert((db, key)), "proposed twice");
        }
        h.idle(true, Duration::from_millis(30)).await;
        ok(reply);
    }
    assert!(sizes.iter().all(|&n| n <= 100), "{sizes:?}");
    let want = (0..600)
        .map(|i| (0, Bytes::from(format!("old{i}"))))
        .chain((0..3).map(|i| (15, Bytes::from(format!("last{i}")))))
        .collect();
    assert_eq!(proposed, want);
    h.idle(true, Duration::from_millis(50)).await;

    let commands = backend.commands.lock().unwrap();
    assert_eq!(commands[0].1, "CLIENT IMPORT-SOURCE ON");
    let selected: BTreeSet<_> = commands
        .iter()
        .filter_map(|(_, line)| line.strip_prefix("SELECT "))
        .collect();
    assert_eq!(
        selected,
        BTreeSet::from(["0", "15"]),
        "db 2 has no deadline"
    );
    let rest: BTreeSet<_> = commands[1..]
        .iter()
        .filter_map(|(_, line)| line.split(' ').next())
        .collect();
    assert_eq!(
        rest,
        BTreeSet::from(["INFO", "PEXPIRETIME", "SCAN", "SELECT"])
    );
}

/// a large keyspace without expired keys: SCAN steps of STEP_KEYS at least STEP_PAUSE apart, no
/// proposal; without any deadline not even a SCAN
#[tokio::test]
async fn a_scan_that_finds_nothing_is_paced_and_proposes_nothing() {
    let backend = Backend::new([(0, keys("later", 2000, i64::MAX))]);
    let mut h = harness(&backend, "reap_interval_ms = 60000").await;
    let steps = 2000_usize.div_ceil(STEP_KEYS as usize);
    h.sent(&backend, "SCAN", steps).await;
    h.idle(true, Duration::from_millis(100)).await;
    let scans = backend.sent("SCAN");
    assert_eq!(scans.len(), steps);
    let pause = Duration::from_millis(5);
    assert!(scans.windows(2).all(|pair| pair[1] - pair[0] >= pause));

    let backend = Backend::new([(0, keys("plain", 5000, -1))]);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    // the first pass is over
    h.sent(&backend, "INFO", 2).await;
    assert!(backend.sent("SCAN").is_empty());
}

/// a node whose turn it is not reads nothing from its backend, and scans once it is
#[tokio::test]
async fn a_node_scans_only_in_its_turn() {
    let backend = Backend::new([(0, keys("old", 1, 1))]);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    h.idle(false, Duration::from_millis(200)).await;
    assert_eq!(backend.connections.load(Ordering::Relaxed), 0);
    let (db, keys, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!((db, keys), (0, vec![Bytes::from_static(b"old0")]));
}

/// a refusal ends the pass and the next one proposes again
#[tokio::test]
async fn a_refused_proposal_is_tried_again_in_the_next_pass() {
    let backend = Backend::new([(0, keys("old", 1, 1))]);
    let interval_ms = 50;
    let mut h = harness(&backend, &format!("reap_interval_ms = {interval_ms}")).await;
    let (db, keys, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
    // the first pass can already be overdue when the node refuses the proposal.
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(interval_ms)).await;
    let refused = Instant::now();
    reply.send(Bytes::from_static(crate::api::FENCED)).unwrap();
    let (retry_db, retry_keys, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(retry_keys, [Bytes::from_static(b"old0")]);
    assert_eq!((retry_db, retry_keys), (db, keys));
    assert_eq!(h.failed_passes, 1, "refusal ends the pass");
    assert!(refused.elapsed() >= STEP_PAUSE, "no hot loop");
}

/// a broken scan connection, and one the store took back for a recovery, are replaced by a new one
/// from the store
#[tokio::test]
async fn a_lost_connection_is_leased_again() {
    let backend = Backend::new([(0, keys("old", 1, 1))]);
    backend.drop_scan.store(true, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    let (_, _, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(backend.connections.load(Ordering::Relaxed), 2);
    let lease = h.leases.lock().unwrap().last().unwrap().clone();
    lease.revoke().await;
    assert!(
        lease.reader.lock().await.is_none(),
        "closed, not only flagged"
    );
    ok(reply);
    timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(backend.connections.load(Ordering::Relaxed), 3);
}

/// passes that all end after one step still cover every database: each goes on where the last one
/// ended, with the keys that one had found, and the pass after a completed one starts over
#[tokio::test]
async fn an_interrupted_pass_goes_on_where_it_ended() {
    let mut first = keys("a-old", 1, 1);
    first.extend(keys("later", 1200, i64::MAX));
    let backend = Backend::new([(0, first), (5, keys("last", 1, 1))]);
    backend.scans_per_connection.store(1, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    let mut proposed = Vec::new();
    for _ in 0..3 {
        let (db, keys, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
        proposed.push((db, keys));
        ok(reply);
    }
    let old = (0, vec![Bytes::from_static(b"a-old0")]);
    let last = (5, vec![Bytes::from_static(b"last0")]);
    assert_eq!(proposed, [old.clone(), last, old]);

    let commands = backend.commands.lock().unwrap();
    let mut steps = steps(&commands);
    // the step that found its connection closed is asked again
    steps.dedup();
    let pass = ["0", "256", "512", "768", "1024"].map(|cursor| ("0", cursor));
    assert_eq!(steps[..5], pass);
    assert_eq!(steps[5..7], [("5", "0"), ("0", "0")]);
}

/// more interrupted passes than FAILED_PASSES, each one step further, still reach the last database
#[tokio::test]
async fn a_scan_that_advances_is_never_started_over() {
    let backend = Backend::new([(0, keys("later", 2000, i64::MAX)), (5, keys("last", 1, 1))]);
    backend.scans_per_connection.store(1, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    let (db, keys, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!((db, keys), (5, vec![Bytes::from_static(b"last0")]));
    assert!(h.failed_passes > FAILED_PASSES, "{}", h.failed_passes);
}

/// passes that fail before their first step say nothing about it, however many they are
#[tokio::test]
async fn a_backend_that_is_down_keeps_the_position() {
    let backend = Backend::new([(0, keys("later", 700, i64::MAX)), (5, keys("last", 1, 1))]);
    backend.scans_per_connection.store(1, Ordering::Relaxed);
    let refused = 2 * FAILED_PASSES;
    backend.refused.store(refused as usize, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    let (db, _, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(db, 5);
    assert!(h.failed_passes > refused, "{}", h.failed_passes);
    let commands = backend.commands.lock().unwrap();
    let mut steps = steps(&commands);
    steps.dedup();
    assert_eq!(steps, [("0", "0"), ("0", "256"), ("0", "512"), ("5", "0")]);
}

/// a step abandoned because the store took the connection back did not fail
#[tokio::test]
async fn a_revoked_connection_keeps_the_position() {
    let backend = Backend::new([(0, keys("later", 1, i64::MAX)), (5, keys("last", 1, 1))]);
    backend.silent_db.store(5 + 1, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    let revoked = FAILED_PASSES as usize + 1;
    for silent in 1..=revoked {
        h.sent(&backend, "SCAN", 1 + silent).await;
        if silent == revoked {
            backend.silent_db.store(0, Ordering::Relaxed);
        }
        let lease = h.leases.lock().unwrap().last().unwrap().clone();
        lease.revoke().await;
    }
    let (db, _, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(db, 5);
    let commands = backend.commands.lock().unwrap();
    let mut steps = steps(&commands);
    steps.dedup();
    assert_eq!(steps, [("0", "0"), ("5", "0")]);
}

/// a step that fails every time does not stop the reaper there: after FAILED_PASSES failures in a row
/// the next pass starts over, so the databases before it are reaped again
#[tokio::test]
async fn a_step_that_always_fails_does_not_stop_the_databases_before_it() {
    let backend = Backend::new([(0, keys("old", 1, 1)), (5, keys("stuck", 1, 1))]);
    backend.broken_db.store(5 + 1, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    let (db, _, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(db, 0);
    ok(reply);
    // this backend deletes nothing, so db 0 is proposed again once the pass starts over
    let (db, keys, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!((db, keys), (0, vec![Bytes::from_static(b"old0")]));
    assert_eq!(h.failed_passes, FAILED_PASSES);
}

/// a step that stays broken is tried FAILED_PASSES times each time the scan reaches it, also behind a
/// database that takes more passes than that, and the scan goes on from it once it works
#[tokio::test]
async fn a_broken_step_is_reached_again_until_it_works() {
    let mut long = keys("later", 1500, i64::MAX);
    long.extend(keys("old", 1, 1));
    let backend = Backend::new([(0, long), (5, keys("stuck", 1, 1))]);
    backend.scans_per_connection.store(1, Ordering::Relaxed);
    backend.broken_db.store(5 + 1, Ordering::Relaxed);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    for reached in 0..3 {
        let (db, _, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
        assert_eq!(db, 0);
        let commands = backend.commands.lock().unwrap();
        let tried = steps(&commands)
            .into_iter()
            .filter(|&step| step == ("5", "0"));
        assert_eq!(tried.count(), reached * FAILED_PASSES as usize);
        if reached == 2 {
            backend.broken_db.store(0, Ordering::Relaxed);
        }
        ok(reply);
    }
    let (db, keys, _) = timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!((db, keys), (5, vec![Bytes::from_static(b"stuck0")]));
}

/// the node hears how many passes in a row failed, and none once a pass completed. a pass without
/// the turn changes nothing
#[tokio::test]
async fn failed_passes_are_reported_until_one_completes() {
    let backend = Backend::new([(0, keys("old", 1, 1))]);
    let mut h = harness(&backend, "reap_interval_ms = 20").await;
    for failed in 0..3 {
        let (_, _, reply) = timeout(WAIT, h.proposal(true)).await.unwrap();
        assert_eq!(h.failed_passes, failed);
        reply.send(Bytes::from_static(crate::api::FENCED)).unwrap();
    }
    h.idle(false, Duration::from_millis(100)).await;
    assert_eq!(h.failed_passes, 3);
    // the kept key, and the same key found again: this backend deletes nothing
    for _ in 0..2 {
        ok(timeout(WAIT, h.proposal(true)).await.unwrap().2);
    }
    timeout(WAIT, h.proposal(true)).await.unwrap();
    assert_eq!(h.failed_passes, 0);
}
