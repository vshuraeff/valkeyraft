//! a node that gets SIGTERM ends on its own, in its time, and with exit code 0 only when no
//! write is lost that a client saw as done

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use valkeyraft_check::{
    check,
    client::{CallError, Mode},
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT, Turn, docker},
    converge,
    history::Recorder,
    workload,
};

use super::admin::{metric, start_node, wait_word};
use super::{QUIESCE, assert_converged, drivers, finals, join, report, start, until_stopped};

const STOPS: usize = 20;
/// "at once", on a busy host
const AT_ONCE: Duration = Duration::from_secs(1);
/// of a scenario that has to wait for a limit
const SHORT: Duration = Duration::from_secs(4);
/// planned stops whose effect on the others is measured
const LEAVES: usize = 9;
/// writes that each node has to answer between two stops, so that each stop comes into a load
const LOAD: usize = 5;
/// a writer waits this long after each write, so that a restart has a small log to read
const PAUSE: Duration = Duration::from_millis(5);

/// the end of a node: its exit code, the time it took and its last line
struct Stop {
    code: Option<i32>,
    took: Duration,
    line: String,
}

impl Stop {
    fn has(&self, fields: &[&str]) {
        for field in fields {
            assert!(self.line.contains(field), "no {field}: {}", self.line);
        }
    }

    fn is_clean(&self, clients_cut: usize) {
        let cut = format!("clients_cut={clients_cut} ");
        self.has(&[
            "forced=false",
            "state=\"exit\"",
            &cut,
            "open_slots=[]",
            "batch_in_hand=false",
        ]);
        assert_eq!(self.code, Some(0));
    }
}

async fn stop(cluster: &mut Cluster, node: usize, limit: Duration) -> Stop {
    let from = cluster.log_len(node);
    let began = Instant::now();
    cluster.terminate(node).expect("SIGTERM");
    ended(cluster, node, from, began, limit).await
}

async fn ended(
    cluster: &mut Cluster,
    node: usize,
    from: usize,
    began: Instant,
    limit: Duration,
) -> Stop {
    let left = limit.saturating_sub(began.elapsed());
    let status = cluster.wait_exit(node, left).await;
    let took = began.elapsed();
    let status = status.unwrap_or_else(|error| panic!("{error}\n{}", cluster.log_tail(node)));
    let log = cluster.log(node);
    let line = log[from..]
        .lines()
        .find(|line| line.contains("event=\"stopped\""));
    let line = line.unwrap_or_else(|| panic!("{}", cluster.log_tail(node)));
    println!("node {node} ended after {took:?} with {status}: {line}");
    Stop {
        code: status.code(),
        took,
        line: line.into(),
    }
}

/// two clients that a stop has to cut: one is idle in MULTI, and one does not read a large reply
struct Burden(#[allow(dead_code)] [TcpStream; 2]);

impl Burden {
    async fn on(cluster: &Cluster, node: usize) -> Burden {
        let ask = async |line: &str, reply: &[u8]| {
            let mut stream = TcpStream::connect(cluster.addr(node)).await?;
            stream.write_all(line.as_bytes()).await?;
            let mut start = vec![0; reply.len()];
            stream.read_exact(&mut start).await?;
            assert_eq!(start, reply, "{line}");
            std::io::Result::Ok(stream)
        };
        let both = async {
            [
                ask("MULTI\r\n", b"+OK\r\n").await.expect("MULTI"),
                ask("MGET large large large large\r\n", b"*4\r\n")
                    .await
                    .expect("MGET"),
            ]
        };
        Burden(timeout(QUIESCE, both).await.expect("replies"))
    }
}

pub(super) type Counts = Arc<[AtomicUsize; NODES]>;

/// one client of each node that sets a key of its own again and again; the keys that it saw written, and
/// how many they are so far
pub(super) fn writers(
    cluster: &Cluster,
    mode: Mode,
    done: &Arc<AtomicBool>,
    counts: &Counts,
) -> Vec<JoinHandle<Vec<String>>> {
    let writer = |node| {
        let (done, counts) = (done.clone(), counts.clone());
        let mut client = cluster.client(node).with_mode(mode);
        tokio::spawn(async move {
            let mut written = Vec::new();
            for n in 0.. {
                if done.load(Ordering::Relaxed) {
                    break;
                }
                let key = format!("drain:{mode}:{node}:{n}");
                if client
                    .query(redis::cmd("SET").arg(&key).arg(n))
                    .await
                    .is_ok()
                {
                    written.push(key);
                    counts[node].store(written.len(), Ordering::Relaxed);
                }
                sleep(PAUSE).await;
            }
            written
        })
    };
    (0..NODES).map(writer).collect()
}

/// waits until each node has answered enough writes from here on
pub(super) async fn under_load(counts: &Counts) {
    let before = counts.each_ref().map(|count| count.load(Ordering::Relaxed));
    let all = async {
        for (count, before) in counts.iter().zip(before) {
            while count.load(Ordering::Relaxed) < before + LOAD {
                sleep(PAUSE).await;
            }
        }
    };
    timeout(QUIESCE, all)
        .await
        .expect("each node answers writes");
}

/// ends the writers, and looks on each node for every key that they saw written
pub(super) async fn none_lost(cluster: &Cluster, writers: Vec<JoinHandle<Vec<String>>>) {
    let mut written = Vec::new();
    for (writer, node) in writers.into_iter().zip((0..NODES).cycle()) {
        let list = writer.await.expect("writer");
        println!("{} writes were done on node {node}", list.len());
        written.extend(list);
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    for node in 0..NODES {
        let mut client = cluster.client(node);
        client.sync().await.expect("RING SYNC");
        for keys in written.chunks(1000) {
            let mut mget = redis::cmd("MGET");
            let found: Vec<Option<u64>> = client.query_as(mget.arg(keys)).await.expect("MGET");
            let lost = keys.iter().zip(found).filter(|(_, found)| found.is_none());
            let lost: Vec<_> = lost.map(|(key, _)| key).collect();
            assert!(lost.is_empty(), "node {node} lost {lost:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn peer_tls_keeps_quorum_writes_across_a_crash_link_resets_and_a_stop() {
    let mut cluster = start(ClusterOpts {
        peer_tls: true,
        debug_faults: true,
        ..ClusterOpts::default()
    })
    .await;
    super::assert_peer_tls(&cluster).await;
    let done = Arc::new(AtomicBool::new(false));
    let counts = Counts::default();
    let tasks = writers(&cluster, Mode::Quorum, &done, &counts);
    under_load(&counts).await;
    // restart sends sigkill to a running node
    cluster.restart(0).await.unwrap();
    under_load(&counts).await;
    let mut client = cluster.client(1);
    for peer in [0, 2] {
        client.isolate(peer).await.unwrap();
    }
    client.heal(None).await.unwrap();
    under_load(&counts).await;
    let stopped = stop(&mut cluster, 2, READY_TIMEOUT).await;
    assert_eq!(stopped.code, Some(0), "{}", stopped.line);
    cluster.restart(2).await.unwrap();
    under_load(&counts).await;
    done.store(true, Ordering::Relaxed);
    none_lost(&cluster, tasks).await;
    assert_converged(&cluster).await;
}

pub(super) fn hash(path: &std::path::Path) -> String {
    let digest = std::process::Command::new("openssl")
        .args(["dgst", "-sha256"])
        .arg(path)
        .output()
        .unwrap();
    assert!(digest.status.success());
    String::from_utf8(digest.stdout)
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn peer_tls_rotation_keeps_links_and_acknowledged_writes() {
    use super::rollout::wait_rollout;
    use std::{fs, path::Path};

    fn replace(from: &Path, to: &Path) {
        let stage = to.with_extension("stage");
        fs::copy(from, &stage).unwrap();
        fs::rename(stage, to).unwrap();
    }

    async fn wait(
        cluster: &Cluster,
        node: usize,
        ca: &str,
        cert: &str,
        since: bool,
        pending: bool,
    ) {
        let started = Instant::now();
        loop {
            let (_, body) = cluster.admin(node, "/status").await.unwrap();
            let value = metric(cluster, node, "tls_reload_pending").await.unwrap();
            if body.contains(&format!("\"ca_sha256\":\"{ca}\""))
                && body.contains(&format!("\"cert_sha256\":\"{cert}\""))
                && body.contains(&format!("\"ca_since_start\":{since}"))
                && value == f64::from(u8::from(pending))
                && body.matches("\"link_up\":true").count() == NODES - 1
            {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "node {node} expected {ca} {cert} {since} pending={pending}, got {value} {body}\n{}",
                cluster.log_tail(node)
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    let mut cluster = start(ClusterOpts {
        peer_tls: true,
        debug_faults: true,
        fast_tls_reload: true,
        ..ClusterOpts::default()
    })
    .await;
    let keys = cluster.dir().join("certs");
    let new = cluster.dir().join("new");
    valkeyraft_check::cluster::make_trial_certs("stand", &new).unwrap();
    let combined = keys.join("both.pem");
    let old = keys.join("ca.pem");
    let next = new.join("ca.pem");
    fs::write(
        &combined,
        [fs::read(&old).unwrap(), fs::read(&next).unwrap()].concat(),
    )
    .unwrap();
    let ca = |i: usize| keys.join(format!("node-{i}.ca"));
    let cert = |i: usize| new.join(format!("node-{i}.pem"));
    let install = |i: usize, from: usize| {
        replace(
            &new.join(format!("node-{from}.key")),
            &keys.join(format!("node-{i}.key")),
        );
        replace(&cert(from), &keys.join(format!("node-{i}.pem")));
    };
    let original = hash(&keys.join("node-0.pem"));
    for ext in ["pem", "key"] {
        fs::copy(
            keys.join(format!("node-1.{ext}")),
            keys.join(format!("saved.{ext}")),
        )
        .unwrap();
    }
    let both = hash(&combined);
    let final_ca = hash(&next);
    let hashes: Vec<_> = (0..NODES).map(|i| hash(&cert(i))).collect();
    cluster.settled(0..NODES).await.unwrap();
    for i in 0..NODES {
        wait_rollout(&cluster, i, "", "yes").await;
    }
    let offsets: Vec<_> = (0..NODES).map(|i| cluster.log_len(i)).collect();
    let done = Arc::new(AtomicBool::new(false));
    let counts = Counts::default();
    let tasks = writers(&cluster, Mode::Quorum, &done, &counts);
    under_load(&counts).await;
    wait(&cluster, 0, &hash(&old), &original, true, false).await;

    fs::write(ca(0), b"-----BEGIN CERTIFICATE-----\n").unwrap();
    wait(&cluster, 0, &hash(&old), &original, true, true).await;
    replace(&old, &ca(0));
    wait(&cluster, 0, &hash(&old), &original, true, false).await;
    // the new ca alone cannot verify the active certificate. keep the old trust.
    let failures = metric(&cluster, 0, "tls_reload_failures_total")
        .await
        .unwrap();
    replace(&next, &ca(0));
    let until = Instant::now() + SHORT;
    while metric(&cluster, 0, "tls_reload_failures_total")
        .await
        .unwrap()
        == failures
    {
        assert!(Instant::now() < until);
        sleep(PAUSE).await;
    }
    assert_eq!(metric(&cluster, 0, "tls_reload_pending").await, Some(1.0));
    under_load(&counts).await;
    replace(&combined, &ca(0));
    wait(&cluster, 0, &both, &original, false, false).await;

    install(0, 1);
    wait(&cluster, 0, &both, &original, false, true).await;
    under_load(&counts).await;
    install(0, 0);
    // neither peer trusts the new certificate yet.
    let until = Instant::now() + SHORT;
    while !cluster.log(0).contains("certificate check failed") {
        assert!(Instant::now() < until, "{}", cluster.log_tail(0));
        sleep(PAUSE).await;
    }
    wait(&cluster, 0, &both, &original, false, true).await;
    for i in 1..NODES {
        replace(&combined, &ca(i));
    }
    wait(&cluster, 0, &both, &hashes[0], false, false).await;

    // no other certificate passes against the new ca yet.
    replace(&next, &ca(0));
    wait(&cluster, 0, &both, &hashes[0], false, true).await;
    under_load(&counts).await;
    for i in 1..NODES {
        install(i, i);
        replace(&next, &ca(i));
    }
    for (i, hash) in hashes.iter().enumerate() {
        wait(&cluster, i, &final_ca, hash, false, false).await;
        let log = cluster.log(i);
        let changes = &log[offsets[i]..];
        assert!(
            !changes.contains("peer_down") && !changes.contains("peer_up"),
            "{changes}"
        );
    }
    under_load(&counts).await;

    // start with b, admit a on a fresh link, then return to b without ending that link.
    wait_rollout(&cluster, 2, "", "yes").await;
    cluster.restart(0).await.unwrap();
    wait(&cluster, 0, &final_ca, &hashes[0], true, false).await;
    for (i, hash) in hashes.iter().enumerate() {
        replace(&combined, &ca(i));
        wait(&cluster, i, &both, hash, false, false).await;
    }
    for ext in ["key", "pem"] {
        replace(
            &keys.join(format!("saved.{ext}")),
            &keys.join(format!("node-1.{ext}")),
        );
    }
    wait(
        &cluster,
        1,
        &both,
        &hash(&keys.join("saved.pem")),
        false,
        false,
    )
    .await;
    let mut client = cluster.client(0);
    client.isolate(1).await.unwrap();
    client.heal(None).await.unwrap();
    wait_rollout(&cluster, 0, "", "yes").await;
    let offset = cluster.log_len(0);
    install(1, 1);
    wait(&cluster, 1, &both, &hashes[1], false, false).await;
    for (i, hash) in hashes.iter().enumerate() {
        replace(&next, &ca(i));
        wait(&cluster, i, &final_ca, hash, false, false).await;
    }
    assert!(!cluster.log(0)[offset..].contains("peer_down"));

    for (i, hash) in hashes.iter().enumerate() {
        wait_rollout(&cluster, (i + 1) % NODES, "", "yes").await;
        assert_eq!(stop(&mut cluster, i, READY_TIMEOUT).await.code, Some(0));
        cluster.restart(i).await.unwrap();
        wait(&cluster, i, &final_ca, hash, true, false).await;
        under_load(&counts).await;
    }
    done.store(true, Ordering::Relaxed);
    none_lost(&cluster, tasks).await;
    assert_converged(&cluster).await;

    // Unchanged files after a restart. The first check must still notice an absent peer.
    cluster.kill(2);
    cluster.restart(0).await.unwrap();
    let until = Instant::now() + SHORT;
    while metric(&cluster, 0, "tls_reload_failures_total").await == Some(0.0) {
        assert!(Instant::now() < until, "{}", cluster.log_tail(0));
        sleep(PAUSE).await;
    }
    assert_eq!(metric(&cluster, 0, "tls_reload_pending").await, Some(1.0));
    cluster.restart(2).await.unwrap();
    wait(&cluster, 0, &final_ca, &hashes[0], true, false).await;
    assert_converged(&cluster).await;
}

/// 20 stops, node by node. nothing that a client saw as done is lost, whichever node it was on, and each
/// backend goes on from its marker
async fn stops_under_load(mode: Mode) {
    let opts = ClusterOpts::default();
    let limit = Duration::from_millis(opts.drain_timeout_ms);
    let mut cluster = start(opts).await;
    let large = vec![b'x'; 8 << 20];
    let set = cluster
        .client(0)
        .query(redis::cmd("SET").arg("large").arg(large))
        .await;
    set.expect("SET large");
    cluster.quiesce(QUIESCE).await.expect("quiesce");

    let done = Arc::new(AtomicBool::new(false));
    let rec = Arc::new(Recorder::default());
    let counts = Counts::default();
    let writers = writers(&cluster, mode, &done, &counts);
    let until = Instant::now() + Duration::from_secs(600);
    let counting = drivers(&cluster, &rec, 1, 0, mode, until, |_| {
        until_stopped(&done, workload::incr("drain:c"))
    });
    let mut burdens = Vec::new();
    for node in 0..NODES {
        burdens.push(Burden::on(&cluster, node).await);
    }
    for round in 0..STOPS {
        let node = round % NODES;
        under_load(&counts).await;
        let from = cluster.log_len(node);
        let began = Instant::now();
        cluster.terminate(node).expect("SIGTERM");
        // the clients of the burden hold it in S2 for a quarter of the time
        sleep(Duration::from_millis(100)).await;
        let ready = cluster.admin(node, "/readyz").await.expect("/readyz");
        assert_eq!(ready, (503, "draining".into()));
        let stop = ended(&mut cluster, node, from, began, limit).await;
        stop.is_clean(2);

        let mut get = redis::cmd("GET");
        let marker: Option<String> = cluster
            .backend(node)
            // its state has a database of its own
            .with_db(16)
            .query_as(get.arg(converge::MARKER))
            .await
            .expect("marker");
        let marker = marker.expect("a marker");
        assert_ne!(marker, "pending", "round {round}");
        cluster.start_node(node).expect("start");
        cluster
            .wait_ready(node, READY_TIMEOUT)
            .await
            .expect("ready");
        let log = &cluster.log(node)[from..];
        assert!(!log.contains("backend_rebuild"), "{log}");
        assert!(log.contains("resuming at the backend marker"), "{log}");
        burdens[node] = Burden::on(&cluster, node).await;
    }
    done.store(true, Ordering::Relaxed);
    join(counting).await;
    drop(burdens);
    none_lost(&cluster, writers).await;
    let counters: Vec<i64> = finals(&cluster, redis::cmd("GET").arg("drain:c")).await;
    report("drain", check::counter(&rec.ops(), "drain:c", &counters));
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops4_stops_lose_nothing_async() {
    stops_under_load(Mode::Async).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops4_stops_lose_nothing_quorum() {
    stops_under_load(Mode::Quorum).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops4_stops_lose_nothing_full() {
    stops_under_load(Mode::Full).await;
}

/// r6: a node that stops says so, and the others go on without suspect_ms: the longest time without a finished
/// write on them is well below it in each stop, and below half of it in most. a slow sync of a disk is in that
/// time too
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops6_a_planned_stop_holds_up_nobody() {
    stops_hold_up_nobody(LEAVES, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn peer_tls_ops6_a_planned_stop_holds_up_nobody() {
    stops_hold_up_nobody(NODES, true).await;
}

async fn stops_hold_up_nobody(stops: usize, peer_tls: bool) {
    // on macOS a published port of docker holds a request to a backend back for 200 ms and more now and then,
    // beside other scenarios. it is not the node: docs/E2E.md, Turn::Alone
    let opts = ClusterOpts {
        turn: Turn::Alone,
        peer_tls,
        ..ClusterOpts::default()
    };
    let limit = Duration::from_millis(opts.drain_timeout_ms);
    let suspect = Duration::from_millis(opts.suspect_ms);
    let mut cluster = start(opts).await;
    if peer_tls {
        super::assert_peer_tls(&cluster).await;
    }
    let done = Arc::new(AtomicBool::new(false));
    let counts = Counts::default();
    let writers = writers(&cluster, Mode::Quorum, &done, &counts);
    let mut longest = Vec::new();
    for round in 0..stops {
        let node = round % NODES;
        under_load(&counts).await;
        let ended = Arc::new(AtomicBool::new(false));
        let watch = |other: usize| {
            let (counts, ended) = (counts.clone(), ended.clone());
            tokio::spawn(async move {
                let count = || counts[other].load(Ordering::Relaxed);
                let (mut seen, mut at, mut longest) = (count(), Instant::now(), Duration::ZERO);
                while !ended.load(Ordering::Relaxed) {
                    sleep(Duration::from_millis(1)).await;
                    longest = longest.max(at.elapsed());
                    if count() != seen {
                        (seen, at) = (count(), Instant::now());
                    }
                }
                longest
            })
        };
        let watched = [1, 2].map(|next| watch((node + next) % NODES));
        stop(&mut cluster, node, limit).await.is_clean(0);
        sleep(2 * suspect).await;
        ended.store(true, Ordering::Relaxed);
        let mut worst = Duration::ZERO;
        for other in watched {
            worst = worst.max(other.await.expect("watch"));
        }
        println!("stop of node {node}: {worst:?} without a finished write on another node");
        longest.push(worst);
        cluster.start_node(node).expect("start");
        let ready = cluster.wait_ready(node, READY_TIMEOUT).await;
        ready.expect("ready");
    }
    done.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await.expect("writer");
    }
    longest.sort();
    println!("the longest of each stop, in order: {longest:?}");
    assert!(longest[stops - 1] < suspect * 4 / 5, "{longest:?}");
    assert!(longest[stops / 2] < suspect / 2, "{longest:?}");
    assert_converged(&cluster).await;
}

/// the store cannot end the batch in hand, so the stop ends without it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops4_a_paused_backend_forces_the_stop() {
    let mut cluster = start(ClusterOpts {
        private_backends: &[0],
        drain_timeout_ms: SHORT.as_millis() as u64,
        ..ClusterOpts::default()
    })
    .await;
    let container = cluster.backend_container(0).to_owned();
    docker(&["pause", &container]).expect("pause");
    let mut writer = cluster.client(1);
    let wrote = writer.query(redis::cmd("SET").arg("k").arg("v")).await;
    wrote.expect("the others are a majority");
    // it is delivered to node 0
    let began = Instant::now();
    while metric(&cluster, 0, "apply_queue_slots").await == Some(0.0) {
        assert!(began.elapsed() < READY_TIMEOUT);
        sleep(Duration::from_millis(5)).await;
    }
    let stop = stop(&mut cluster, 0, SHORT + AT_ONCE).await;
    assert_eq!(stop.code, Some(3));
    stop.has(&[
        "forced=true",
        "state=\"store_stop\"",
        "open_slots=[]",
        "batch_in_hand=true",
    ]);
    docker(&["unpause", &container]).expect("unpause");
    cluster.start_node(0).expect("start");
    cluster.wait_ready(0, READY_TIMEOUT).await.expect("ready");
    assert_converged(&cluster).await;
}

/// a write that only this node knows cannot be settled without the others. without one, nothing holds the
/// stop, also in a node that never got ready
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops4_only_an_open_slot_holds_a_node_without_a_quorum() {
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        reap_interval_ms: 0,
        drain_timeout_ms: SHORT.as_millis() as u64,
        ..ClusterOpts::default()
    })
    .await;
    let mut control = cluster.client(0);
    let mut writer = cluster.client(0).with_mode(Mode::Async);
    assert!(writer.ping().await);
    for peer in [1, 2] {
        control.isolate(peer).await.expect("isolate");
    }
    // inside the lease
    let wrote = writer.query(redis::cmd("SET").arg("k").arg("v")).await;
    wrote.expect("the early +OK");
    let open = stop(&mut cluster, 0, SHORT + AT_ONCE).await;
    assert_eq!(open.code, Some(3));
    assert!(open.took >= SHORT * 3 / 4, "{:?}", open.took);
    open.has(&["forced=true", "state=\"settling\"", "batch_in_hand=false"]);
    let slots = open.line.split_once("open_slots=[").expect("slots").1;
    let slot = slots.split_once(']').expect("slots").0;
    assert!(slot.parse::<u64>().is_ok(), "one slot: {}", open.line);
    cluster.restart(0).await.expect("restart");
    assert_converged(&cluster).await;

    let mut control = cluster.client(0);
    for peer in [1, 2] {
        control.isolate(peer).await.expect("isolate");
    }
    wait_word(&cluster, 0, "no_quorum").await;
    let settled = stop(&mut cluster, 0, SHORT).await;
    settled.is_clean(0);
    assert!(settled.took < AT_ONCE, "{:?}", settled.took);

    // alone after a start it answers LOADING
    for peer in [1, 2] {
        stop(&mut cluster, peer, SHORT).await.is_clean(0);
    }
    start_node(&mut cluster, 0).await;
    wait_word(&cluster, 0, "no_quorum").await;
    let refused = cluster
        .client(0)
        .query(redis::cmd("SET").arg("k").arg("v"))
        .await;
    assert!(
        matches!(&refused, Err(CallError::Failed(text)) if text.starts_with("LOADING")),
        "{refused:?}"
    );
    let loading = stop(&mut cluster, 0, SHORT).await;
    loading.is_clean(0);
    assert!(loading.took < AT_ONCE, "{:?}", loading.took);
    let restarted = Instant::now();
    for node in 0..NODES {
        cluster.start_node(node).expect("start");
    }
    for node in 0..NODES {
        cluster
            .wait_ready(node, READY_TIMEOUT)
            .await
            .expect("ready");
        wait_word(&cluster, node, "ready").await;
    }
    println!(
        "full restart to all nodes ready in {:?}",
        restarted.elapsed()
    );
    assert_converged(&cluster).await;
    println!("full restart to convergence in {:?}", restarted.elapsed());
}
