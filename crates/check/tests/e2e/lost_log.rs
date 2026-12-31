//! decisions A9: a verified backend that a node may not resume is flushed only
//! once the node holds the decided log through its marker and the log agrees with the marker. until
//! then the node answers LOADING and the backend, perhaps the last copy of the data, is left alone.

use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

use redis::Value;
use tokio::time::sleep;
use valkeyraft_check::{
    client::{CallError, Mode},
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT},
    converge::{self, Backend},
};

use super::{
    QUIESCE,
    admin::wait_word,
    assert_converged,
    persist::{flagged, info_field},
    pubsub::{F, Raw, subscribe},
    rollout::{field, number, status},
    start,
};

pub(super) const VICTIM: usize = 0;
const PEERS: [usize; 2] = [1, 2];
pub(super) const LOADING: &str = "LOADING ValkeyRaft is catching up";
/// part of both "not ready: peer quorum reached" and "ready: admitting clients": a node that gave up
/// its backend may print only the second
const JOINED: &str = "ready: ";
/// how long the waiting nodes are observed once they have said why they wait: longer than a lease,
/// the retry of a peer link and the sync of learned records, and four checks of the backend
const OBSERVE: Duration = Duration::from_secs(2);

async fn cluster() -> Cluster {
    start(ClusterOpts {
        log_filter: Some("info".into()),
        ..ClusterOpts::default()
    })
    .await
}

/// `writes` entries through all nodes, applied everywhere
async fn fill(cluster: &Cluster, writes: usize) {
    const CLIENTS: usize = 4 * NODES;
    let writers: Vec<_> = (0..CLIENTS)
        .map(|first| {
            let mut client = cluster.client(first % NODES);
            tokio::spawn(async move {
                for n in (first..writes).step_by(CLIENTS) {
                    let mut cmd = redis::cmd("SET");
                    cmd.arg(format!("lost:{n}")).arg(n);
                    assert_eq!(client.query(&cmd).await, Ok(Value::Okay));
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.expect("writer");
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
}

/// R17 can pass hundreds of slots in a few writes. To keep the marker inside the A15
/// reservations after the cut, write the same keys in two rounds through all three nodes.
async fn fill_short(cluster: &Cluster, keys: usize) {
    if cluster.opts.give_way.is_empty() {
        return fill(cluster, keys).await;
    }
    for first in 0..2 * NODES {
        let mut cmd = redis::cmd("MSET");
        for n in (first..keys).step_by(2 * NODES) {
            cmd.arg(format!("lost:{n}")).arg(n);
        }
        let reply = cluster.client(first % NODES).query(&cmd).await;
        assert_eq!(reply, Ok(Value::Okay));
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
}

async fn backend(cluster: &Cluster, node: usize) -> Backend {
    converge::snapshot(&cluster.backend_addrs()[node])
        .await
        .expect("inspect backend")
}

async fn flushes(cluster: &Cluster, node: usize) -> Option<String> {
    let mut c = flagged(cluster, node).await;
    info_field(&mut c, "commandstats", "cmdstat_flushall").await
}

/// why a node waits, as it logs it
pub(super) enum Log {
    EndsBelow,
    /// the same while no peer is up, which comes first
    EndsBelowAlone,
    Contradicts,
}

impl Log {
    fn line(&self, marker: &str) -> String {
        let (slot, t_eff) = marker.split_once(' ').expect("a verified marker");
        match self {
            Log::EndsBelow | Log::EndsBelowAlone => {
                format!(": LOADING until the log reaches its marker, slot {slot}")
            }
            Log::Contradicts => format!(
                ": LOADING until an operator acts: its marker is slot {slot} with t_eff {t_eff}, \
                 and the log of this node holds a noop there"
            ),
        }
    }
}

fn report_positions(node: usize, shown: &str) {
    let marker = number(shown, "marker");
    let cursor = number(shown, "first_open_slot");
    let at = field(shown, "log_at_marker");
    eprintln!("A9 node {node} marker={marker} first_open_slot={cursor} log_at_marker={at}");
}

/// the nodes say why they wait, and from then on every client command on them gets LOADING, for the stated
/// time after /readyz names the reason too: a node says `joining` until its join, which takes several syncs
/// on three disks and has no fixed time. after it the marker, the data and the digest of their backends are
/// what they were and no FLUSHALL has reached them
pub(super) async fn assert_kept(cluster: &Cluster, nodes: &[usize], before: &[Backend], log: Log) {
    for (&node, before) in nodes.iter().zip(before) {
        let line = log.line(before.marker.as_ref().unwrap());
        cluster
            .wait_log(node, &line, READY_TIMEOUT)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    let reason = match log {
        Log::EndsBelowAlone => "no_quorum",
        Log::EndsBelow | Log::Contradicts => "backend_kept",
    };
    let began = Instant::now();
    let mut named = None;
    while named.is_none_or(|at: Instant| at.elapsed() < OBSERVE) {
        if named.is_none() {
            let mut words = Vec::new();
            for &node in nodes {
                words.push(cluster.admin(node, "/readyz").await.expect("/readyz").1);
            }
            if words.iter().all(|word| word == reason) {
                named = Some(Instant::now());
            }
            assert!(began.elapsed() < READY_TIMEOUT, "{reason}: {words:?}");
        }
        for &node in nodes {
            let mut c = cluster.client(node);
            let mut get = redis::cmd("GET");
            get.arg("lost:0");
            let mut set = redis::cmd("SET");
            set.arg("lost:0").arg("unexpected");
            for cmd in [&get, &set] {
                let reply = c.query(cmd).await;
                assert_eq!(reply, Err(CallError::Failed(LOADING.into())), "node {node}");
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    for (&node, before) in nodes.iter().zip(before) {
        let word = cluster.admin(node, "/readyz").await.expect("/readyz");
        assert_eq!(word, (503, reason.into()), "node {node}");
        assert_eq!(&backend(cluster, node).await, before, "node {node}");
        assert_eq!(flushes(cluster, node).await, None, "node {node}");
        if !cluster.opts.give_way.is_empty() && matches!(log, Log::Contradicts) {
            report_positions(node, &status(cluster, node).await);
        }
    }
}

pub(super) fn wal(cluster: &Cluster, node: usize) -> PathBuf {
    let mut files = std::fs::read_dir(cluster.dir().join(format!("node{node}/log")))
        .unwrap()
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "seg"));
    let segment = files.next().expect("missing segment");
    assert!(files.next().is_none(), "the fixture must fit one segment");
    segment
}

fn wal_len(cluster: &Cluster, node: usize) -> u64 {
    std::fs::metadata(wal(cluster, node)).unwrap().len()
}

fn cut_wal(cluster: &Cluster, node: usize, len: u64) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(wal(cluster, node));
    file.unwrap().set_len(len).unwrap();
}

/// every node stops, `lose` damages each data directory, every node starts and joins its peers
async fn lose_logs(cluster: &mut Cluster, lose: impl Fn(&Cluster, usize)) -> Vec<Backend> {
    let mut before = Vec::new();
    for node in 0..NODES {
        cluster.kill(node);
    }
    for node in 0..NODES {
        before.push(backend(cluster, node).await);
        lose(cluster, node);
    }
    let logs: Vec<usize> = (0..NODES).map(|i| cluster.log_len(i)).collect();
    for node in 0..NODES {
        cluster.start_node(node).expect("start node");
    }
    for (node, from) in logs.into_iter().enumerate() {
        cluster
            .wait_log_since(node, from, JOINED, READY_TIMEOUT)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    before
}

/// an unmounted volume or a wrong path on every node: the backends hold the last copies
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_lost_wal_directories_leave_the_backends_alone() {
    let mut cluster = cluster().await;
    fill(&cluster, 30).await;
    let lose = |c: &Cluster, node| c.wipe_wal(node).expect("wipe WAL");
    let before = lose_logs(&mut cluster, lose).await;
    assert_kept(&cluster, &[0, 1, 2], &before, Log::EndsBelow).await;

    // the same after another restart of every node
    let before = lose_logs(&mut cluster, |_, _| {}).await;
    assert_kept(&cluster, &[0, 1, 2], &before, Log::EndsBelow).await;
}

/// every log ends below the marker and no peer holds the rest. the writes after the cut outnumber
/// the own slots that a restarted node settles as Noop up to its reservation (A15)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_truncated_wals_leave_the_backends_alone() {
    let mut cluster = cluster().await;
    fill(&cluster, 100).await;
    let cut: Vec<u64> = (0..NODES).map(|node| wal_len(&cluster, node)).collect();
    fill(&cluster, 400).await;
    let lose = |c: &Cluster, node: usize| {
        std::fs::remove_file(c.dir().join(format!("node{node}/backend.run_id"))).unwrap();
        cut_wal(c, node, cut[node]);
    };
    let before = lose_logs(&mut cluster, lose).await;
    assert_kept(&cluster, &[0, 1, 2], &before, Log::EndsBelow).await;
}

fn cut_half(c: &Cluster, node: usize, joined: u64) {
    let cut = wal_len(c, node) / 2;
    assert!(cut >= joined, "cut would damage the initial group or join");
    cut_wal(c, node, cut);
}

/// where a log can be cut on every node without a vote that only some of them lose. each node has applied what
/// was written and appends nothing more, so all logs decide the same slots there, and no later write
async fn quiet_logs(cluster: &Cluster) -> Vec<u64> {
    let began = Instant::now();
    let lens = || (0..NODES).map(|node| wal_len(cluster, node)).collect();
    let mut at: Vec<u64> = lens();
    loop {
        sleep(Duration::from_millis(300)).await;
        let now = lens();
        if now == at {
            return at;
        }
        assert!(began.elapsed() < QUIESCE, "the logs grow: {at:?} {now:?}");
        at = now;
    }
}

/// the header of the frame behind the cut and one byte of its record
const TORN: u64 = 13;

/// every log loses its second part and no peer holds it. the nodes settle their own slots up to
/// their reservations as Noop (A15), which carries the logs past the marker without the lost
/// entries: the backends are the last copies, until they are emptied. the nodes are left running for
/// that, which no operator may do, to see that they adopt the backends by themselves
async fn short_loss(keep_record: bool) {
    let mut cluster = cluster().await;
    fill_short(&cluster, 15).await;
    let cut = quiet_logs(&cluster).await;
    fill_short(&cluster, 30).await;
    let lose = |c: &Cluster, node: usize| {
        if !keep_record {
            std::fs::remove_file(c.dir().join(format!("node{node}/backend.run_id"))).unwrap();
        }
        assert!(wal_len(c, node) > cut[node] + TORN, "no write to lose");
        cut_wal(c, node, cut[node] + TORN);
    };
    let before = lose_logs(&mut cluster, lose).await;
    assert_kept(&cluster, &[0, 1, 2], &before, Log::Contradicts).await;
    for node in 0..NODES {
        let log = cluster.log(node);
        assert_eq!(log.matches("LOADING until an operator acts").count(), 1);
        assert_eq!(log.matches("wal_tail_cut").count(), 1);
    }

    let logs: Vec<usize> = (0..NODES).map(|i| cluster.log_len(i)).collect();
    for node in 0..NODES {
        let mut operator = flagged(&cluster, node).await;
        let reply = operator.query(&redis::cmd("FLUSHALL")).await;
        assert_eq!(reply, Ok(Value::Okay));
    }
    for (node, from) in logs.into_iter().enumerate() {
        cluster
            .wait_log_since(node, from, "ready: admitting clients", READY_TIMEOUT)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
    }
    // what the logs still hold, and then new writes
    assert_converged(&cluster).await;
    assert_eq!(backend(&cluster, 0).await.keys, 15);
    fill(&cluster, 40).await;
    assert_converged(&cluster).await;
    for node in 0..NODES {
        assert_eq!(backend(&cluster, node).await.keys, 40);
        let stats = flushes(&cluster, node).await.expect("the operator's flush");
        assert!(stats.starts_with("calls=1,"), "node {node}: {stats}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_backends_that_shortened_logs_contradict_are_kept() {
    short_loss(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_backends_that_shortened_logs_contradict_are_kept_without_a_record() {
    short_loss(false).await;
}

/// older logs of every node under the backends of now. nobody knows the slots above the logs, so nobody gets ready,
/// and an operator hears that the backends are the last copy. with one of them emptied that node writes another
/// history, and the others keep theirs at the marker
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_backends_ahead_of_every_log_are_named_and_kept() {
    let mut cluster = cluster().await;
    fill(&cluster, 30).await;
    lose_logs(&mut cluster, |c, node| {
        copy_dir(
            c.dir().join(format!("node{node}")),
            c.dir().join(format!("copy{node}")),
        );
    })
    .await;
    assert_ready(&mut cluster).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    // more slots than the nodes of the older logs settle by themselves at their start
    fill(&cluster, 450).await;
    // the entry at the marker is of the owner of the later writes
    let mut client = cluster.client(0).with_mode(Mode::Full);
    let set = client
        .query(redis::cmd("SET").arg("old-history").arg(1))
        .await;
    assert_eq!(set, Ok(Value::Okay));
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let before = lose_logs(&mut cluster, |c, node| {
        c.wipe_wal(node).expect("wipe WAL");
        let copy = c.dir().join(format!("copy{node}"));
        std::fs::rename(copy, c.dir().join(format!("node{node}"))).unwrap();
    })
    .await;

    for node in 0..NODES {
        wait_word(&cluster, node, "catching_up").await;
    }
    let mut last = 0;
    for (node, before) in before.iter().enumerate() {
        wait_word(&cluster, node, "backend_ahead").await;
        let (slot, _) = before.marker.as_ref().unwrap().split_once(' ').unwrap();
        let marker: i64 = slot.parse().unwrap();
        last = last.max(marker);
        let status = status(&cluster, node).await;
        if !cluster.opts.give_way.is_empty() {
            report_positions(node, &status);
        }
        for part in [
            "\"log_at_marker\":\"missing\"".into(),
            "\"state\":\"open\"".into(),
            format!("\"marker\":{marker},"),
            format!("\"target\":{},", marker + 1),
            format!("\"detail\":\"the marker of the backend is slot {marker},"),
        ] {
            assert!(status.contains(&part), "node {node}: {part} in {status}");
        }
        let get = cluster
            .client(node)
            .query(redis::cmd("GET").arg("old-history"))
            .await;
        assert_eq!(get, Err(CallError::Failed(LOADING.into())));
        assert_eq!(&backend(&cluster, node).await, before, "node {node}");
        assert_eq!(flushes(&cluster, node).await, None, "node {node}");
    }

    cluster.kill(0);
    cluster.restart_backend(0).await.expect("restart");
    cluster.start_node(0).expect("start node");
    cluster.wait_ready(0, READY_TIMEOUT).await.unwrap();
    cluster.settled([0]).await.unwrap();
    let mut client = cluster.client(0).with_mode(Mode::Quorum);
    let mut n = 0;
    // R17 can put the old marker thousands of slots ahead. Each quorum reply requires local apply.
    let mut applied = client.info().await.unwrap().num("applied").unwrap();
    while applied <= last {
        n += 1;
        if cluster.opts.give_way.is_empty() {
            assert!(n <= 2000, "the log does not reach slot {last}");
        }
        let set = client
            .query(redis::cmd("SET").arg("rewritten").arg(n))
            .await;
        assert_eq!(set, Ok(Value::Okay));
        let next = client.info().await.unwrap().num("applied").unwrap();
        if !cluster.opts.give_way.is_empty() {
            assert!(next > applied, "stuck at {applied} before passing {last}");
        }
        applied = next;
    }
    for node in PEERS {
        wait_word(&cluster, node, "backend_kept").await;
        assert_eq!(backend(&cluster, node).await, before[node], "node {node}");
        assert_eq!(flushes(&cluster, node).await, None, "node {node}");
    }
}

pub(super) fn copy_dir(from: PathBuf, to: PathBuf) {
    std::fs::create_dir(&to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(entry.path(), dest);
        } else {
            std::fs::copy(entry.path(), dest).unwrap();
        }
    }
}

/// the way out with a WAL (A9, what an operator does): every node stopped, and on all of them the
/// data directories that were copied together before the loss. with the backends emptied, the writes
/// since the copies are lost. a backend that still is at the moment of the copies may be kept
async fn restore_every_log(emptied: bool) {
    let mut cluster = cluster().await;
    let joined: Vec<_> = (0..NODES).map(|node| wal_len(&cluster, node)).collect();
    fill_short(&cluster, 30).await;
    let copy = |c: &Cluster, node: usize| {
        copy_dir(
            c.dir().join(format!("node{node}")),
            c.dir().join(format!("copy{node}")),
        );
    };
    let (copied, before) = if emptied {
        let copied = lose_logs(&mut cluster, copy).await;
        assert_ready(&mut cluster).await;
        // a ready node refuses writes until it has settled its own slots after the restart (A15)
        cluster.quiesce(QUIESCE).await.expect("quiesce");
        let cut: Vec<u64> = (0..NODES).map(|node| wal_len(&cluster, node)).collect();
        fill_short(&cluster, 40).await;
        let lose = |c: &Cluster, node: usize| cut_wal(c, node, cut[node]);
        (copied, lose_logs(&mut cluster, lose).await)
    } else {
        let lose = |c: &Cluster, node: usize| {
            copy(c, node);
            cut_half(c, node, joined[node]);
        };
        let before = lose_logs(&mut cluster, lose).await;
        (before.clone(), before)
    };
    assert_kept(&cluster, &[0, 1, 2], &before, Log::Contradicts).await;

    for node in 0..NODES {
        cluster.kill(node);
        if emptied {
            let mut operator = flagged(&cluster, node).await;
            let reply = operator.query(&redis::cmd("FLUSHALL")).await;
            assert_eq!(reply, Ok(Value::Okay));
        }
    }
    let logs: Vec<usize> = (0..NODES).map(|i| cluster.log_len(i)).collect();
    lose_logs(&mut cluster, |c, node| {
        c.wipe_wal(node).expect("wipe WAL");
        let copy = c.dir().join(format!("copy{node}"));
        std::fs::rename(copy, c.dir().join(format!("node{node}"))).unwrap();
    })
    .await;
    assert_ready(&mut cluster).await;
    for node in 0..NODES {
        assert_eq!(backend(&cluster, node).await, copied[node], "node {node}");
        assert!(!cluster.log(node)[logs[node]..].contains("LOADING until"));
        let stats = flushes(&cluster, node).await;
        assert_eq!(stats.is_some(), emptied, "node {node}: {stats:?}");
        assert!(stats.is_none_or(|stats| stats.starts_with("calls=1,")));
    }
    assert_eq!(copied[0].keys, 30);
    assert_converged(&cluster).await;
    fill(&cluster, 50).await;
    assert_converged(&cluster).await;
    assert_eq!(backend(&cluster, 0).await.keys, 50);
}

async fn assert_ready(cluster: &mut Cluster) {
    for node in 0..NODES {
        let ready = cluster.wait_ready(node, READY_TIMEOUT).await;
        ready.unwrap_or_else(|e| panic!("{e}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_copies_of_every_log_restore_the_cluster_into_empty_backends() {
    restore_every_log(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_copies_of_every_log_restore_the_cluster_at_the_kept_backends() {
    restore_every_log(false).await;
}

/// the log of the victim ends below the marker of its backend, and it is alone: nobody can supply the rest. the
/// writes after the cut are of a peer, so the own slots that a start settles as Noop hold nothing else
pub(super) async fn lose_one(cluster: &mut Cluster) -> Backend {
    let cut = quiet_logs(cluster).await[VICTIM];
    let mut writer = cluster.client(PEERS[0]);
    for n in 0..10 {
        let set = redis::cmd("SET").arg("after").arg(n).clone();
        assert_eq!(writer.query(&set).await, Ok(Value::Okay));
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    for node in 0..NODES {
        cluster.kill(node);
    }
    cut_wal(cluster, VICTIM, cut);
    // else the node resumes at the marker of a process that it built itself
    std::fs::remove_file(cluster.dir().join(format!("node{VICTIM}/backend.run_id"))).unwrap();
    let before = backend(cluster, VICTIM).await;
    cluster.start_node(VICTIM).expect("start node");
    let deadline = Instant::now() + READY_TIMEOUT;
    let mut c = cluster.client(VICTIM);
    while !matches!(c.info().await, Err(e) if e.to_string().contains(LOADING)) {
        assert!(Instant::now() < deadline, "the node never answered");
        sleep(Duration::from_millis(50)).await;
    }
    // a node in its first open answers LOADING too, and ends if its backend restarts under it
    let line = Log::EndsBelow.line(before.marker.as_ref().unwrap());
    cluster
        .wait_log(VICTIM, &line, READY_TIMEOUT)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    before
}

pub(super) async fn return_peers(cluster: &mut Cluster) {
    for node in PEERS {
        cluster.start_node(node).expect("start peer");
    }
    for node in PEERS {
        cluster
            .wait_ready(node, READY_TIMEOUT)
            .await
            .expect("peer ready");
    }
}

/// one node loses its directory: its id has lost its log, and the backend with the last copy of what it applied
/// is left alone
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_one_lost_wal_directory_leaves_its_backend_alone() {
    let mut cluster = cluster().await;
    fill(&cluster, 30).await;
    cluster.kill(VICTIM);
    cluster.wipe_wal(VICTIM).expect("wipe WAL");
    let before = backend(&cluster, VICTIM).await;
    super::admin::start_node(&mut cluster, VICTIM).await;
    super::admin::wait_word(&cluster, VICTIM, "lost_log").await;
    sleep(OBSERVE).await;
    assert_eq!(backend(&cluster, VICTIM).await, before);
    assert_eq!(flushes(&cluster, VICTIM).await, None);
    cluster.settled(PEERS).await.expect("the others go on");
}

/// a running node finds a marker that its log contradicts, with a subscriber connected, and keeps the
/// backend until it is emptied. the node then replays its log into that backend without a
/// restart: the replayed messages reach no subscriber, neither the old one nor one that comes later
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_a_backend_emptied_under_a_node_replays_to_no_subscriber() {
    const CHANNEL: &str = "lost:ch";
    let cluster = cluster().await;
    fill(&cluster, 30).await;
    let mut old = Raw::connect(&cluster, VICTIM, true).await;
    subscribe(&mut old, true, "SUBSCRIBE", CHANNEL, 1).await;
    let mut redirects = Vec::new();
    for (resp3, broadcast) in [(true, false), (true, true), (false, false)] {
        redirects
            .push(super::client_admin::bare_redirect(&cluster, VICTIM, resp3, broadcast).await);
    }
    let mut local = Raw::connect(&cluster, VICTIM, false).await;
    assert_eq!(local.call(&["PING"]).await.text(), "PONG");
    local.send(&["CLIENT", "REPLY", "OFF"]).await;
    local.send(&["PING", "muted"]).await;
    let mut peer = Raw::connect(&cluster, PEERS[0], false).await;
    subscribe(&mut peer, false, "SUBSCRIBE", CHANNEL, 1).await;
    let mut publisher = cluster.client(PEERS[0]);
    let publish = |message: &str| {
        let mut cmd = redis::cmd("PUBLISH");
        cmd.arg(CHANNEL).arg(message);
        cmd
    };
    publisher.query(&publish("before")).await.expect("PUBLISH");
    assert_eq!(old.messages(1).await[0].2, "before");
    cluster.quiesce(QUIESCE).await.expect("quiesce");

    let marker = backend(&cluster, VICTIM).await.marker.expect("a marker");
    let (slot, t_eff) = marker.split_once(' ').expect("a verified marker");
    let other = format!("{slot} {}", t_eff.parse::<u64>().unwrap() + 1);
    let mut operator = flagged(&cluster, VICTIM).await;
    for words in [
        &["SELECT", "16"][..],
        &["MSET", converge::MARKER, &other, "__vr:verified", &other],
        &["CLIENT", "KILL", "NAME", "valkeyraft-applier"],
    ] {
        let cmd = redis::cmd(words[0]).arg(&words[1..]).clone();
        operator.query(&cmd).await.expect("change the marker");
    }
    publisher.query(&publish("during")).await.expect("PUBLISH");
    cluster
        .wait_log(VICTIM, "LOADING until an operator acts", READY_TIMEOUT)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(old.next().await, None, "the old subscriber is closed");
    for (mut origin, mut target) in redirects {
        assert_eq!(origin.next().await, None);
        assert_eq!(target.next().await, None);
    }
    assert_eq!(local.call(&["CLIENT", "REPLY", "ON"]).await.text(), "OK");
    let mut early = Raw::connect(&cluster, VICTIM, false).await;
    let refused = early.call(&["SUBSCRIBE", CHANNEL]).await;
    assert_eq!(refused, F::Error(LOADING.into()));
    assert_eq!(flushes(&cluster, VICTIM).await, None);

    let cached: String = operator
        .query_as(
            redis::cmd("SCRIPT")
                .arg("LOAD")
                .arg("return 'before adoption'"),
        )
        .await
        .unwrap();
    let reply = operator.query(&redis::cmd("FLUSHALL")).await;
    assert_eq!(reply, Ok(Value::Okay));
    // a new subscriber as early as the node takes it
    let until = Instant::now() + READY_TIMEOUT;
    while early.call(&["SUBSCRIBE", CHANNEL]).await == F::Error(LOADING.into()) {
        assert!(Instant::now() < until, "still LOADING");
        sleep(Duration::from_millis(5)).await;
    }
    publisher.query(&publish("after")).await.expect("PUBLISH");
    assert_eq!(early.messages(1).await[0].2, "after");
    let retained: Vec<i64> = operator
        .query_as(redis::cmd("SCRIPT").arg("EXISTS").arg(cached))
        .await
        .unwrap();
    assert_eq!(retained, [0]);
    let seen: Vec<_> = peer.messages(3).await.into_iter().map(|m| m.2).collect();
    assert_eq!(seen, ["before", "during", "after"]);
    assert_converged(&cluster).await;
}

/// while the node waits, another process answers at its backend address, with a marker above every
/// slot of this cluster: the log that covers the first marker does not release the second
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_a_backend_replaced_while_the_node_waits_is_inspected_again() {
    let mut cluster = cluster().await;
    fill(&cluster, 30).await;
    lose_one(&mut cluster).await;

    // SIGSTOP: the node sees the new process only once its data is in place
    cluster.pause(VICTIM).expect("pause node");
    cluster
        .restart_backend_under_node(VICTIM)
        .await
        .expect("restart backend");
    let mut seed = flagged(&cluster, VICTIM).await;
    for (db, key, value) in [
        (0, "other", "data"),
        (16, converge::MARKER, "100000 1"),
        (16, "__vr:verified", "100000 1"),
    ] {
        seed.query(redis::cmd("SELECT").arg(db))
            .await
            .expect("SELECT");
        let set = redis::cmd("SET").arg(key).arg(value).clone();
        assert_eq!(seed.query(&set).await, Ok(Value::Okay));
    }
    let before = [backend(&cluster, VICTIM).await];
    cluster.resume(VICTIM).expect("resume node");
    return_peers(&mut cluster).await;
    assert_kept(&cluster, &[VICTIM], &before, Log::EndsBelow).await;

    // the peers go on without it, except that full waits for every node of the view
    cluster.settled(PEERS).await.expect("settled");
    let set = redis::cmd("SET").arg("lost:0").arg("full").clone();
    let mut peer = cluster.client(PEERS[0]);
    assert_eq!(peer.query(&set).await, Ok(Value::Okay));
    let mut full = cluster
        .client(PEERS[0])
        .with_mode(Mode::Full)
        .with_timeout(Duration::from_secs(2));
    let reply = full.query(&set).await;
    assert!(matches!(reply, Err(CallError::Unknown(_))), "{reply:?}");
    assert_eq!(backend(&cluster, VICTIM).await, before[0]);
}
