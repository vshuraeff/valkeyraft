//! decisions A9: a node resumes at the backend marker only in the backend process it
//! built. a process that loaded persisted data dropped what its wall clock calls expired, while
//! entries the node has yet to apply can have a t_eff below those deadlines.

use std::time::{Duration, Instant};

use redis::Value;
use tokio::time::timeout;
use valkeyraft_check::{
    client::{Client, Mode},
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT},
    converge,
};

use super::{
    QUIESCE, assert_converged,
    reap::{Backends, sleep_until, soon, time_ms, wall_ms},
    save_backend, start,
};

const VICTIM: usize = 0;
/// a deadline this far ahead leaves time to save and stop the whole cluster before it
const LEAD_MS: u64 = 7_000;
/// how long the clock of a backend may stay behind a deadline that the host's has passed
const CLOCK_LIMIT: Duration = Duration::from_secs(30);
const KEY: &str = "persist:key";
/// a hash with a permanent field beside the expiring one, and one with the expiring field only
const HASHES: [&str; 2] = ["persist:mixed", "persist:single"];
pub(super) const REBUILT: &str = "rebuilding a backend process this node did not build";

#[derive(Clone, Copy, PartialEq)]
enum Node {
    Restarts,
    /// stopped with SIGSTOP, so the backend restarts behind the back of a live process
    Runs,
}

/// a connection to a backend that sees data past its deadline, as the applier does
pub(super) async fn flagged(cluster: &Cluster, node: usize) -> Client {
    let mut c = cluster.backend(node);
    c.query(redis::cmd("CLIENT").arg("IMPORT-SOURCE").arg("ON"))
        .await
        .expect("flag the connection");
    c
}

/// (slot, t_eff)
async fn marker(cluster: &Cluster, node: usize) -> (u64, u64) {
    let backend = converge::snapshot(&cluster.backend_addrs()[node])
        .await
        .expect("inspect backend");
    let marker = backend.marker.expect("a marker");
    let (slot, t_eff) = marker.split_once(' ').expect("a verified marker");
    (slot.parse().unwrap(), t_eff.parse().unwrap())
}

/// a string with a deadline and two hashes with a field deadline are applied everywhere, then the
/// victim stops and the others decide writes to all three before the deadline. returns the
/// deadline once it has passed
async fn lag(cluster: &mut Cluster, node: Node) -> u64 {
    // some of the steps that have to be done before the deadline: how long they take on this host
    let started = Instant::now();
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    marker(cluster, VICTIM).await;
    let deadline = soon(started.elapsed());
    let mut client = cluster.client(1);
    let set = redis::cmd("SET")
        .arg(KEY)
        .arg(10)
        .arg("PXAT")
        .arg(deadline)
        .clone();
    assert_eq!(client.query(&set).await.expect("SET"), Value::Okay);
    // field TTL commands are rejected at the origin, a RESTORE payload can carry one. the script
    // makes the payload on a backend and leaves nothing there
    let mut backend = flagged(cluster, VICTIM).await;
    for (hash, permanent) in HASHES.into_iter().zip([true, false]) {
        let payload: Vec<u8> = backend
            .query_as(
                redis::cmd("EVAL")
                    .arg(
                        "local k, c = KEYS[1], redis.call \
                         c('HSET', k, 'f', 5) \
                         if ARGV[2] == '1' then c('HSET', k, 'keep', 1) end \
                         c('HPEXPIREAT', k, ARGV[1], 'FIELDS', 1, 'f') \
                         local d = c('DUMP', k) c('DEL', k) return d",
                    )
                    .arg(1)
                    .arg("persist:payload")
                    .arg(deadline)
                    .arg(u8::from(permanent)),
            )
            .await
            .expect("make a payload");
        let restore = redis::cmd("RESTORE").arg(hash).arg(0).arg(payload).clone();
        assert_eq!(client.query(&restore).await.expect("RESTORE"), Value::Okay);
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");

    match node {
        Node::Restarts => cluster.kill(VICTIM),
        Node::Runs => cluster.pause(VICTIM).expect("pause node"),
    }
    let behind = marker(cluster, VICTIM).await;
    assert_eq!(
        write(&mut client).await,
        [11, 6, 6],
        "writes before the deadline"
    );
    let persist = client.query(redis::cmd("PERSIST").arg(KEY)).await;
    assert_eq!(persist.expect("PERSIST"), Value::Int(1));
    // the marker of the node that answered covers these writes: they were decided before the
    // deadline, and the victim has applied none of them
    let ahead = marker(cluster, 1).await;
    assert!(
        ahead.1 < deadline,
        "inconclusive: t_eff {} is past the deadline {deadline}",
        ahead.1
    );
    println!("a9: decided {} ms before the deadline", deadline - ahead.1);
    assert_eq!(marker(cluster, VICTIM).await, behind);
    assert!(behind.0 + 4 <= ahead.0, "{behind:?} {ahead:?}");
    sleep_until(deadline + 200).await;
    // a backend drops and hides by its own clock, which in the VM of docker can be behind: what the
    // victim loads or resumes has to be past the deadline for its backend too
    let mut backends = Backends::of(cluster);
    timeout(CLOCK_LIMIT, backends.sleep_past(deadline))
        .await
        .expect("TIME of the backends, the victim's among them, has not passed the deadline");
    deadline
}

/// one increment of the key and of the expiring field of each hash: the replies
async fn write(client: &mut Client) -> Vec<i64> {
    let mut replies = vec![
        client
            .query_as(redis::cmd("INCR").arg(KEY))
            .await
            .expect("INCR"),
    ];
    for hash in HASHES {
        let mut cmd = redis::cmd("HINCRBY");
        cmd.arg(hash).arg("f").arg(1);
        replies.push(client.query_as(&cmd).await.expect("HINCRBY"));
    }
    replies
}

/// the key and the two fields as stored on a backend
async fn stored(cluster: &Cluster, node: usize) -> Vec<Option<i64>> {
    let mut c = flagged(cluster, node).await;
    let mut values = vec![c.query_as(redis::cmd("GET").arg(KEY)).await.expect("GET")];
    for hash in HASHES {
        let cmd = redis::cmd("HGET").arg(hash).arg("f").clone();
        values.push(c.query_as(&cmd).await.expect("HGET"));
    }
    values
}

/// the stored values and deadlines (DEBUG DIGEST does not cover a field deadline), then the
/// replies of the next writes, the victim's first
async fn assert_same_data(cluster: &Cluster, deadline: u64) {
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    for node in 0..NODES {
        assert_eq!(
            stored(cluster, node).await,
            [Some(11), Some(6), Some(6)],
            "node {node}"
        );
        let mut c = flagged(cluster, node).await;
        let expiry: i64 = c
            .query_as(redis::cmd("PEXPIRETIME").arg(KEY))
            .await
            .expect("PEXPIRETIME");
        assert_eq!(expiry, -1, "node {node}");
        for hash in HASHES {
            let mut cmd = redis::cmd("HPEXPIRETIME");
            cmd.arg(hash).arg("FIELDS").arg(1).arg("f");
            let expiry: Vec<u64> = c.query_as(&cmd).await.expect("HPEXPIRETIME");
            assert_eq!(expiry, [deadline], "node {node} {hash}");
        }
    }
    assert_converged(cluster).await;
    for node in 0..NODES {
        let n = node as i64;
        assert_eq!(
            write(&mut cluster.client(node)).await,
            [12 + n, 7 + n, 7 + n],
            "next writes on node {node}"
        );
    }
    assert_converged(cluster).await;
}

pub(super) async fn info_field(client: &mut Client, section: &str, field: &str) -> Option<String> {
    let info: String = client
        .query_as(redis::cmd("INFO").arg(section))
        .await
        .expect("INFO");
    let prefix = format!("{field}:");
    info.lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .map(str::to_string)
}

/// one explicit save can leave a dump even with automatic persistence off
async fn backend_reload(node: Node) {
    let mut cluster = start(ClusterOpts {
        private_backends: &[VICTIM],
        ..ClusterOpts::default()
    })
    .await;
    let deadline = lag(&mut cluster, node).await;
    save_backend(&cluster, VICTIM).await;
    let retained = marker(&cluster, VICTIM).await;
    cluster
        .restart_backend_under_node(VICTIM)
        .await
        .expect("restart backend");
    // the loaded data looks like a resumable prefix and is not: that is what this test is about
    assert_eq!(marker(&cluster, VICTIM).await, retained);
    assert_eq!(stored(&cluster, VICTIM).await, [None, None, None]);

    let log = cluster.log_len(VICTIM);
    match node {
        Node::Restarts => cluster.start_node(VICTIM).expect("start node"),
        Node::Runs => cluster.resume(VICTIM).expect("resume node"),
    }
    cluster
        .wait_ready(VICTIM, READY_TIMEOUT)
        .await
        .expect("node ready");
    assert_same_data(&cluster, deadline).await;
    let log = cluster.log(VICTIM).split_off(log);
    assert_eq!(log.matches(REBUILT).count(), 1, "{log}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_rdb_reload_then_node_start() {
    backend_reload(Node::Restarts).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_rdb_reload_under_a_running_node() {
    backend_reload(Node::Runs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c2_persistence_stops_a_start_and_a_reopen() {
    for (name, value, node) in [
        ("save", "3600 1", Node::Restarts),
        ("appendonly", "yes", Node::Runs),
    ] {
        let mut cluster = start(ClusterOpts {
            private_backends: &[VICTIM],
            ..ClusterOpts::default()
        })
        .await;
        match node {
            Node::Restarts => cluster.kill(VICTIM),
            Node::Runs => cluster.pause(VICTIM).unwrap(),
        }
        cluster.restart_backend_under_node(VICTIM).await.unwrap();
        let mut backend = cluster.backend(VICTIM);
        let change = backend
            .query(redis::cmd("CONFIG").arg("SET").arg(name).arg(value))
            .await;
        assert_eq!(change.unwrap(), Value::Okay);
        let from = cluster.log_len(VICTIM);
        match node {
            Node::Restarts => cluster.start_node(VICTIM).unwrap(),
            Node::Runs => {
                cluster.resume(VICTIM).unwrap();
                // a write makes the store use the broken connection
                cluster
                    .client(1)
                    .with_mode(Mode::Quorum)
                    .query(redis::cmd("SET").arg("c2").arg("wake"))
                    .await
                    .unwrap();
            }
        }
        let exit = cluster.wait_exit(VICTIM, READY_TIMEOUT).await.unwrap();
        let log = cluster.log(VICTIM).split_off(from);
        assert_eq!(exit.code(), Some(1), "{log}");
        assert!(
            log.contains(&format!("{name} is {value:?}, required")),
            "{log}"
        );
    }
}

/// the rule must not turn every node restart into a rebuild: with its backend process still
/// running the node resumes at the marker, past the deadline too, and flushes nothing
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_node_restart_resumes_at_the_marker() {
    let mut cluster = start(ClusterOpts {
        log_filter: Some("info".into()),
        ..ClusterOpts::default()
    })
    .await;
    let deadline = lag(&mut cluster, Node::Restarts).await;
    let mut backend = flagged(&cluster, VICTIM).await;
    let cached: String = backend
        .query_as(
            redis::cmd("SCRIPT")
                .arg("LOAD")
                .arg("return 'before resume'"),
        )
        .await
        .unwrap();
    let (slot, _) = marker(&cluster, VICTIM).await;
    let log = cluster.log_len(VICTIM);
    cluster.restart(VICTIM).await.expect("restart node");
    assert_same_data(&cluster, deadline).await;
    let log = cluster.log(VICTIM).split_off(log);
    let resumed = format!("resuming at the backend marker, slot {slot}");
    assert!(log.lines().any(|l| l.ends_with(&resumed)), "{log}");
    let mut backend = flagged(&cluster, VICTIM).await;
    let execs = info_field(&mut backend, "commandstats", "cmdstat_exec").await;
    assert!(execs.is_some(), "no command statistics");
    let flushes = info_field(&mut backend, "commandstats", "cmdstat_flushall").await;
    assert_eq!(flushes, None, "the backend was flushed");
    let retained: Vec<i64> = backend
        .query_as(redis::cmd("SCRIPT").arg("EXISTS").arg(cached))
        .await
        .unwrap();
    assert_eq!(retained, [1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_all_nodes_rebuild_from_rdb_with_intact_wals() {
    // more than two batches of a replay
    const ACKNOWLEDGED: i64 = 513;
    const CLIENTS: usize = 27;
    let mut cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        reap_interval_ms: 0,
        // they load what they have saved, and their containers stop
        private_backends: &[0, 1, 2],
        ..ClusterOpts::default()
    })
    .await;
    let live = "persist:acknowledged";
    let expires = ["persist:expires:1", "persist:expires:2"];
    let started = Instant::now();
    let writers: Vec<_> = (0..CLIENTS)
        .map(|id| {
            let mut client = cluster.client(id % NODES);
            tokio::spawn(async move {
                let mut replies = Vec::new();
                for _ in 0..ACKNOWLEDGED / CLIENTS as i64 {
                    let reply = client.query_as::<i64>(redis::cmd("INCR").arg(live)).await;
                    replies.push(reply.expect("fully acknowledged INCR"));
                }
                replies
            })
        })
        .collect();
    let mut replies = Vec::new();
    for writer in writers {
        replies.extend(writer.await.expect("writer"));
    }
    replies.sort_unstable();
    assert_eq!(replies, (1..=ACKNOWLEDGED).collect::<Vec<_>>());
    // longer on a slow host: the cluster has to be saved and stopped before it
    let took = started.elapsed();
    println!("a9: {ACKNOWLEDGED} commands of {CLIENTS} clients took {took:?}");
    let deadline = wall_ms() + LEAD_MS + 3 * took.as_millis() as u64;
    let mut client = cluster.client(0);
    for key in expires {
        let reply = client
            .query(redis::cmd("SET").arg(key).arg(10).arg("PXAT").arg(deadline))
            .await
            .expect("fully acknowledged SET");
        assert_eq!(reply, Value::Okay);
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let mut saved = Vec::new();
    let mut logs = Vec::new();
    // the most that the clock of a backend is behind that of the host
    let mut behind = 0;
    for node in 0..NODES {
        save_backend(&cluster, node).await;
        saved.push(marker(&cluster, node).await);
        logs.push(cluster.log_len(node));
        let mut backend = flagged(&cluster, node).await;
        let before = wall_ms();
        let time = time_ms(&mut backend).await;
        let after = wall_ms();
        println!(
            "a9: backend {node} is {} to {} ms behind the host",
            before as i64 - time as i64,
            after as i64 - time as i64
        );
        behind = behind.max(after.saturating_sub(time));
    }
    cluster.stop_all().expect("stop the cluster");
    assert!(
        wall_ms() < deadline,
        "TTLs ended before the cluster stopped"
    );
    println!(
        "a9: stopped {} ms before the deadline",
        deadline - wall_ms()
    );
    // a load drops what is past its deadline by the clock of the backend, so the host waits as much
    // longer as that clock was behind before the stop. this cannot cover a clock that jumps while
    // its backend is stopped
    sleep_until(deadline + behind + 200).await;

    cluster.start_backends().await.expect("start all backends");
    for (node, saved) in saved.into_iter().enumerate() {
        assert_eq!(marker(&cluster, node).await, saved);
        let mut backend = flagged(&cluster, node).await;
        let values: Vec<Option<i64>> = backend
            .query_as(redis::cmd("MGET").arg(live).arg(expires.as_slice()))
            .await
            .expect("restored RDB");
        assert_eq!(values, [Some(ACKNOWLEDGED), None, None]);
    }
    for node in 0..NODES {
        cluster.start_node(node).expect("start node with its WAL");
    }
    for node in 0..NODES {
        cluster
            .wait_ready(node, READY_TIMEOUT)
            .await
            .expect("node ready");
    }
    assert_converged(&cluster).await;
    for (node, log) in logs.into_iter().enumerate() {
        let values: Vec<Option<i64>> = cluster
            .client(node)
            .query_as(redis::cmd("MGET").arg(live).arg(expires.as_slice()))
            .await
            .expect("read after rebuild");
        assert_eq!(values, [Some(ACKNOWLEDGED), None, None]);
        assert_eq!(cluster.log(node)[log..].matches(REBUILT).count(), 1);
        let mut backend = flagged(&cluster, node).await;
        let marker_publications = info_field(&mut backend, "commandstats", "cmdstat_mset")
            .await
            .expect("the replay published markers");
        let publications: i64 = marker_publications
            .split(',')
            .next()
            .and_then(|calls| calls.strip_prefix("calls="))
            .expect("MSET call count")
            .parse()
            .unwrap();
        assert!(
            (3..ACKNOWLEDGED).contains(&publications),
            "node {node}: {publications} publications"
        );
    }
    let reply: i64 = cluster
        .client(0)
        .query_as(redis::cmd("INCR").arg(expires[0]))
        .await
        .expect("fully acknowledged INCR after replay");
    assert_eq!(reply, 1);
    assert_converged(&cluster).await;
}
