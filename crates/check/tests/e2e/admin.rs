//! the admin listener says the same as a client hears, with a reason, while the
//! node cannot serve and while its backend or its actor hangs

use std::time::{Duration, Instant};

use redis::Value;
use tokio::time::sleep;
use valkeyraft_check::{
    client::{CallError, Client, Mode},
    cluster::{Cluster, ClusterOpts, READY_TIMEOUT, Secret, docker},
};

use super::{QUIESCE, assert_converged, start};

const NODE: usize = 0;
const PEERS: [usize; 2] = [1, 2];
/// how many times one entry turns the bits of 64 MiB over: a part of a second on every backend
const TURNS: usize = 10;
/// of the cluster, and of a node that does not fit it
const PASSWORDS: [&str; 2] = ["first-fixture-word", "second-fixture-word"];

async fn cluster() -> Cluster {
    start(ClusterOpts {
        debug_faults: true,
        // the many small entries of `fill` need no disk
        fsync: "never",
        private_backends: &[NODE],
        ..ClusterOpts::default()
    })
    .await
}

/// starts a stopped node and waits until its listener is there, which is before the log is read
pub(super) async fn start_node(cluster: &mut Cluster, node: usize) {
    cluster.start_node(node).expect("start");
    let started = Instant::now();
    while let Err(error) = cluster.admin(node, "/livez").await {
        assert!(started.elapsed() < READY_TIMEOUT, "{error:#}");
        sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops2_writes_reach_every_node_with_a_full_stderr_pipe() {
    let mut cluster = cluster().await;
    cluster.kill(NODE);
    let (_unread, writer) = valkeyraft_testbed::full_pipe().unwrap();
    cluster
        .start_node_with_stderr(NODE, Some(writer.into()))
        .unwrap();
    cluster
        .wait_ready(NODE, READY_TIMEOUT)
        .await
        .expect("ready");
    cluster.settled([NODE]).await.expect("settled");
    let mut client = cluster.client(NODE);
    for n in 0..10 {
        assert_eq!(
            client.query(redis::cmd("SET").arg("unread").arg(n)).await,
            Ok(Value::Okay)
        );
    }
    for peer in PEERS {
        let mut reader = cluster.client(peer);
        reader.sync().await.unwrap();
        let value: i64 = reader
            .query_as(redis::cmd("GET").arg("unread"))
            .await
            .unwrap();
        assert_eq!(value, 9);
    }
    let (_, metrics) = cluster.admin(NODE, "/metrics").await.unwrap();
    assert!(
        metrics
            .lines()
            .any(|line| line == "valkeyraft_insecure{part=\"backend\"} 1"),
        "{metrics}"
    );
    for cause in ["limit", "queue"] {
        assert!(
            metrics.contains(&format!(
                "valkeyraft_log_lines_suppressed_total{{cause=\"{cause}\"}} "
            )),
            "{metrics}"
        );
    }
    assert_converged(&cluster).await;
}

/// the word of /readyz, "ready" for 200
async fn readyz(cluster: &Cluster, node: usize) -> String {
    let (code, word) = cluster.admin(node, "/readyz").await.expect("/readyz");
    assert_eq!(code, if word == "ready" { 200 } else { 503 }, "{word}");
    word
}

/// waits until /readyz of the node says so. it is alive all the time
pub(super) async fn wait_word(cluster: &Cluster, node: usize, word: &str) {
    let asked = Instant::now();
    let mut heard = Vec::new();
    loop {
        let said = readyz(cluster, node).await;
        let live = cluster.admin(node, "/livez").await.expect("/livez");
        assert_eq!(live, (200, "alive".into()));
        if said == word {
            return;
        }
        if heard.last() != Some(&said) {
            heard.push(said);
        }
        assert!(
            asked.elapsed() < READY_TIMEOUT,
            "node {node} never said {word}, but {heard:?}\n{}",
            cluster.log_tail(node)
        );
        sleep(Duration::from_millis(5)).await;
    }
}

/// what a client gets that connects now, and so signs in too
async fn new_client(cluster: &Cluster, node: usize) -> Result<Value, CallError> {
    cluster.client(node).query(&redis::cmd("PING")).await
}

pub(super) async fn refused(cluster: &Cluster, node: usize, with: &str) {
    match new_client(cluster, node).await {
        Err(CallError::Failed(text) | CallError::Unknown(text)) if text.starts_with(with) => {}
        other => panic!("{other:?} instead of {with}"),
    }
}

/// one sample of /metrics without labels, none when it is absent
pub(super) async fn metric(cluster: &Cluster, node: usize, name: &str) -> Option<f64> {
    let (code, text) = cluster.admin(node, "/metrics").await.expect("/metrics");
    assert_eq!(code, 200);
    let sample = text
        .lines()
        .find_map(|line| line.strip_prefix(&format!("valkeyraft_{name} ")));
    sample.map(|value| value.parse().expect("a number"))
}

/// one entry that takes long
async fn slow(client: &mut Client) {
    let mut turns = redis::pipe();
    turns.atomic();
    for _ in 0..TURNS {
        turns.cmd("BITOP").arg("NOT").arg("slow").arg("slow");
    }
    let reply = client.query_pipe(&turns).await;
    reply.unwrap_or_else(|error| panic!("{error}"));
}

/// `count` slow entries, applied everywhere, with enough small ones between them that a replay takes each
/// slow one in a batch of its own
async fn fill(cluster: &Cluster, count: usize) {
    const BATCH: usize = 256;
    let mut client = cluster.client(PEERS[0]).with_timeout(QUIESCE);
    // a busy host takes tens of milliseconds for each of the small ones, and they go one by one
    let mut quick = cluster
        .client(PEERS[0])
        .with_mode(Mode::Async)
        .with_timeout(QUIESCE);
    let mut long = redis::cmd("SETRANGE");
    let reply = client.query(long.arg("slow").arg((64 << 20) - 1).arg("x"));
    assert!(matches!(reply.await, Ok(Value::Int(_))));
    for _ in 0..count {
        slow(&mut client).await;
        let mut small = redis::pipe();
        for _ in 0..BATCH {
            small.cmd("SET").arg("small").arg("x");
        }
        quick.query_pipe(&small).await.expect("small entries");
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops2_a_reason_stands_where_a_client_is_refused() {
    let mut cluster = cluster().await;
    for node in [NODE, PEERS[0], PEERS[1]] {
        wait_word(&cluster, node, "ready").await;
        assert!(new_client(&cluster, node).await.is_ok());
    }

    // the actor stands still: a client waits, and gets no refusal
    // a loading backend refuses debug with loading. stall the actor of a ready node
    let mut stalling = cluster.client(NODE).with_timeout(Duration::from_secs(15));
    let stall = tokio::spawn(async move {
        let mut stall = redis::cmd("RING");
        stall.arg("DEBUG").arg("STALL").arg(7000);
        stalling.query(&stall).await
    });
    wait_word(&cluster, NODE, "stalled").await;
    let began = Instant::now();
    while began.elapsed() < Duration::from_secs(3) {
        assert_eq!(readyz(&cluster, NODE).await, "stalled");
        assert_eq!(cluster.admin(NODE, "/livez").await.unwrap().0, 200);
        sleep(Duration::from_millis(50)).await;
    }
    let age = metric(&cluster, NODE, "actor_turn_age_seconds").await;
    assert!(age.unwrap() >= 1.5, "{age:?}");
    assert_eq!(stall.await.unwrap(), Ok(Value::Okay));
    wait_word(&cluster, NODE, "ready").await;

    // nothing listens at the address of the backend
    cluster
        .bounce_backend(NODE, Duration::from_secs(2))
        .await
        .expect("bounce");
    wait_word(&cluster, NODE, "backend_down").await;
    refused(&cluster, NODE, "LOADING").await;
    wait_word(&cluster, NODE, "ready").await;
    assert!(new_client(&cluster, NODE).await.is_ok());

    for peer in PEERS {
        cluster.kill(peer);
    }
    wait_word(&cluster, NODE, "no_quorum").await;
    refused(&cluster, NODE, "CLUSTERDOWN").await;
    start_node(&mut cluster, PEERS[0]).await;
    wait_word(&cluster, NODE, "ready").await;

    // a first start needs every node, and one is down
    for node in [NODE, PEERS[0], PEERS[1]] {
        cluster.kill(node);
        cluster.wipe_wal(node).expect("wipe");
        let emptied = cluster.restart_backend(node).await;
        emptied.expect("an empty backend");
    }
    start_node(&mut cluster, PEERS[0]).await;
    start_node(&mut cluster, NODE).await;
    wait_word(&cluster, NODE, "joining").await;
    refused(&cluster, NODE, "LOADING").await;
    let (_, status) = cluster.admin(NODE, "/status").await.expect("/status");
    assert!(status.contains("\"reason\":\"joining\""), "{status}");
    start_node(&mut cluster, PEERS[1]).await;
    wait_word(&cluster, NODE, "ready").await;
    cluster.settled([NODE, 1, 2]).await.expect("settle");
    let log = cluster.log(NODE);
    for word in ["stalled", "backend_down", "no_quorum", "joining"] {
        assert!(
            log.contains(&format!("reason=\"{word}\"")),
            "no line for {word}"
        );
    }
    assert_converged(&cluster).await;
}

/// waits until /status of the node names so many peers that refuse the password, or are refused for it
async fn wait_refused(cluster: &Cluster, node: usize, links: usize) {
    let asked = Instant::now();
    loop {
        let (code, text) = cluster.admin(node, "/status").await.expect("/status");
        assert_eq!(code, 200);
        assert!(text.contains("\"cluster_name\":\"stand\""), "{text}");
        assert!(!PASSWORDS.iter().any(|word| text.contains(word)), "{text}");
        if text.matches("\"refused\":\"initial_users\"").count() == links {
            return;
        }
        assert!(asked.elapsed() < READY_TIMEOUT, "{text}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// a node with another password than its peers: each side names the other one and why, and the peers serve
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops2_a_refused_node_names_its_peers() {
    let mut cluster = start(ClusterOpts {
        password: Some(Secret(PASSWORDS[0].into())),
        ..ClusterOpts::default()
    })
    .await;
    let password = cluster.dir().join("password");

    cluster.kill(NODE);
    std::fs::write(&password, PASSWORDS[1]).expect("another password");
    let boot = cluster.log_len(NODE);
    start_node(&mut cluster, NODE).await;
    wait_word(&cluster, NODE, "peer_refused").await;
    // a node that is killed takes the lines with it that its log writer still holds
    let line = cluster.wait_log_since(NODE, boot, "reason=\"peer_refused\"", READY_TIMEOUT);
    line.await.expect("a line with the reason");
    wait_refused(&cluster, NODE, PEERS.len()).await;
    for peer in PEERS {
        assert_eq!(readyz(&cluster, peer).await, "ready");
        wait_refused(&cluster, peer, 1).await;
        assert!(new_client(&cluster, peer).await.is_ok());
    }

    cluster.kill(NODE);
    std::fs::write(&password, PASSWORDS[0]).expect("the password");
    start_node(&mut cluster, NODE).await;
    for node in [NODE, PEERS[0], PEERS[1]] {
        wait_word(&cluster, node, "ready").await;
        wait_refused(&cluster, node, 0).await;
    }
    assert_converged(&cluster).await;
}

/// what takes long because of the entries: a replay after the backend was emptied, the same at a start,
/// and the target of the sign-ins after a partition
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops2_a_reason_lasts_as_long_as_the_work() {
    let mut cluster = cluster().await;
    fill(&cluster, 4).await;

    // a replay that goes on: no step of it takes most of the time
    cluster
        .restart_backend_under_node(NODE)
        .await
        .expect("restart");
    wait_word(&cluster, NODE, "rebuilding").await;
    refused(&cluster, NODE, "LOADING").await;
    let began = Instant::now();
    let mut oldest = 0f64;
    while readyz(&cluster, NODE).await == "rebuilding" {
        let age = metric(&cluster, NODE, "rebuild_progress_age_seconds").await;
        oldest = oldest.max(age.unwrap_or(0.0));
        sleep(Duration::from_millis(20)).await;
    }
    let took = began.elapsed().as_secs_f64();
    println!("a replay of {took} s, the oldest progress was {oldest} s");
    assert!(oldest < took / 2.0, "{oldest} of {took}");
    wait_word(&cluster, NODE, "ready").await;
    assert_eq!(
        metric(&cluster, NODE, "rebuild_progress_age_seconds").await,
        None
    );

    // the whole log is applied before the first readiness
    cluster.kill(NODE);
    cluster.restart_backend(NODE).await.expect("restart");
    start_node(&mut cluster, NODE).await;
    wait_word(&cluster, NODE, "catching_up").await;
    refused(&cluster, NODE, "LOADING").await;
    wait_word(&cluster, NODE, "ready").await;

    // the other side decided entries that this node has to apply before it may judge a password
    let mut signed_in: Client = cluster.client(NODE);
    for peer in PEERS {
        signed_in.isolate(peer).await.expect("isolate");
    }
    wait_word(&cluster, NODE, "no_quorum").await;
    let mut writer = cluster.client(PEERS[0]).with_timeout(QUIESCE);
    for _ in 0..4 {
        slow(&mut writer).await;
    }
    signed_in.heal(None).await.expect("heal");
    wait_word(&cluster, NODE, "sign_in").await;
    refused(&cluster, NODE, "LOADING").await;
    let reply = signed_in.query(redis::cmd("STRLEN").arg("slow")).await;
    assert!(
        reply.is_ok(),
        "a client that is signed in is served: {reply:?}"
    );
    wait_word(&cluster, NODE, "ready").await;
    assert!(new_client(&cluster, NODE).await.is_ok());
    assert_converged(&cluster).await;
}

/// A9 gives no deadline to an apply or a replay, so a backend that falls silent without an end of its
/// connections holds the store of the node. the listener tells it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops2_a_silent_backend_shows_under_a_node_and_in_a_replay() {
    let cluster = cluster().await;
    let container = cluster.backend_container(NODE).to_owned();
    fill(&cluster, 6).await;

    docker(&["pause", &container]).expect("pause");
    let paused = Instant::now();
    let mut writer = cluster.client(PEERS[0]);
    let mut said = Vec::new();
    loop {
        let reply = writer.query(redis::cmd("INCR").arg("hung")).await;
        assert!(matches!(reply, Ok(Value::Int(_))), "{reply:?}");
        let word = readyz(&cluster, NODE).await;
        let oldest = metric(&cluster, NODE, "apply_oldest_seconds")
            .await
            .unwrap();
        said.push((paused.elapsed(), word.clone(), oldest));
        if word == "backend_hung" {
            break;
        }
        // the store waits, so a client does too: nothing refuses it
        assert_eq!(word, "ready", "{said:?}\n{}", cluster.log_tail(NODE));
        assert!(
            oldest <= 30.0 && paused.elapsed() < Duration::from_secs(40),
            "{said:?}"
        );
        sleep(Duration::from_secs(1)).await;
    }
    println!("{said:?}");
    assert!(paused.elapsed() >= Duration::from_secs(30), "{said:?}");
    assert!(said.last().unwrap().2 > 30.0, "{said:?}");
    let queue = metric(&cluster, NODE, "apply_queue_slots").await.unwrap();
    assert!((1.0..1000.0).contains(&queue), "{queue}");
    assert_eq!(cluster.admin(NODE, "/livez").await.unwrap().0, 200);
    docker(&["unpause", &container]).expect("unpause");
    wait_word(&cluster, NODE, "ready").await;

    cluster
        .restart_backend_under_node(NODE)
        .await
        .expect("restart");
    wait_word(&cluster, NODE, "rebuilding").await;
    docker(&["pause", &container]).expect("pause");
    // what was under way has reached the node
    sleep(Duration::from_millis(500)).await;
    let progress = async || metric(&cluster, NODE, "rebuild_progress_age_seconds").await;
    let before = progress().await.expect("a replay runs");
    sleep(Duration::from_secs(4)).await;
    let after = progress().await.expect("a replay runs");
    println!("the age of the progress grew from {before} s to {after} s");
    assert!(after >= before + 4.0, "{before} {after}");
    assert_eq!(readyz(&cluster, NODE).await, "rebuilding");
    assert_eq!(cluster.admin(NODE, "/livez").await.unwrap().0, 200);
    docker(&["unpause", &container]).expect("unpause");
    wait_word(&cluster, NODE, "ready").await;
    assert_converged(&cluster).await;
}
