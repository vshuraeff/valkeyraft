use std::{
    fs,
    process::{Command, Output},
    time::{Duration, Instant},
};

use redis::Value;
use tokio::time::sleep;
use valkeyraft_check::{
    client::{CallError, Mode},
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT, Turn},
    converge,
};

use super::{
    QUIESCE,
    admin::{metric, wait_word},
    assert_converged,
    lifecycle::{backup, export, verified},
    membership::{add, comes, members, ring, serves_nobody, until_member},
    rollout::binary,
    save_backend, start, wait_evicted,
};

const VICTIM: usize = 0;
const THIRD: usize = 2;
const KEY: &str = "recovery:value";
const ACKNOWLEDGED: &str = "acknowledged";

/// with 1 down every quorum includes 2, also for a write through 0
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_recover_one_of_three() {
    let mut cluster = start(ClusterOpts {
        keep_log: true,
        ..ClusterOpts::default()
    })
    .await;
    let file = cluster.dir().join("node2.toml");
    let run = |accept: bool| {
        let mut cmd = Command::new(binary());
        cmd.args(["recover-one", "--config"])
            .arg(&file)
            .args(["--recovery-id", "one of three"]);
        if accept {
            cmd.arg("--accept-loss");
        }
        cmd.output().expect("recover-one")
    };
    let live = run(true);
    assert_eq!(live.status.code(), Some(1), "{live:?}");
    assert!(String::from_utf8_lossy(&live.stderr).contains("cannot lock"));

    // this write includes the survivor's own vote even with all three nodes up.
    quorum_set(&cluster, THIRD, KEY).await;
    cluster.kill(1);
    wait_evicted(&cluster, 1).await;
    count_quorum_writes(&cluster, [0, THIRD, 0, THIRD]).await;
    cluster.kill(0);
    // a kill can leave a torn tail, which requires an ordinary start and stop first
    cluster.terminate(2).unwrap();
    assert!(cluster.wait_exit(2, READY_TIMEOUT).await.unwrap().success());
    for node in 0..NODES {
        assert!(!cluster.is_running(node));
        save_backend(&cluster, node).await;
    }
    let old = wal_info(&cluster, THIRD);
    assert_eq!(report_field(&old, "base"), "0", "{old}");
    assert_eq!(report_field(&old, "members"), "0, 1, 2", "{old}");
    let dry = run(false);
    assert_eq!(dry.status.code(), Some(1), "{dry:?}");
    assert!(
        String::from_utf8_lossy(&dry.stderr).contains("nothing written"),
        "{dry:?}"
    );
    let plan = String::from_utf8_lossy(&dry.stdout);
    assert!(plan.contains("even acknowledged writes"), "{plan}");
    report_field(&plan, "missing slots below it")
        .parse::<u64>()
        .unwrap();
    assert_eq!(report_field(&plan, "ids to remove"), "[0, 1]", "{plan}");
    assert_ne!(report_field(&plan, "last held slot"), "none", "{plan}");
    assert_eq!(wal_info(&cluster, THIRD), old, "dry run changed the WAL");

    let began = Instant::now();
    let done = run(true);
    assert!(done.status.success(), "{done:?}");
    assert!(done.stdout.starts_with(&dry.stdout));
    let text = wal_info(&cluster, THIRD);
    assert_eq!(report_field(&text, "members"), "2", "{text}");
    let slot = report_field(&text, "recovery")
        .strip_prefix("slot ")
        .expect("recovery slot");
    let lineage = report_field(&text, "lineage");
    assert!(
        String::from_utf8_lossy(&done.stdout)
            .contains(&format!("New lineage {lineage} at slot {slot}"))
    );
    assert_ne!(report_field(&old, "lineage"), lineage);

    let backups = export(&cluster, THIRD);
    start_sole_voter(&mut cluster, THIRD, lineage).await;
    assert_written(&cluster, THIRD, KEY).await;
    assert_counts(&cluster, THIRD).await;
    let mut client = cluster.client(THIRD);
    let saved = backup(&mut client, "recovered").await.unwrap();
    let checked = verified(&backups.join(&saved["name"]));
    assert_eq!(report_field(&checked, "lineage"), lineage);
    assert_eq!(report_field(&checked, "slot"), saved["slot"]);

    // a learner needs a base of the new lineage, even with the log from slot zero.
    assert_eq!(client.info().await.unwrap().num("log_first_slot"), Some(0));
    let voters = expand_to_three(&mut cluster, THIRD, lineage, "recover-one", began).await;
    for node in voters {
        assert_written(&cluster, node, KEY).await;
        assert_counts(&cluster, node).await;
    }
}

pub(super) async fn count_quorum_writes(cluster: &Cluster, origins: [usize; 4]) {
    let writers = origins
        .into_iter()
        .enumerate()
        .map(|(writer, node)| {
            let mut client = cluster.client(node).with_mode(Mode::Quorum);
            tokio::spawn(async move {
                for n in 1..=32 {
                    let got: i64 = client
                        .query_as(redis::cmd("INCR").arg(counter(writer)))
                        .await
                        .unwrap();
                    assert_eq!(got, n, "node {node}, counter {writer}");
                }
            })
        })
        .collect();
    super::join(writers).await;
}

fn counter(writer: usize) -> String {
    format!("last:{writer}")
}

pub(super) async fn assert_counts(cluster: &Cluster, node: usize) {
    let mut client = cluster.client(node);
    for writer in 0..4 {
        let count: i64 = client
            .query_as(redis::cmd("GET").arg(counter(writer)))
            .await
            .unwrap();
        assert_eq!(count, 32, "node {node}, counter {writer}");
    }
}

pub(super) fn report_field<'a>(report: &'a str, name: &str) -> &'a str {
    let prefix = format!("{name}: ");
    report
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("{prefix}missing in {report}"))
}

pub(super) fn wal_info(cluster: &Cluster, node: usize) -> String {
    let output = Command::new(binary())
        .arg("wal-info")
        .arg(cluster.dir().join(format!("node{node}")))
        .output()
        .expect("wal-info");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn probe(cluster: &Cluster, node: usize, question: &str) -> Output {
    Command::new(binary())
        .args(["probe", question, "--config"])
        .arg(cluster.dir().join(format!("node{node}.toml")))
        .output()
        .expect("probe")
}

fn probe_ready(cluster: &Cluster, node: usize, code: i32, word: &str) {
    let output = probe(cluster, node, "ready");
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), word);
}

fn probe_status(cluster: &Cluster, node: usize) -> String {
    let output = probe(cluster, node, "status");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn ready_voter(cluster: &Cluster, node: usize, lineage: &str) {
    probe_ready(cluster, node, 0, "ready");
    let status = probe_status(cluster, node);
    let (_, born) = status.split_once("\"born\":").expect("born");
    assert!(born.starts_with("true,"), "{status}");
    assert!(
        status.contains(&format!("\"lineage\":\"{lineage}\"")),
        "{status}"
    );
}

async fn table(cluster: &Cluster, node: usize, voters: &[usize]) {
    let lines = members(cluster, node).await;
    let voters = voters
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(",");
    for field in [format!("voters={voters}"), "pending_ring=none".into()] {
        assert!(
            lines[0].split_whitespace().any(|part| part == field),
            "{lines:?}"
        );
    }
}

pub(super) async fn start_sole_voter(cluster: &mut Cluster, node: usize, lineage: &str) {
    cluster.start_node(node).unwrap();
    cluster.wait_ready(node, READY_TIMEOUT).await.unwrap();
    ready_voter(cluster, node, lineage);
    table(cluster, node, &[node]).await;
}

async fn quorum_set(cluster: &Cluster, node: usize, key: &str) {
    let answer = cluster
        .client(node)
        .with_mode(Mode::Quorum)
        .query(redis::cmd("SET").arg(key).arg(ACKNOWLEDGED))
        .await;
    assert_eq!(answer, Ok(Value::Okay), "node {node}, key {key}");
}

async fn assert_written(cluster: &Cluster, node: usize, key: &str) {
    let value: String = cluster
        .client(node)
        .query_as(redis::cmd("GET").arg(key))
        .await
        .unwrap();
    assert_eq!(value, ACKNOWLEDGED, "node {node}, key {key}");
}

async fn refuse_stale(cluster: &mut Cluster, voter: usize, old: usize) {
    let before = members(cluster, voter).await;
    let votes = metric(cluster, voter, "quorum_votes").await.expect("votes");
    let from = cluster.log_len(old);
    cluster.start_node(old).unwrap();
    let refused = format!("peer={voter} reason=\"unknown_id\"");
    cluster
        .wait_log_since(old, from, &refused, READY_TIMEOUT)
        .await
        .unwrap();
    let started = Instant::now();
    loop {
        let status = probe_status(cluster, old);
        if status.contains("\"refused\":\"unknown_id\"") {
            break;
        }
        assert!(started.elapsed() < READY_TIMEOUT, "{status}");
        sleep(Duration::from_millis(50)).await;
    }
    let (code, word) = cluster.admin(old, "/readyz").await.unwrap();
    assert_eq!(code, 503, "old node {old}: {word}");
    let mut client = cluster.client(old);
    let (mut get, mut set) = (redis::cmd("GET"), redis::cmd("SET"));
    for cmd in [get.arg(KEY), set.arg("stale:write").arg(old)] {
        let result = client.query(cmd).await;
        assert!(
            matches!(&result, Err(CallError::Failed(text) | CallError::Unknown(text))
                if text.starts_with("LOADING") || text.starts_with("CLUSTERDOWN")),
            "old node {old}: {result:?}"
        );
    }
    assert_eq!(members(cluster, voter).await[0], before[0]);
    assert_eq!(metric(cluster, voter, "quorum_votes").await, Some(votes));
    println!("old node {old} refused with unknown_id, readyz={word}, quorum_votes={votes}");
    cluster.kill(old);
}

pub(super) async fn expand_to_three(
    cluster: &mut Cluster,
    survivor: usize,
    lineage: &str,
    command: &str,
    began: Instant,
) -> [usize; 3] {
    let final_voters = [survivor, NODES, NODES + 1];
    let keys = ["rebuilt:single", "rebuilt:first", "rebuilt:second"];
    cluster.settled([survivor]).await.unwrap();
    quorum_set(cluster, survivor, keys[0]).await;
    let stale = (0..NODES).filter(|&node| node != survivor);
    for (step, old) in (1..).zip(stale) {
        let lines = members(cluster, survivor).await;
        let next: usize = lines[0]
            .split_whitespace()
            .find_map(|part| part.strip_prefix("next_node_id="))
            .expect("next_node_id")
            .parse()
            .unwrap();
        let learner = comes(cluster).await;
        assert_eq!(cluster.id(learner), next);
        assert_eq!(learner, final_voters[step]);
        probe_ready(cluster, learner, 1, "not_added");
        add(cluster, survivor, next).await;
        wait_word(cluster, learner, "learner").await;
        until_member(cluster, survivor, next, &["state=learner", "lag=0"]).await;
        assert_eq!(
            cluster
                .log(learner)
                .matches("event=\"base_installed\" next=")
                .count(),
            1
        );
        serves_nobody(cluster, learner, KEY).await;

        // keep the original WAL even when starting the second old id on an empty directory.
        if step == 2 {
            let wal = cluster.dir().join(format!("node{old}"));
            fs::rename(wal, cluster.dir().join(format!("node{old}-original"))).unwrap();
        }
        refuse_stale(cluster, survivor, old).await;

        let status = probe_status(cluster, learner);
        let (_, uid) = status.rsplit_once("\"uid\":\"").expect("learner uid");
        let uid = uid.split_once('"').unwrap().0;
        let status = probe_status(cluster, survivor);
        let peer = format!("\"id\":{next},");
        let (_, peers) = status.split_once("\"peers\":[").expect("peers");
        let (peers, _) = peers.split_once("],").expect("end of peers");
        let (_, peer_status) = peers.split_once(&peer).expect("learner peer");
        let peer_status = peer_status.split("\"id\":").next().unwrap();
        assert!(
            peer_status.contains(&format!("\"uid\":\"{uid}\"")),
            "{status}"
        );

        let promoted = ring(cluster, survivor, &format!("PROMOTE {next}")).await;
        assert!(
            promoted.starts_with("OK epoch ") && !promoted.contains("warning"),
            "{promoted}"
        );
        cluster.wait_ready(learner, READY_TIMEOUT).await.unwrap();
        ready_voter(cluster, learner, lineage);
        table(cluster, survivor, &final_voters[..=step]).await;
        if step == 2 {
            for node in final_voters[..step].iter().copied() {
                cluster.wait_ready(node, READY_TIMEOUT).await.unwrap();
            }
            println!(
                "{command} to three ready voters: {} ms",
                began.elapsed().as_millis()
            );
        }
        cluster.settled([learner]).await.unwrap();
        quorum_set(cluster, learner, keys[step]).await;
    }

    cluster.quiesce(QUIESCE).await.unwrap();
    for voter in final_voters {
        ready_voter(cluster, voter, lineage);
        table(cluster, voter, &final_voters).await;
        for key in keys {
            assert_written(cluster, voter, key).await;
        }
        let stale: Option<String> = cluster
            .client(voter)
            .query_as(redis::cmd("GET").arg("stale:write"))
            .await
            .unwrap();
        assert_eq!(stale, None, "node {voter}");
    }
    let addrs = cluster.backend_addrs();
    let ring = converge::compare(&final_voters.map(|node| addrs[node].clone()))
        .await
        .unwrap();
    assert!(ring.equal(), "{ring}");
    println!("{ring}");
    final_voters
}

async fn acknowledge(cluster: &Cluster, mode: Mode) {
    let reply = cluster
        .client(VICTIM)
        .with_mode(mode)
        .query(redis::cmd("SET").arg(KEY).arg(ACKNOWLEDGED))
        .await
        .unwrap_or_else(|e| panic!("{mode} SET before recovery: {e}"));
    assert_eq!(reply, Value::Okay);
}

async fn empty_backend(cluster: &Cluster) {
    cluster
        .restart_backend(VICTIM)
        .await
        .expect("restart nonpersistent backend");
    let backend = converge::snapshot(&cluster.backend_addrs()[VICTIM])
        .await
        .expect("inspect restarted backend");
    assert_eq!(backend.keys, 0);
    assert_eq!(backend.marker, None);
}

async fn assert_replayed(cluster: &Cluster) {
    // do not insert an ordered barrier before checking the first read after readiness
    let reply: Option<String> = cluster
        .client(VICTIM)
        .query_as(redis::cmd("GET").arg(KEY))
        .await
        .expect("GET on recovered node");
    assert_eq!(reply.as_deref(), Some(ACKNOWLEDGED));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a8_replays_to_an_empty_backend() {
    let mut cluster = start(ClusterOpts::default()).await;
    acknowledge(&cluster, Mode::Full).await;

    cluster.kill(VICTIM);
    empty_backend(&cluster).await;
    cluster
        .restart(VICTIM)
        .await
        .expect("restart node with its WAL");
    assert_replayed(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a8_rebuilds_a_backend_with_a_pending_marker() {
    let mut cluster = start(ClusterOpts::default()).await;
    acknowledge(&cluster, Mode::Full).await;
    cluster.kill(VICTIM);
    leave_pending(&cluster, VICTIM).await;

    cluster
        .restart(VICTIM)
        .await
        .expect("restart with pending marker");
    assert_replayed(&cluster).await;
}

/// model an interrupted publication on a disposable backend with the frontend stopped
pub(super) async fn leave_pending(cluster: &Cluster, node: usize) {
    let mut backend = cluster.backend(node);
    backend
        .query(redis::cmd("CLIENT").arg("IMPORT-SOURCE").arg("ON"))
        .await
        .expect("enable import source");
    for (db, key, value) in [(16, converge::MARKER, "pending"), (0, KEY, "unverified")] {
        backend
            .query(redis::cmd("SELECT").arg(db))
            .await
            .expect("select backend db");
        let reply = backend
            .query(redis::cmd("SET").arg(key).arg(value))
            .await
            .expect("seed interrupted backend state");
        assert_eq!(reply, Value::Okay);
    }
}

/// a3: each node has more bytes of open writes than a peer link holds (64 MiB) when its links come back.
/// with all of them at once a link closed, came up and closed again for ever. now no link closes for that
/// reason, and no node loses its quorum again.
///
/// the first new write waits for the whole backlog, 216 writes of 1 MiB. a healthy ring does 34 to 80 of them
/// in a second on the host of the tests, as fast as its disk is, so 3 to 7 s; one binary took 1 to 10 s there.
/// a red bound on a slow disk says little; a full link or a lost quorum is a fault of the node
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a3_links_come_back_with_more_open_writes_than_they_hold() {
    const WRITES: usize = 72;
    const LINK_MIB: i64 = 64;
    // not less: 5 s measured the disk. a node that sends everything at once has no quorum after 20 s either
    const BACK: Duration = Duration::from_secs(20);
    // how long each frame is on its way when the writes come, and so the time that the nodes have to take them: no
    // proposal reaches a peer earlier, and the cut comes before. after a cut they have one lease (1.5 s), since a
    // node without a quorum takes no write, and at 4 MiB in a round with one sync a slow disk needs more
    const LATE: Duration = Duration::from_secs(6);
    // the delay grows by this. the frames are late and not lost: heartbeats stay away for one step, which is
    // shorter than the lease, and then come as often as before. so the lease holds through all of it
    const STEP: Duration = Duration::from_millis(500);
    const LOST: &str = "peer links reopened: peer quorum lost";
    let cluster = start(ClusterOpts {
        debug_faults: true,
        turn: Turn::Alone,
        ..ClusterOpts::default()
    })
    .await;
    // signed in before the cut
    let mut control: Vec<_> = (0..NODES).map(|i| cluster.client(i)).collect();
    let mut writers: Vec<_> = (0..WRITES * NODES)
        .map(|id| cluster.client(id % NODES))
        .collect();
    for client in control.iter_mut().chain(&mut writers) {
        assert!(client.ping().await);
    }
    let peers = |node| (0..NODES).filter(move |peer| *peer != node);
    let mut late = Duration::ZERO;
    while late < LATE {
        late += STEP;
        for (node, client) in control.iter_mut().enumerate() {
            for peer in peers(node) {
                let ms = late.as_millis() as u64;
                client.delay(peer, ms).await.expect("delay");
            }
        }
        // nothing arrives for one step, and then heartbeats do before the next one
        sleep(STEP + Duration::from_millis(200)).await;
    }
    let began = Instant::now();
    let writes = writers.into_iter().enumerate().map(|(id, mut client)| {
        tokio::spawn(async move {
            let mut set = redis::cmd("SET");
            set.arg(format!("large:{id}")).arg(vec![b'x'; 1 << 20]);
            client.query(&set).await
        })
    });
    let writes: Vec<_> = writes.collect();
    // what a node proposed and nobody chose is what it has to send again
    for (node, client) in control.iter_mut().enumerate() {
        loop {
            let info = client.info().await.expect("RING INFO");
            let [proposed, chosen] = ["proposed_total", "chosen_total"].map(|key| info.num(key));
            let open = proposed.zip(chosen).map(|(all, chosen)| all - chosen);
            if open > Some(LINK_MIB) {
                break;
            }
            assert!(
                began.elapsed() < LATE,
                "node {node} has {open:?} open writes"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }
    let cuts: Vec<usize> = (0..NODES).map(|node| cluster.log_len(node)).collect();
    for (node, client) in control.iter_mut().enumerate() {
        for peer in peers(node) {
            client.isolate(peer).await.expect("isolate");
        }
    }
    let filled = began.elapsed();
    println!("a3: cut {filled:?} after the first write");
    assert!(filled < LATE, "a proposal arrived before the cut");
    for (node, &cut) in cuts.iter().enumerate() {
        let log = cluster.log(node);
        assert!(!log[..cut].contains(LOST), "node {node} before the cut");
        // so a count of 0 after the heal is no matter of the words
        let lost = cluster.wait_log_since(node, cut, LOST, BACK).await;
        lost.expect("the cut takes the quorum");
    }
    for (node, client) in control.iter_mut().enumerate() {
        for peer in peers(node) {
            client.delay(peer, 0).await.expect("no delay");
        }
    }
    let marks: Vec<usize> = (0..NODES).map(|node| cluster.log_len(node)).collect();
    for client in &mut control {
        client.heal(None).await.expect("heal");
    }
    let healed = Instant::now();
    let mut back = Vec::new();
    for (node, client) in control.iter_mut().enumerate() {
        let mut set = redis::cmd("SET");
        set.arg(format!("after:{node}")).arg("1");
        let written = async {
            while let Err(e) = client.query(&set).await {
                println!("a3: node {node} takes no write yet: {e}");
                sleep(Duration::from_millis(100)).await;
            }
        };
        // the bound is that of the reply, and one that comes late is as red as none
        let left = BACK.saturating_sub(healed.elapsed());
        let written = tokio::time::timeout(left, written).await;
        assert!(written.is_ok(), "node {node} takes no write in {BACK:?}");
        back.push(healed.elapsed());
    }
    // the cut can leave the outcome of a write open, but no node may refuse one that it took
    let (mut done, mut unclear, mut refused) = (0, 0, Vec::new());
    for write in writes {
        match write.await.expect("writer") {
            Ok(_) => done += 1,
            Err(CallError::Unknown(_)) => unclear += 1,
            Err(CallError::Failed(e)) => refused.push(e),
        }
    }
    println!(
        "a3: {done} writes done, {unclear} unclear, {} refused",
        refused.len()
    );
    assert_eq!(refused, Vec::<String>::new());
    // a send also fails on a link that the other end has closed, so both words count
    let count = |words: [&str; 2]| -> Vec<usize> {
        let logs = (0..NODES).map(|node| {
            let log = &cluster.log(node)[marks[node]..];
            let lines = log.lines();
            lines
                .filter(|l| words.iter().all(|w| l.contains(w)))
                .count()
        });
        logs.collect()
    };
    println!(
        "a3: first writes after {back:?}, links up {:?}, all links reopened by the node {:?}",
        count(["peer link up", ""]),
        count(["peer links reopened", ""])
    );
    let full = count(["peer send failed", "budget exhausted"]);
    assert_eq!(full, [0; NODES], "a link was full");
    let lost = count([LOST, ""]);
    assert_eq!(lost, [0; NODES], "a node lost its quorum after the heal");
    assert_converged(&cluster).await;
}

/// C9: another valkey answers at the address, with keys and a function library of somebody else. the node keeps
/// it as it is and says so where nobody has signed in yet. the procedure for an operator lets the node build
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c9_keeps_the_data_of_somebody_else_until_an_operator_empties_the_backend() {
    let mut cluster = start(ClusterOpts::default()).await;
    acknowledge(&cluster, Mode::Full).await;
    cluster.kill(VICTIM);
    empty_backend(&cluster).await;
    let mut backend = cluster.backend(VICTIM);
    let mut ask = async |line: &str| {
        let mut words = line.split(' ');
        let mut command = redis::cmd(words.next().unwrap());
        command.arg(words.collect::<Vec<_>>());
        let reply = backend.query(&command).await;
        reply.unwrap_or_else(|error| panic!("{line}: {error}"))
    };
    ask("CLIENT IMPORT-SOURCE ON").await;
    ask("MSET owner:1 a owner:2 b owner:3 c").await;
    let library = "#!lua name=oldlib\nserver.register_function('old', function() return 1 end)";
    let mut load = redis::cmd("FUNCTION");
    load.arg("LOAD").arg(library);
    let loaded = cluster.backend(VICTIM).query(&load).await;
    loaded.expect("load the library of somebody else");
    let held = [
        ask("DEBUG DIGEST").await,
        ask("FUNCTION LIST WITHCODE").await,
        ask("CONFIG GET save").await,
        ask("LASTSAVE").await,
    ];

    let boot = cluster.log_len(VICTIM);
    cluster.start_node(VICTIM).expect("start beside the data");
    let log = cluster
        .wait_log_since(VICTIM, boot, "event=\"foreign_data\"", READY_TIMEOUT)
        .await
        .unwrap_or_else(|error| panic!("the node never named the data: {error}"));
    assert!(log.contains("keys=3") && log.contains("oldlib"), "{log}");
    let shown = async || {
        let (_, status) = cluster.admin(VICTIM, "/status").await.expect("/status");
        status
    };
    let asked = Instant::now();
    while !shown().await.contains("\"reason\":\"foreign_data\"") {
        assert!(asked.elapsed() < READY_TIMEOUT, "{}", shown().await);
        sleep(Duration::from_millis(20)).await;
    }
    let foreign = "\"foreign\":{\"keys\":3,\"libraries\":[\"oldlib\"]}";
    let status = shown().await;
    assert!(status.contains(foreign), "{status}");
    // the others go on, and their slots release nothing
    let reply = cluster
        .client(THIRD)
        .query(redis::cmd("SET").arg("other").arg("x"))
        .await;
    assert_eq!(reply.expect("write beside the node"), Value::Okay);
    // some looks, each half a second after the one before
    sleep(Duration::from_secs(2)).await;
    let refused = cluster.client(VICTIM).info().await;
    assert!(matches!(refused, Err(e) if e.to_string().contains("LOADING")));
    assert!(shown().await.contains(foreign));
    let now = [
        ask("DEBUG DIGEST").await,
        ask("FUNCTION LIST WITHCODE").await,
        ask("CONFIG GET save").await,
        ask("LASTSAVE").await,
    ];
    assert_eq!(now, held, "the node changed the backend");

    // the procedure of C9 for a process that stays
    cluster.kill(VICTIM);
    ask("CONFIG SET save ").await;
    for line in [
        "FLUSHALL SYNC",
        "FUNCTION FLUSH SYNC",
        "SCRIPT FLUSH SYNC",
        "SLOWLOG RESET",
        "COMMANDLOG RESET large-request",
        "COMMANDLOG RESET large-reply",
        "HOTKEYS RESET",
    ] {
        assert_eq!(ask(line).await, Value::Okay, "{line}");
    }
    let began = Instant::now();
    cluster
        .restart(VICTIM)
        .await
        .expect("start over the emptied backend");
    println!("ready over the emptied backend in {:?}", began.elapsed());
    assert!(began.elapsed() < Duration::from_secs(10));
    assert_replayed(&cluster).await;
    assert_eq!(ask("FUNCTION LIST").await, Value::Array(Vec::new()));
    let left = ask("EXISTS owner:1 owner:2 owner:3").await;
    assert_eq!(left, Value::Int(0));
}

async fn full_view(cluster: &Cluster) {
    let deadline = Instant::now() + READY_TIMEOUT;
    for i in 0..3 {
        let mut client = cluster.client(i);
        loop {
            let view = client.info().await.unwrap().view();
            if view == [0, 1, 2] {
                break;
            }
            assert!(Instant::now() < deadline, "node {i} stays in {view:?}");
            sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn wal_rotation_survives_two_stops() {
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        reap_interval_ms: 0,
        log_filter: Some("info".into()),
        ..ClusterOpts::default()
    })
    .await;
    let began = Instant::now();
    cluster.settled(0..3).await.unwrap();
    full_view(&cluster).await;
    let log = cluster.log_len(THIRD);
    let mut client = cluster.client(THIRD).with_mode(Mode::Quorum);
    let payload = vec![b'x'; 1 << 20];
    let mut acknowledged = 0;
    let mut write = async || {
        assert!(
            acknowledged < 256 && began.elapsed() < Duration::from_secs(180),
            "rotation stalled after {acknowledged} writes"
        );
        let key = format!("rotation:{acknowledged}");
        let reply = client
            .query(redis::cmd("SET").arg(&key).arg(payload.as_slice()))
            .await
            .unwrap_or_else(|e| panic!("{key} lost its reply: {e}"));
        assert_eq!(reply, Value::Okay);
        acknowledged += 1;
    };
    for (victim, point) in [(0, "after-segment-rename"), (1, "after-active-sync")] {
        let from = cluster.log_len(victim);
        cluster.client(victim).failpoint(point, 1).await.unwrap();
        let fired = format!("failpoint {point} fired");
        while !cluster.log(victim)[from..].contains(&fired) {
            write().await;
        }
        assert!(
            !cluster
                .wait_exit(victim, READY_TIMEOUT)
                .await
                .unwrap()
                .success()
        );
        super::wait_evicted(&cluster, victim).await;
        write().await;
        cluster.restart(victim).await.unwrap();
        cluster.settled(0..3).await.unwrap();
        full_view(&cluster).await;
    }
    // no node cuts yet. segment 2 means that both earlier ones are closed.
    while !(0..3).all(|i| {
        cluster
            .dir()
            .join(format!("node{i}/log/0000000000000002.seg"))
            .is_file()
    }) {
        write().await;
    }
    cluster.quiesce(super::QUIESCE).await.unwrap();
    let text = cluster.log(THIRD);
    let changes: Vec<_> = text[log..]
        .lines()
        .filter(|line| line.contains("event=\"view\""))
        .collect();
    let expected = ["{1, 2}", "{0, 1, 2}", "{0, 2}", "{0, 1, 2}"];
    assert_eq!(changes.len(), expected.len(), "{changes:?}");
    for (change, view) in changes.iter().zip(expected) {
        assert!(change.contains(&format!("view={view}")), "{change}");
    }
    let before = converge::compare(&cluster.backend_addrs()).await.unwrap();
    assert!(before.equal(), "{before}");
    assert_eq!(before.0[0].keys, acknowledged);
    for i in 0..3 {
        cluster.kill(i);
    }
    for i in 0..3 {
        cluster.start_node(i).unwrap();
    }
    for i in 0..3 {
        cluster.wait_ready(i, READY_TIMEOUT).await.unwrap();
    }
    // a new RING SYNC would move the marker included in DEBUG DIGEST
    let after = converge::compare(&cluster.backend_addrs()).await.unwrap();
    assert!(after.equal(), "{after}");
    assert_eq!(after.0[0].keys, acknowledged);
    assert_eq!(before.0[0].digest, after.0[0].digest);
    full_view(&cluster).await;
    println!(
        "{acknowledged} writes of 1 MiB in {:?}\n{after}",
        began.elapsed()
    );
}
