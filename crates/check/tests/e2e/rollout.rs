//! may a member be stopped now, and what becomes of a directory that is not the one log
//! of its id

use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use redis::Value;
use tokio::time::sleep;
use valkeyraft_check::cluster::{Cluster, ClusterOpts, READY_TIMEOUT};
use valkeyraft_check::supervisor::Supervised;

use super::{
    QUIESCE,
    admin::{refused, start_node, wait_word},
    assert_converged, lost_log, start,
};

async fn cluster() -> Cluster {
    let cluster = start(ClusterOpts {
        debug_faults: true,
        ..ClusterOpts::default()
    })
    .await;
    for node in 0..3 {
        wait_rollout(&cluster, node, "", "yes").await;
    }
    cluster
}

/// whether /rollout with this query says yes, and its text
async fn rollout(cluster: &Cluster, node: usize, query: &str) -> (bool, String) {
    let answer = cluster.admin(node, &format!("/rollout{query}")).await;
    let (code, text) = answer.expect("/rollout");
    assert_eq!(code, if text == "yes" { 200 } else { 503 }, "{text}");
    (code == 200, text)
}

/// waits for an answer that has this in it
pub(super) async fn wait_rollout(cluster: &Cluster, node: usize, query: &str, with: &str) {
    let asked = Instant::now();
    loop {
        let (_, text) = rollout(cluster, node, query).await;
        if text.contains(with) {
            return;
        }
        assert!(
            asked.elapsed() < READY_TIMEOUT,
            "node {node} never said {with}, but {text}\n{}",
            cluster.log_tail(node)
        );
        sleep(Duration::from_millis(5)).await;
    }
}

pub(super) async fn status(cluster: &Cluster, node: usize) -> String {
    let (code, text) = cluster.admin(node, "/status").await.expect("/status");
    assert_eq!(code, 200);
    text
}

/// a number of the node itself. its keys are sorted, so those of its peers come later
pub(super) fn number(status: &str, key: &str) -> u64 {
    field(status, key)
        .parse()
        .unwrap_or_else(|_| panic!("{key} in {status}"))
}

/// the text of a value that is no list and no object. a status without the key is a failure
pub(super) fn field<'a>(status: &'a str, key: &str) -> &'a str {
    let (_, rest) = status.split_once(&format!("\"{key}\":")).expect(key);
    &rest[..rest.find([',', '}']).expect("a value")]
}

pub(super) fn binary() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let bin = std::env::var_os("VR_BIN").unwrap_or_else(|| "target/release/valkeyraft".into());
    root.join(bin)
}

/// what `valkeyraft wal-info` says of the directory
pub(super) fn wal_info(dir: &Path) -> String {
    let mut command = Command::new(binary());
    let output = command.arg("wal-info").arg(dir).output().expect("wal-info");
    let text = String::from_utf8(output.stdout).expect("text");
    assert_eq!(output.status.code(), Some(0), "{text}");
    text
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops19_an_old_wal_copy_stays_rolled_back_after_restart() {
    let mut cluster = cluster().await;
    cluster.kill(0);
    let dir = cluster.dir().join("node0");
    let before = wal_info(&dir);
    let had = line(&before, "votes").parse::<u64>().unwrap();
    let saved = fs::read(lost_log::wal(&cluster, 0)).unwrap();
    cluster.restart(0).await.unwrap();
    cluster.settled(0..3).await.unwrap();
    let mut writer = cluster.client(0);
    for n in 0..12 {
        assert_eq!(
            writer.query(redis::cmd("SET").arg("rollback").arg(n)).await,
            Ok(Value::Okay)
        );
    }
    cluster.quiesce(QUIESCE).await.unwrap();
    // let the live peers hear a heartbeat of the newer WAL
    sleep(Duration::from_millis(3 * cluster.opts.heartbeat_ms)).await;
    cluster.kill(0);
    let full = wal_info(&dir);
    assert!(line(&full, "votes").parse::<u64>().unwrap() > had);
    fs::write(lost_log::wal(&cluster, 0), saved).unwrap();

    for restart in [false, true] {
        if restart {
            let path = cluster.dir().join("node0.toml");
            let mut config: toml::Table = fs::read_to_string(&path).unwrap().parse().unwrap();
            let absent = cluster.dir().join("missing.sock");
            config.insert(
                "backend_addr".into(),
                format!("unix:{}", absent.display()).into(),
            );
            fs::write(path, toml::to_string(&config).unwrap()).unwrap();
        }
        let log = cluster.log_len(0);
        start_node(&mut cluster, 0).await;
        wait_word(&cluster, 0, "rolled_back").await;
        cluster
            .wait_log_since(0, log, "move wal_dir aside", READY_TIMEOUT)
            .await
            .unwrap();
        let (_, metrics) = cluster.admin(0, "/metrics").await.unwrap();
        assert!(metrics.contains("valkeyraft_not_ready{role=\"data\",reason=\"rolled_back\"} 1"));
        refused(&cluster, 0, "CLUSTERDOWN ValkeyRaft has no quorum").await;
        let now = status(&cluster, 0).await;
        assert_eq!(number(&now, "had"), had);
        assert!(number(&now, "seen") > had);
        wait_rollout(&cluster, 1, "?without=0", "yes").await;
        cluster.terminate(0).unwrap();
        assert!(cluster.wait_exit(0, READY_TIMEOUT).await.unwrap().success());
        let stopped = wal_info(&dir);
        assert_eq!(line(&stopped, "votes"), had.to_string(), "{stopped}");
        assert!(
            line(&stopped, "rolled_back").contains("refused this log"),
            "{stopped}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops19_a_second_process_with_the_same_id_leaves_the_first_link_open() {
    let cluster = cluster().await;
    for id in [0, 2] {
        second_process(&cluster, id).await;
    }
}

async fn second_process(cluster: &Cluster, id: usize) {
    let path = cluster.dir().join("second.toml");
    let log = cluster.dir().join("second.log");
    let contents = fs::read_to_string(cluster.dir().join(format!("node{id}.toml"))).unwrap();
    let mut config: toml::Table = contents.parse().unwrap();
    config.remove("admin_addr");
    let listeners = ["client_addr", "peer_addr"].map(|key| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        config.insert(
            key.into(),
            listener.local_addr().unwrap().to_string().into(),
        );
        listener
    });
    // a copy of the log first, and then an empty directory
    let dir = cluster.dir().join("second");
    lost_log::copy_dir(cluster.dir().join(format!("node{id}")), dir.clone());
    let backend = valkeyraft_testbed::Kept::lease(&valkeyraft_testbed::profile().unwrap()).unwrap();
    config.insert("backend_addr".into(), backend.addr().into());
    config.insert("wal_dir".into(), dir.display().to_string().into());
    fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
    drop(listeners);
    for said in ["duplicate_id", "this id has lost its log"] {
        let mut command = Supervised::command(&binary()).unwrap();
        let logs = fs::File::create(&log).unwrap();
        command.arg("--config").arg(&path).stderr(logs);
        let mut second = Supervised::start(command, &[&backend.share().unwrap()]).unwrap();
        let start = Instant::now();
        while !fs::read_to_string(&log).unwrap().contains(said) {
            assert!(
                start.elapsed() < READY_TIMEOUT && second.try_wait().unwrap().is_none(),
                "{}",
                fs::read_to_string(&log).unwrap()
            );
            sleep(Duration::from_millis(10)).await;
        }
        for node in 0..3 {
            assert_eq!(rollout(cluster, node, "").await, (true, "yes".into()));
        }
        drop(second);
        fs::remove_dir_all(&dir).unwrap();
    }
    let reply = cluster
        .client(id)
        .query(redis::cmd("SET").arg("live-id").arg("kept"))
        .await;
    assert_eq!(reply, Ok(Value::Okay));
    assert_converged(cluster).await;
}

/// neither lower id knows where node 2 moved. the same wal comes back by dialing them
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops19_a_member_moves_to_another_peer_address() {
    let mut cluster = cluster().await;
    let path = cluster.dir().join("node2.toml");
    let mut config: toml::Table = fs::read_to_string(&path).unwrap().parse().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    config.insert(
        "peer_addr".into(),
        listener.local_addr().unwrap().to_string().into(),
    );
    fs::write(path, toml::to_string(&config).unwrap()).unwrap();
    drop(listener);
    cluster.restart(2).await.unwrap();
    for id in 0..3 {
        wait_rollout(&cluster, id, "", "yes").await;
    }
    let write = cluster
        .client(2)
        .query(redis::cmd("SET").arg("moved").arg("yes"))
        .await;
    assert_eq!(write, Ok(Value::Okay));
    assert_converged(&cluster).await;
}

fn line<'a>(text: &'a str, name: &str) -> &'a str {
    let mut found = text.lines().filter_map(|line| line.split_once(": "));
    let found = found.find(|(field, _)| *field == name);
    found.unwrap_or_else(|| panic!("no {name} in {text}")).1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops19_a_cut_link_stops_a_rollout_of_ready_nodes() {
    let mut cluster = cluster().await;
    let mut client = cluster.client(0);
    client.isolate(1).await.expect("isolate");
    let deaf = "without a word from some other voter";
    let pair = [
        (0, vec!["node 1 is without a link to this node".to_owned()]),
        (1, vec!["node 0 is without a link to this node".to_owned()]),
        // both of its links are good, and it is the one whose stop would end the service
        (
            2,
            [0, 1].map(|node| format!("node {node} is {deaf}")).into(),
        ),
    ];
    for (node, lines) in &pair {
        for line in lines {
            wait_rollout(&cluster, *node, "", line).await;
        }
    }
    let cut = Instant::now();
    while cut.elapsed() < Duration::from_millis(2 * cluster.opts.lease_ms) {
        for (node, lines) in &pair {
            let (yes, text) = rollout(&cluster, *node, "").await;
            assert!(
                !yes && lines.iter().all(|line| text.contains(line)),
                "{node}: {text}"
            );
            let ready = cluster.admin(*node, "/readyz").await.expect("/readyz");
            assert_eq!(ready, (200, "ready".into()), "node {node}");
        }
        sleep(Duration::from_millis(50)).await;
    }
    client.heal(None).await.expect("heal");
    for node in 0..3 {
        wait_rollout(&cluster, node, "", "yes").await;
    }

    // a node that is down, and the question for it. the other one may not be lost too
    cluster.kill(1);
    wait_rollout(&cluster, 0, "", "node 1 is without a link").await;
    wait_rollout(&cluster, 0, "?without=1", "yes").await;
    let both = rollout(&cluster, 0, "?without=1,2").await;
    assert_eq!(
        both,
        (
            false,
            "1 voters would be left of 3, and a majority is 2".into()
        )
    );
    let (yes, text) = rollout(&cluster, 0, "?without=2").await;
    assert!(!yes && text.contains("node 1 is without a link"), "{text}");
    start_node(&mut cluster, 1).await;
    for node in 0..3 {
        wait_rollout(&cluster, node, "", "yes").await;
    }
    assert_converged(&cluster).await;
}

/// a12: node 0 comes back with an empty directory. its id has lost its log, which it records and says, also after
/// another start. the others go on without it, and it is back as soon as it has its directory again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops19_an_empty_directory_under_a_voter_id_stays_lost() {
    const LOST: usize = 0;
    let mut cluster = cluster().await;
    let mut writer = cluster.client(1);
    let [used, aside] = ["node0", "node0-a"].map(|name| cluster.dir().join(name));
    cluster.kill(LOST);
    // the flags of a life end with its link. the core still counts the node for its lease, so without this rule a
    // script would stop the next one
    let killed = Instant::now();
    wait_rollout(&cluster, 1, "", "node 0 is ").await;
    let lease = Duration::from_millis(cluster.opts.lease_ms);
    assert!(killed.elapsed() < lease / 2, "{:?}", killed.elapsed());
    let uid = line(&wal_info(&used), "uid").to_owned();
    fs::rename(&used, &aside).unwrap();

    for restart in [false, true] {
        let log = cluster.log_len(LOST);
        start_node(&mut cluster, LOST).await;
        wait_word(&cluster, LOST, "lost_log").await;
        let told = format!("names uid {uid} for it");
        let told = cluster.wait_log_since(LOST, log, &told, READY_TIMEOUT);
        told.await.unwrap();
        refused(&cluster, LOST, "CLUSTERDOWN ValkeyRaft has no quorum").await;
        let now = status(&cluster, LOST).await;
        assert!(now.contains(&format!("\"named_uid\":\"{uid}\"")), "{now}");
        if !restart {
            // the first refusal ends the log, so perhaps only one of the two has seen its hello
            let why = "node 0 is without a link to this node: lost_log";
            let asked = Instant::now();
            while !rollout(&cluster, 1, "").await.1.contains(why)
                && !rollout(&cluster, 2, "").await.1.contains(why)
            {
                assert!(
                    asked.elapsed() < READY_TIMEOUT,
                    "{}",
                    cluster.log_tail(LOST)
                );
                sleep(Duration::from_millis(5)).await;
            }
        }
        wait_rollout(&cluster, 1, "?without=0", "yes").await;
        let reply = writer.query(redis::cmd("SET").arg("without").arg(1)).await;
        assert_eq!(reply, Ok(Value::Okay));
        cluster.terminate(LOST).unwrap();
        let exit = cluster.wait_exit(LOST, READY_TIMEOUT).await.unwrap();
        assert!(exit.success());
        let stopped = wal_info(&used);
        assert!(line(&stopped, "lost").contains(&uid), "{stopped}");
        assert_eq!(line(&stopped, "votes"), "0", "{stopped}");
    }

    fs::rename(&used, cluster.dir().join("node0-b")).unwrap();
    fs::rename(&aside, &used).unwrap();
    start_node(&mut cluster, LOST).await;
    for node in 0..3 {
        wait_rollout(&cluster, node, "", "yes").await;
    }
    assert_converged(&cluster).await;
}
