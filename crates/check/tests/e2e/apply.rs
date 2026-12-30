use std::time::{Duration, Instant};

use redis::Value;
use valkeyraft_check::{
    cluster::{Cluster, ClusterOpts, NODES, Turn},
    workload,
};

use super::{QUIESCE, assert_converged, start};

const NEEDED: usize = 1;
const AUDIT: usize = 2;
const MODES: [&str; NODES] = ["always", "needed", "audit"];

async fn check_cluster(cluster: &Cluster, phase: &str) {
    println!("mixed cluster {phase}");
    assert_converged(cluster).await;
    for (node, mode) in MODES.into_iter().enumerate() {
        let info = cluster.client(node).info().await.expect("RING INFO");
        assert_eq!(
            info.0.get("apply_reaps").map(String::as_str),
            Some(mode),
            "{phase}, node {node}"
        );
        let needed_from = &info.0["apply_needed_from"];
        if node == NEEDED {
            assert!(
                needed_from.parse::<u64>().is_ok(),
                "{phase}, node {node}: expected a slot, got {needed_from}"
            );
        } else {
            assert_eq!(needed_from, "none", "{phase}, node {node}");
        }
        assert_eq!(
            info.num("apply_audit_findings_total"),
            Some(0),
            "{phase}, node {node}"
        );
        let metrics = cluster.admin(node, "/metrics").await.expect("/metrics").1;
        for (name, series) in [
            ("reaps_run", "reaps_total{result=\"run\"}"),
            ("reaps_left_out", "reaps_total{result=\"left_out\"}"),
            ("windows_left_out", "windows_total{first=\"left_out\"}"),
            ("windows_command", "windows_total{first=\"command\"}"),
            ("windows_not_asked", "windows_total{first=\"not_asked\"}"),
            ("windows_due", "windows_total{first=\"due\"}"),
            ("look_errors", "look_errors_total"),
        ] {
            let count = &info.0[&format!("apply_{name}_total")];
            let line = format!("valkeyraft_apply_{series} {count}");
            assert!(metrics.lines().any(|l| l == line), "{phase}: no {line}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn mixed_cluster() {
    let mut cluster = start(ClusterOpts {
        apply_reaps: Some(MODES),
        private_backends: &[NEEDED, AUDIT],
        keep_log: true,
        log_filter: Some("info".into()),
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;

    let tasks: Vec<_> = (0..4 * NODES)
        .map(|id| {
            let node = id % NODES;
            let mut client = cluster.client(node);
            tokio::spawn(async move {
                // require these commands on every node even if the random load runs slowly.
                let source = format!("apply:src:{id}");
                let target = format!("apply:dst:{id}");
                let mut pipe = redis::pipe();
                pipe.atomic()
                    .cmd("INCREX")
                    .arg(format!("apply:num:{id}"))
                    .arg(&["PX", "300000"])
                    .cmd("RPUSH")
                    .arg(&[source.as_str(), "item"])
                    .cmd("LMOVE")
                    .arg(&[source.as_str(), target.as_str(), "LEFT", "RIGHT"])
                    .cmd("PEXPIRE")
                    .arg(&[target.as_str(), "300000"]);
                let reply = client
                    .query_pipe(&pipe)
                    .await
                    .expect("INCREX and LMOVE transaction");
                assert!(
                    matches!(&reply, Value::Array(values) if values.last() == Some(&Value::Int(1))),
                    "node {node}: expected an expiry on the LMOVE destination, got {reply:?}"
                );
                workload::mixed(client, id as u64, Instant::now() + Duration::from_secs(5)).await
            })
        })
        .collect();
    for (id, task) in tasks.into_iter().enumerate() {
        task.await
            .expect("mixed workload task")
            .require(5)
            .unwrap_or_else(|e| panic!("client {id}: {e}"));
    }
    check_cluster(&cluster, "before faults").await;

    for node in [NEEDED, AUDIT] {
        let info = cluster.client(node).info().await.unwrap();
        let windows = info.num("apply_windows_left_out_total").unwrap();
        println!(
            "before faults node={node} mode={} windows={windows}",
            MODES[node]
        );
        assert!(
            windows > 0,
            "node {node} never spared or audited first reaps"
        );
    }

    // keep writes in flight on the surviving node through both faults.
    let mut origin = cluster.client(0).with_timeout(QUIESCE);
    let (sent, mut progress) = tokio::sync::watch::channel(());
    let writer = tokio::spawn(async move {
        let mut pipe = redis::pipe();
        for i in 0..32 {
            pipe.cmd("INCR").arg(format!("apply:fault:{i}"));
        }
        loop {
            let reply = origin
                .query_pipe(&pipe)
                .await
                .expect("writes during faults");
            assert!(matches!(reply, Value::Array(v) if v.len() == pipe.len()
                && v.iter().all(|r| matches!(r, Value::Int(_)))));
            if sent.send(()).is_err() {
                break;
            }
        }
    });
    progress.changed().await.unwrap();
    cluster.kill(NEEDED);
    progress.mark_unchanged();
    // the first batch can have started before the kill.
    progress.changed().await.unwrap();
    progress.changed().await.unwrap();
    cluster.start_node(NEEDED).unwrap();
    cluster.wait_ready(NEEDED, QUIESCE).await.unwrap();
    cluster.restart_backend_under_node(AUDIT).await.unwrap();
    progress.mark_unchanged();
    progress.changed().await.unwrap();
    drop(progress);
    writer.await.unwrap();
    check_cluster(&cluster, "after faults under load").await;

    let mut node = cluster.client(NEEDED);
    let before = node.info().await.unwrap();
    let from = cluster.log_len(NEEDED);
    cluster.restart_backend_under_node(NEEDED).await.unwrap();
    check_cluster(&cluster, "after needed rebuild").await;
    cluster
        .wait_log_since(
            NEEDED,
            from,
            "event=\"backend_replay\" first_slot=0 ",
            QUIESCE,
        )
        .await
        .unwrap();
    let after = node.info().await.unwrap();
    assert_eq!(after.0["apply_needed_from"], "0");
    let key = "apply_windows_left_out_total";
    assert!(after.num(key).unwrap() > before.num(key).unwrap());
}

// the short cases use the same drivers as the opt-in measurements.
fn median(values: &mut [f64]) -> f64 {
    values.sort_unstable_by(f64::total_cmp);
    let mid = values.len() / 2;
    (values[(values.len() - 1) / 2] + values[mid]) / 2.0
}

#[derive(Clone, Copy, Debug)]
enum Log {
    Set,
    Incr,
    Ttl,
    Increx,
    Due(usize),
}

async fn fill_log(cluster: &Cluster, log: Log, entries: usize) {
    let mut client = cluster.client(1).with_timeout(QUIESCE);
    let mut pipe = redis::pipe();
    // end a pipeline at the short deadline. the next command must see the key gone.
    for i in 0..entries {
        let key = format!("pa:{i}");
        let expires = matches!(log, Log::Due(n) if i % n == 0);
        match log {
            Log::Due(_) if expires => {
                pipe.cmd("SET").arg(key).arg("expires").arg("PX").arg(1);
            }
            Log::Due(n) if i % n == 1 => {
                pipe.cmd("INCR").arg(format!("pa:{}", i - 1));
            }
            Log::Incr => {
                pipe.cmd("INCR").arg(key);
            }
            Log::Increx if i % 64 == 63 => {
                pipe.cmd("INCREX").arg(key).arg("BYINT").arg(1);
            }
            _ => {
                pipe.cmd("SET").arg(key).arg("0123456789abcdef");
                if matches!(log, Log::Ttl) {
                    pipe.arg("EX").arg(100_000);
                }
            }
        }
        if expires || pipe.len() == 256 || i + 1 == entries {
            let result = client.query_pipe(&pipe).await.expect("fill the log");
            let redis::Value::Array(replies) = result else {
                panic!("pipeline at {i}: {result:?}");
            };
            assert_eq!(replies.len(), pipe.len());
            assert!(
                !replies
                    .iter()
                    .any(|r| matches!(r, redis::Value::ServerError(_)))
            );
            pipe.clear();
            if expires {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    }
    cluster.quiesce(REBUILD).await.unwrap();
}

const REBUILD: Duration = Duration::from_secs(300);

/// the node goes on beside its backend, in this mode
pub(super) async fn restart_in(cluster: &mut Cluster, node: usize, mode: &str) {
    cluster.kill(node);
    let path = cluster.dir().join(format!("node{node}.toml"));
    let config = std::fs::read_to_string(&path).unwrap();
    let mut config: toml::Table = toml::from_str(&config).unwrap();
    config.insert("apply_reaps".into(), mode.into());
    std::fs::write(path, toml::to_string(&config).unwrap()).unwrap();
    cluster.start_node(node).unwrap();
    cluster.wait_ready(node, REBUILD).await.unwrap();
}

async fn replay(cluster: &mut Cluster, mode: &str, log: Log, entries: usize) -> f64 {
    // restart on the current marker. only then replace the backend under the running node.
    restart_in(cluster, 0, mode).await;
    cluster.quiesce(REBUILD).await.unwrap();
    let mut node = cluster.client(0);
    let before = node.info().await.unwrap();
    assert_eq!(before.0["apply_reaps"], mode);
    let from = cluster.log_len(0);
    cluster.restart_backend_under_node(0).await.unwrap();
    // a quiet store may see the closed socket only with the next request.
    cluster.quiesce(REBUILD).await.unwrap();
    let event = "event=\"backend_replay\"";
    let text = cluster
        .wait_log_since(0, from, event, REBUILD)
        .await
        .unwrap();
    let line = text.lines().find(|s| s.contains(event)).unwrap();
    let field = |key: &str| {
        line.split_whitespace()
            .find_map(|part| part.strip_prefix(key))
            .unwrap_or_else(|| panic!("no {key} in {line}"))
    };
    assert_eq!(field("first_slot="), "0");
    let end: usize = field("end=").parse().unwrap();
    assert!(end >= entries);
    let ms: f64 = field("elapsed_ms=").parse().unwrap();
    assert!(ms > 0.0 && ms.is_finite());
    let after = node.info().await.unwrap();
    let count = |key: &str| after.num(key).unwrap() - before.num(key).unwrap();
    assert_eq!(
        after.0["apply_needed_from"],
        if mode == "needed" { "0" } else { "none" }
    );
    let left = count("apply_reaps_left_out_total");
    assert_eq!(left > 0, mode == "needed");
    assert_eq!(count("apply_look_errors_total"), 0);
    let windows = ["left_out", "command", "not_asked", "due"]
        .map(|k| count(&format!("apply_windows_{k}_total")));
    // only these SETs can prevent the look by declaring a deadline inside the window.
    if matches!(log, Log::Due(_)) && mode == "needed" {
        assert!(windows[1] > 0, "no deadline inside a replay window");
    }
    println!(
        "replay {log:?} {mode} entries={entries} end={end} ms={ms} left={left} windows(left_out,command,not_asked,due)={windows:?}"
    );
    assert_converged(cluster).await;
    ms
}

async fn replays(entries: usize, pairs: usize, logs: &[Log]) {
    for &log in logs {
        let mut cluster = start(ClusterOpts {
            fsync: "never",
            turn: Turn::Alone,
            log_filter: Some("info".into()),
            keep_log: true,
            reap_interval_ms: 0,
            ..ClusterOpts::default()
        })
        .await;
        cluster.settled(0..NODES).await.unwrap();
        fill_log(&cluster, log, entries).await;
        let mut always = Vec::new();
        let mut needed = Vec::new();
        for _ in 0..pairs {
            always.push(replay(&mut cluster, "always", log, entries).await);
            needed.push(replay(&mut cluster, "needed", log, entries).await);
        }
        let (a, n) = (median(&mut always), median(&mut needed));
        println!(
            "replay {log:?} median_ms always={a} needed={n} speedup={}",
            a / n
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn short_replay() {
    replays(3000, 1, &[Log::Set, Log::Increx, Log::Due(20)]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt in, run alone on a quiet host"]
async fn measure_replay() {
    if measurements_enabled() {
        use Log::*;
        replays(
            1_000_000,
            3,
            &[Set, Incr, Ttl, Increx, Due(1000), Due(100), Due(20)],
        )
        .await;
    }
}

async fn live(mode: &'static str, nodes: usize, clients: usize, short: bool) -> f64 {
    let cluster = start(ClusterOpts {
        apply_reaps: Some([mode; NODES]),
        fsync: "never",
        turn: Turn::Alone,
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    cluster.settled(0..NODES).await.unwrap();
    let mut workers = tokio::task::JoinSet::new();
    let (start, wait) = tokio::sync::watch::channel(None::<Instant>);
    let (warmup, duration) = if short {
        (Duration::from_millis(250), Duration::from_secs(2))
    } else {
        (Duration::from_secs(2), Duration::from_secs(15))
    };
    for i in 0..nodes * clients {
        let mut client = cluster.client(i % nodes).with_timeout(QUIESCE);
        assert!(client.ping().await);
        let mut wait = wait.clone();
        workers.spawn(async move {
            let mut set = redis::cmd("SET");
            set.arg(format!("pa:live:{i}")).arg("0123456789abcdef");
            wait.changed().await.unwrap();
            let began = wait.borrow().unwrap();
            let mut writes = 0u64;
            while began.elapsed() < duration {
                assert_eq!(client.query(&set).await, Ok(redis::Value::Okay));
                if (warmup..duration).contains(&began.elapsed()) {
                    writes += 1;
                }
            }
            writes
        });
    }
    start.send(Some(Instant::now())).unwrap();
    let mut writes = 0;
    while let Some(result) = workers.join_next().await {
        writes += result.unwrap();
    }
    assert!(writes > 0);
    let elapsed = (duration - warmup).as_secs_f64();
    let rate = writes as f64 / elapsed;
    println!(
        "live {mode} nodes={nodes} clients_each={clients} writes={writes} s={elapsed} writes_per_s={rate}"
    );
    assert_converged(&cluster).await;
    for i in 0..NODES {
        let info = cluster.client(i).info().await.unwrap();
        assert_eq!(info.0["apply_reaps"], mode);
        assert_eq!(
            info.num("apply_reaps_left_out_total").unwrap() > 0,
            mode == "needed"
        );
    }
    rate
}

async fn live_cells(short: bool) {
    for (nodes, clients) in [(3, 1), (3, 50), (3, 200), (1, 200)] {
        let mut ratios = Vec::new();
        let mut pairs = if short { 1 } else { 5 };
        while ratios.len() < pairs {
            let always = live("always", nodes, clients, short).await;
            let needed = live("needed", nodes, clients, short).await;
            let ratio = needed / always;
            ratios.push(ratio);
            println!(
                "live nodes={nodes} clients_each={clients} pair={} needed/always={ratio}",
                ratios.len()
            );
            if ratios.len() == 5 {
                ratios.sort_unstable_by(f64::total_cmp);
                if ratios[4] - ratios[0] > 0.2 {
                    pairs = 10;
                }
            }
        }
        println!(
            "live nodes={nodes} clients_each={clients} pairs={pairs} median={}",
            median(&mut ratios)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn short_live() {
    live_cells(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt in, run alone on a quiet host"]
async fn measure_live() {
    if measurements_enabled() {
        live_cells(false).await;
    }
}

fn measurements_enabled() -> bool {
    let enabled = std::env::var("VR_REAPS_BENCH").as_deref() == Ok("1");
    if !enabled {
        eprintln!("skipped: set VR_REAPS_BENCH=1");
    }
    enabled
}
