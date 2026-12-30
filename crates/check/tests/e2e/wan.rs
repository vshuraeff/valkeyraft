//! R17 on real processes. The gate checks the histories and counters under shared load.
//! Only an independent run on an idle host judges latency.

use super::*;
use valkeyraft_check::client::RingInfo;

fn measure() -> bool {
    std::env::var("VR_WAN").as_deref() == Ok("measure")
}

fn opts(give_way: &'static [usize]) -> ClusterOpts {
    ClusterOpts {
        give_way,
        debug_faults: true,
        turn: Turn::Alone,
        ..ClusterOpts::default()
    }
}

async fn info(cluster: &Cluster, node: usize) -> RingInfo {
    let info = cluster.client(node).info().await.expect("RING INFO");
    let enabled = cluster.opts.give_way.contains(&node);
    assert_eq!(info.num("give_way"), Some(i64::from(enabled)));
    assert_eq!(info.num("ahead_passed_total").is_some(), enabled);
    let waits: Vec<_> = info
        .0
        .iter()
        .filter(|(k, _)| k.starts_with("waits_for_"))
        .collect();
    println!(
        "node {node} give_way={enabled} commit_us_p50={} {waits:?}",
        info.0["commit_latency_us_p50"]
    );
    info
}

async fn far(give_way: &'static [usize]) -> Cluster {
    let cluster = start(opts(give_way)).await;
    g5_delays(&cluster).await;
    for (a, b) in [(1, 2), (2, 1)] {
        cluster.client(a).delay(b, 40).await.unwrap();
    }
    sleep(Duration::from_secs(1)).await;
    cluster
}

#[tokio::test]
#[ignore = "e2e"]
async fn wan_first_start() {
    let mut cluster = Cluster::prepare(opts(&[2])).await.unwrap();
    cluster.start_node(2).unwrap();
    cluster.start_node(0).unwrap();
    sleep(Duration::from_secs(1)).await;
    cluster.start_node(1).unwrap();
    for node in 0..NODES {
        cluster.wait_ready(node, READY_TIMEOUT).await.unwrap();
        info(&cluster, node).await;
        let result = cluster
            .client(node)
            .with_mode(Mode::Quorum)
            .query(redis::cmd("SET").arg(format!("start:{node}")).arg(1))
            .await
            .unwrap();
        assert_eq!(result, Value::Okay);
    }
    assert_converged(&cluster).await;
}

const MS: Duration = Duration::from_millis(1);

async fn sample(cluster: &Cluster, count: usize, modes: &[Mode]) -> latency::Report {
    let n = if measure() { 100 } else { 10 };
    let report = latency::sample(&cluster.addrs()[..count], modes, n, None)
        .await
        .unwrap();
    println!("{report}");
    for node in 0..NODES {
        if !cluster.is_arbiter(node) {
            let data = info(cluster, node).await;
            if cluster.opts.give_way.contains(&node) {
                assert!(data.num("ahead_claimed_total").unwrap() > 0);
                if node < count {
                    assert!(data.num("ahead_passed_total").unwrap() > 0);
                }
            }
        }
    }
    assert_converged(cluster).await;
    report
}

fn quorum(report: &latency::Report, node: usize) -> Duration {
    report.get(Mode::Quorum, node, "SET").unwrap().p50
}

async fn g5_map(count: usize, modes: &[Mode]) -> latency::Report {
    let cluster = start(opts(&[2])).await;
    g5_delays(&cluster).await;
    sample(&cluster, count, modes).await
}

#[tokio::test]
#[ignore = "e2e"]
async fn g5_give_way_one() {
    let report = g5_map(1, &[Mode::Quorum]).await;
    if measure() {
        assert!((18 * MS..=35 * MS).contains(&quorum(&report, 0)));
    }
}

#[tokio::test]
#[ignore = "e2e"]
async fn g5_give_way_all() {
    let report = g5_map(3, &Mode::ALL).await;
    if measure() {
        assert!(quorum(&report, 0) <= 45 * MS);
        assert!(quorum(&report, 1) <= 35 * MS);
        assert!(report.get(Mode::Full, 0, "SET").unwrap().p50 >= 72 * MS);
        assert!(2 * report.get(Mode::Async, 0, "SET").unwrap().p50 < quorum(&report, 0));
    }
}

async fn compare(count: usize) -> (latency::Report, latency::Report) {
    let run = async |nodes: &'static [usize]| {
        let cluster = far(nodes).await;
        sample(&cluster, count, &[Mode::Quorum]).await
    };
    (run(&[]).await, run(&[2]).await)
}

#[tokio::test]
#[ignore = "e2e"]
async fn wan_one_writer() {
    let (off, on) = compare(1).await;
    if measure() {
        assert!(quorum(&off, 0) >= 72 * MS);
        assert!(quorum(&on, 0) <= 35 * MS);
    }
}

#[tokio::test]
#[ignore = "e2e"]
async fn wan_all_writers() {
    let (off, on) = compare(3).await;
    if measure() {
        for node in [0, 1] {
            assert!(quorum(&on, node) <= 45 * MS);
            assert!(5 * quorum(&on, node) <= 3 * quorum(&off, node));
        }
        assert!(quorum(&on, 2).abs_diff(quorum(&off, 2)) <= 15 * MS);
    }
}

#[tokio::test]
#[ignore = "e2e"]
async fn wan_dual() {
    let cluster = start(ClusterOpts {
        arbiter: Some(2),
        ..opts(&[1])
    })
    .await;
    // The arbiter has no client port. Put the entire delay to it at the far master.
    println!("The arbiter vote reaches node 1 up to 40 ms earlier than with symmetric links.");
    for (from, to, delay) in [(0, 1, 40), (1, 0, 40), (1, 2, 80)] {
        cluster.client(from).delay(to, delay).await.unwrap();
    }
    sleep(Duration::from_secs(1)).await;
    let report = sample(&cluster, 1, &[Mode::Quorum]).await;
    if measure() {
        assert!(quorum(&report, 0) <= 15 * MS);
    }
}

pub(super) async fn check_claims(cluster: &Cluster) {
    for &node in cluster.opts.give_way {
        let claimed = info(cluster, node)
            .await
            .num("ahead_claimed_total")
            .unwrap();
        println!("node {node} ahead_claimed_total={claimed} before the crash");
        assert!(claimed > 0, "node {node} made no claim before the crash");
    }
}

#[tokio::test]
#[ignore = "e2e"]
async fn wan_crash() {
    for victim in [1, 2] {
        for point in [
            "after-wal-before-send",
            "after-exec-before-reply",
            "after-propose-persist",
        ] {
            println!("victim {victim} at {point}");
            crash_at(point, victim, opts(&[2])).await;
        }
        failover(victim, opts(&[2])).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e"]
async fn wan_far_stall() {
    let mut cluster = far(&[2]).await;
    let rec = Arc::new(Recorder::default());
    let stop = Arc::new(AtomicBool::new(false));
    let task = tokio::spawn(workload::drive(
        rec.clone(),
        0,
        cluster.client(0),
        Instant::now() + G6_LIMIT,
        until_stopped(&stop, workload::rpush("stall", 0)),
    ));
    let mut remote = cluster.client(2);
    let mut cut = async |duration| {
        sleep(Duration::from_secs(3)).await;
        let before = rec.now_us();
        for peer in [0, 1] {
            remote.isolate(peer).await.unwrap();
        }
        let begin = rec.now_us();
        sleep(duration).await;
        let end = rec.now_us();
        remote.heal(None).await.unwrap();
        (before, begin, end)
    };
    let (before, _, _) = cut(100 * MS).await;
    let (_, start, end) = cut(3000 * MS).await;
    // HEAL allows the next link. The long cut cost the far node its quorum and sign-in.
    let healed = Instant::now();
    cluster.wait_ready(2, READY_TIMEOUT).await.unwrap();
    cluster.settled([2]).await.unwrap();
    println!("node 2 settled {:?} after HEAL", healed.elapsed());
    stop.store(true, Ordering::Relaxed);
    let ops = history(&rec, vec![task]).await;
    let longest = ops
        .iter()
        // Include the wait for new claims on the reopened links before the long cut.
        .filter(|o| o.complete_us >= before && o.invoke_us <= start)
        .map(|o| o.complete_us - o.invoke_us)
        .max()
        .expect("no write at the short cut");
    let gap = max_gap(&ops, &[0], start, end);
    println!("short cut longest_us={longest}, long cut gap={gap:?}");
    info(&cluster, 0).await;
    info(&cluster, 2).await;
    report(
        "outage",
        check::require(
            &ops,
            "during isolation",
            |o| o.invoke_us >= start && o.complete_us <= end,
            1,
        ),
    );
    assert!(ops.iter().all(|o| matches!(o.outcome, Outcome::Ok(_))));
    cluster.quiesce(QUIESCE).await.unwrap();
    let lists = finals(&cluster, redis::cmd("LRANGE").arg("stall").arg(0).arg(-1)).await;
    report("stall", check::list(&ops, "stall", &lists));
    assert_converged(&cluster).await;
    if measure() {
        assert!(longest < 80_000);
        assert!(gap <= MS * (cluster.opts.suspect_ms as u32 + 1500));
    }
}

// Each client has a fixed share of the schedule, independent of the previous reply.
// Include lateness at the sender in the sample. A backlog cannot make the p50 look better.
async fn paced(
    cluster: &Cluster,
    node: usize,
    rate: u32,
    seconds: u32,
    start: Instant,
) -> Duration {
    let lanes = rate.min(128);
    let mut tasks = Vec::new();
    for lane in 0..lanes {
        let mut client = cluster.client(node);
        tasks.push(tokio::spawn(async move {
            let mut times = Vec::new();
            let mut set = redis::cmd("SET");
            set.arg(format!("paced:{node}:{lane}")).arg("v");
            for n in (lane..seconds * rate).step_by(lanes as usize) {
                let due = start + Duration::from_secs(1) * n / rate;
                tokio::time::sleep_until(due.into()).await;
                assert_eq!(client.query(&set).await.unwrap(), Value::Okay);
                if n >= seconds * rate / 2 {
                    times.push(due.elapsed());
                }
            }
            times
        }));
    }
    let mut times = Vec::new();
    for task in tasks {
        times.extend(task.await.unwrap());
    }
    assert_eq!(times.len(), (seconds * rate / 2) as usize);
    times.sort_unstable();
    let median = latency::percentile(&times, 50.);
    println!(
        "node {node} at {rate}/s second half n={} p50={median:?} p99={:?}",
        times.len(),
        latency::percentile(&times, 99.)
    );
    median
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e"]
async fn wan_slow_far_writer() {
    let cluster = far(&[2]).await;
    let seconds = if std::env::var("VR_WAN").as_deref() == Ok("short") {
        8
    } else {
        60
    };
    let start = Instant::now() + 500 * MS;
    let short = async { info(&cluster, 2).await.num("ahead_short_total").unwrap() };
    let (near, _, halfway) = tokio::join!(
        paced(&cluster, 0, 1000, seconds, start),
        paced(&cluster, 2, 2, seconds, start),
        async {
            tokio::time::sleep_until((start + 500 * MS * seconds).into()).await;
            short.await
        }
    );
    tokio::time::sleep_until((start + 1000 * MS * seconds).into()).await;
    let end = info(&cluster, 2).await;
    info(&cluster, 0).await;
    assert!(end.num("ahead_passed_total").unwrap() > 0);
    assert_eq!(end.num("ahead_short_total").unwrap(), halfway);
    assert_converged(&cluster).await;
    if measure() {
        assert!(near <= 35 * MS);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e"]
async fn wan_far_writer() {
    let cluster = far(&[2]).await;
    let rec = Arc::new(Recorder::default());
    let start = Instant::now() + 250 * MS;
    let mut tasks = Vec::new();
    // Five clients per node. Each far client makes one call every 250 ms.
    // Each GET also orders one SYNC. Two register clients share each key with the near nodes.
    for id in 0..15 {
        let node = id % NODES;
        let mut client = cluster.client(node);
        let rec = rec.clone();
        let period = if node == 2 { 250 } else { 100 };
        tasks.push(tokio::spawn(async move {
            let mut push = workload::rpush("g4:l", id);
            let step = id / NODES;
            for n in 0..60_000 / period {
                let due = start + MS * (n * period + step as u32 * period / 5);
                tokio::time::sleep_until(due.into()).await;
                let call = match step {
                    0 | 1 => Call::Incr { key: "g4:c".into() },
                    2 => push(u64::from(n)).unwrap(),
                    3 => Call::Set {
                        key: format!("r{}", n as usize % REGISTER_KEYS),
                        value: format!("{id}-{n}"),
                    },
                    _ => Call::Get {
                        key: format!("r{}", n as usize % REGISTER_KEYS),
                    },
                };
                let outcome = rec.record(id, &mut client, call).await;
                assert!(matches!(outcome, Outcome::Ok(_)), "{outcome:?}");
            }
        }));
    }
    let ops = history(&rec, tasks).await;
    let took = start.elapsed();
    let data = info(&cluster, 2).await;
    let passed = data.num("ahead_passed_total").unwrap();
    let credit = data.num("ahead_credit_total").unwrap();
    let cap = 2 * (16_384 / 4) + 64;
    assert!(
        passed > 0 && passed <= credit + (512 * took.as_millis() / 1000) as i64 + cap + 3,
        "passed {passed}, credit {credit} in {took:?}"
    );
    for node in 0..NODES {
        let mut times: Vec<_> = ops
            .iter()
            .filter(|o| o.node == node)
            .map(|o| Duration::from_micros(o.complete_us - o.invoke_us))
            .collect();
        times.sort_unstable();
        println!(
            "node {node} n={} p50={:?} p99={:?}",
            times.len(),
            latency::percentile(&times, 50.),
            latency::percentile(&times, 99.)
        );
    }
    check_histories(&cluster, &ops, took).await;
}

#[tokio::test]
#[ignore = "e2e"]
async fn wan_reap() {
    let mut cluster = start(ClusterOpts {
        reap_interval_ms: 200,
        ..opts(&[0])
    })
    .await;
    for (owner, rounds) in [(1, 30), (2, 3)] {
        let mut writer = cluster.client(owner);
        let mut others = Vec::new();
        for node in 0..NODES {
            if node != owner && cluster.is_running(node) {
                others.push((
                    node,
                    info(&cluster, node).await.num("proposed_total").unwrap(),
                ));
            }
        }
        // Only the expected reaper gets client writes. Count proposals on the others
        // as well, so that even a competing reap deleting zero keys fails.
        for n in 0..rounds {
            writer
                .query(
                    redis::cmd("SET")
                        .arg(format!("expire:{owner}:{n}"))
                        .arg("x")
                        .arg("PX")
                        .arg(400),
                )
                .await
                .unwrap();
            sleep(1000 * MS).await;
        }
        let until = Instant::now() + QUIESCE;
        while reap::reaped(&cluster, owner).await != rounds {
            assert!(Instant::now() < until, "missing reap on {owner}");
            sleep(50 * MS).await;
        }
        for (node, proposed) in others {
            let data = info(&cluster, node).await;
            assert_eq!(data.num("proposed_total"), Some(proposed));
            if node == 0 {
                assert_eq!(data.num("ahead_passed_total"), Some(0));
            }
        }
        if owner == 1 {
            cluster.kill(1);
            wait_evicted(&cluster, 1).await;
        }
    }
    cluster.restart(1).await.unwrap();
    assert_converged(&cluster).await;
}
