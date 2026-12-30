//! decisions A9: a node waits for a backend that loads its dataset, under traffic, at a start and
//! while it already waits for its log. the harness publishes each backend on a fixed port, so a
//! restarted one answers at the same address

use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use redis::Value;
use tokio::{io::AsyncWriteExt, time::sleep};
use valkeyraft_check::{
    check,
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT},
    history::{Call, Outcome, Ret},
};

use super::{
    Crash, G2Load, MIN_OK, QUIESCE, assert_converged, g2_after, g2_finish, is_incr,
    lost_log::{LOADING as REFUSED, Log, VICTIM, assert_kept, lose_one, return_peers},
    pubsub::{F, Raw, subscribe},
    reach, report, save_backend, start,
};

/// with 5 ms for each key the load takes longer than two opens of a node may
const KEYS: usize = 3000;
const SLOW_LOAD: &[&str] = &[
    "--key-load-delay",
    "5000",
    "--loading-process-events-interval-bytes",
    "1024",
];
const LONGEST_LOAD: Duration = Duration::from_secs(90);
/// the writers of a load run this long at least, and then until the gate of G2 has its samples
const WRITES: Duration = Duration::from_secs(60);
/// and this long at most: longer than LONGEST_LOAD and two READY_TIMEOUT together
const WRITES_LIMIT: Duration = Duration::from_secs(240);
/// nothing listens at the port of the backend: longer than one open of a node may take
const DOWN: Duration = Duration::from_secs(6);
/// node log lines (server store.rs)
const LOADING: &str = "the backend loads its dataset";
const LOADED: &str = "the backend has loaded its dataset";

/// a cluster with enough data in every backend, saved by the one that loads it slowly
async fn cluster() -> Cluster {
    let cluster = start(ClusterOpts {
        backend_args: Some((VICTIM, SLOW_LOAD)),
        log_filter: Some("info".into()),
        ..ClusterOpts::default()
    })
    .await;
    cluster.settled(0..NODES).await.expect("settled");
    let mut client = cluster.client(1);
    for chunk in 0..KEYS / 300 {
        let mut fill = redis::cmd("MSET");
        for key in 0..300 {
            fill.arg(format!("load:{chunk}:{key}")).arg(key);
        }
        assert_eq!(client.query(&fill).await.expect("MSET"), Value::Okay);
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    save_backend(&cluster, VICTIM).await;
    cluster
}

/// the node logs the begin and the end of a load that takes longer than 10 s, from this length of
/// its log on. `meanwhile` runs when the load has been seen
async fn waits_for_a_load(cluster: &Cluster, from: usize, meanwhile: impl AsyncFnOnce()) {
    cluster
        .wait_log_since(VICTIM, from, LOADING, READY_TIMEOUT)
        .await
        .expect("the node meets the load");
    let begin = Instant::now();
    meanwhile().await;
    cluster
        .wait_log_since(VICTIM, from, LOADED, LONGEST_LOAD)
        .await
        .expect("the load ends");
    let took = begin.elapsed();
    println!("the node waited for a load of {took:?}");
    assert!(took > Duration::from_secs(10), "too short: {took:?}");
}

/// one EXEC of a tracking client, pipelined with its transaction: the array of its results, an error,
/// or None when the node has closed the connection
async fn tracked_exec(raw: &mut Raw) -> Option<F> {
    const EXEC: &[u8] = b"MULTI\r\nINCR load:tracked\r\nGET load:tracked\r\nEXEC\r\n";
    if raw.stream.write_all(EXEC).await.is_err() {
        return None;
    }
    let mut queued = 0;
    loop {
        match raw.next().await? {
            F::Push(_) => {}
            F::Simple(text) if text == "OK" || text == "QUEUED" => queued += 1,
            end => {
                assert!(queued == 3 || matches!(end, F::Error(_)), "{end:?}");
                return Some(end);
            }
        }
    }
}

/// it was applied: the results of INCR and GET
fn both_ran(end: &Option<F>) -> bool {
    matches!(end, Some(F::Array(Some(results))) if results.len() == 2)
}

async fn tracking(cluster: &Cluster) -> Raw {
    let mut raw = Raw::connect(cluster, VICTIM, true).await;
    let on = raw.call(&["CLIENT", "TRACKING", "ON"]).await;
    assert_eq!(on.text(), "OK");
    raw
}

/// the G2 moments of a load: the others are judged from its end, where the check of their writes during
/// it ends, and the node of the backend from where its own checks are done
fn after_a_load(at_us: u64, loaded_us: u64, serving_us: u64) -> Crash {
    Crash {
        at_us,
        restarted_us: loaded_us,
        serving_us,
        node: VICTIM,
    }
}

#[test]
fn a9_the_writes_of_the_others_after_a_load_count_from_its_end() {
    let crash = after_a_load(1000, 2000, 3000);
    let write = |node, t, outcome| super::mk(node, Call::Incr { key: "g2:c".into() }, t, outcome);
    let other = |i: usize| (VICTIM + 1 + i % 2) % NODES;
    // the others fail 60 times between the end of the load and the last check of its node
    let mut ops: Vec<_> = (0..60)
        .map(|i| {
            write(
                other(i),
                2000 + 10 * i as u64,
                Outcome::Fail("LOADING".into()),
            )
        })
        .collect();
    let node = |i| if i < 10 { VICTIM } else { other(i) };
    let good = |i| write(node(i), 3000 + 10 * i as u64, Outcome::Ok(Ret::Int(1)));
    ops.extend((0..50).map(good));
    let errs = g2_after(&ops, "g2:c", &crash).unwrap_err();
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].starts_with("INCR after the restart: 50 of 110"),
        "{errs:?}"
    );
}

/// a plain restart of the backend under a node with traffic: the port is closed for seconds, then
/// the process loads. the node is never stopped, waits, applies what was decided meanwhile and
/// serves again. a tracked EXEC, a SUBSCRIBE and a MONITOR that meet the restart end before the load
/// does. then both stop, and the node starts while the backend loads
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_a_backend_that_loads_slowly_is_waited_for() {
    let mut cluster = cluster().await;
    let written = Instant::now() + WRITES;
    let G2Load {
        rec,
        limit,
        stop,
        tasks,
    } = G2Load::start(&cluster, WRITES_LIMIT).await;
    sleep(Duration::from_secs(3)).await;
    // nobody can sign in while the backend is away, but who has done so before can still ask
    let mut signed_in = cluster.client(VICTIM);
    signed_in.info().await.expect("RING INFO");
    let mut subscriber = Raw::connect(&cluster, VICTIM, false).await;
    let mut monitor = Raw::connect(&cluster, VICTIM, false).await;
    let mut tracked = tracking(&cluster).await;
    // one that works: the restart can end the very next one
    let first = tracked_exec(&mut tracked).await;
    assert!(both_ran(&first), "{first:?}");
    let execs = tokio::spawn(async move {
        let mut ran = 1;
        loop {
            let end = tracked_exec(&mut tracked).await;
            if !both_ran(&end) {
                return (ran, end);
            }
            ran += 1;
        }
    });
    let mut loading_us = 0;
    let at_us = rec.now_us();
    let from = cluster.log_len(VICTIM);
    cluster
        .bounce_backend(VICTIM, DOWN)
        .await
        .expect("restart the backend");
    subscriber.send(&["SUBSCRIBE", "load:events"]).await;
    monitor.send(&["MONITOR"]).await;
    waits_for_a_load(&cluster, from, async || {
        loading_us = rec.now_us();
        println!("load seen after {} ms", (loading_us - at_us) / 1000);
        let info = signed_in.info().await.expect("RING INFO");
        assert_eq!(info.num("backend_loading"), Some(1));
        let refused = F::Error(REFUSED.into());
        assert_eq!(subscriber.frame().await, refused);
        assert_eq!(monitor.frame().await, refused);
        let (ran, end) = execs.await.expect("tracked EXECs");
        println!("{ran} tracked EXECs ran, the next one ended with {end:?}");
        let lost = "CLUSTERDOWN ValkeyRaft write result unavailable";
        assert!(
            end.is_none_or(|end| end == refused || end == F::Error(lost.into())),
            "another end than LOADING, a lost reply or a close"
        );
        let info = signed_in.info().await.expect("RING INFO");
        assert_eq!(info.num("backend_loading"), Some(1), "all before its end");
    })
    .await;
    let loaded_us = rec.now_us();
    cluster
        .wait_ready(VICTIM, READY_TIMEOUT)
        .await
        .expect("the same process serves again");
    let info = cluster.client(VICTIM).info().await.expect("RING INFO");
    assert_eq!(info.num("backend_loading"), Some(0));
    cluster.settled([VICTIM]).await.expect("settled");
    subscribe(&mut subscriber, false, "SUBSCRIBE", "load:events", 1).await;
    assert_eq!(monitor.call(&["MONITOR"]).await.text(), "OK");
    let results = tracked_exec(&mut tracking(&cluster).await).await;
    assert!(both_ran(&results), "{results:?}");
    let crash = after_a_load(at_us, loaded_us, rec.now_us());
    tokio::time::sleep_until(written.into()).await;
    // the end of the load: the gate of G2 judges what it has at the limit
    let _ = reach(|| rec.ops(), limit, |ops| g2_after(ops, "g2:c", &crash)).await;
    stop.store(true, Ordering::Relaxed);
    g2_finish(&cluster, &rec, tasks, crash).await;
    report(
        "writes at the others during the load",
        check::all((0..NODES).filter(|&node| node != VICTIM).map(|node| {
            check::require(
                &rec.ops(),
                &format!("INCR on node {node} during the load"),
                |o| {
                    is_incr(o, "g2:c")
                        && o.node == node
                        && o.invoke_us >= loading_us
                        && o.complete_us <= loaded_us
                },
                MIN_OK,
            )
        })),
    );

    save_backend(&cluster, VICTIM).await;
    cluster.kill(VICTIM);
    cluster
        .bounce_backend(VICTIM, DOWN)
        .await
        .expect("restart the backend");
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        let mut backend = cluster.backend(VICTIM).with_timeout(Duration::from_secs(1));
        let info = backend
            .query_as::<String>(redis::cmd("INFO").arg("persistence"))
            .await;
        if info.is_ok_and(|info| info.contains("loading:1")) {
            break;
        }
        assert!(Instant::now() < deadline, "the backend does not load");
        sleep(Duration::from_millis(100)).await;
    }
    let from = cluster.log_len(VICTIM);
    cluster.start_node(VICTIM).expect("start the node");
    waits_for_a_load(&cluster, from, async || ()).await;
    cluster
        .wait_ready(VICTIM, READY_TIMEOUT)
        .await
        .expect("the node serves after the load");
    assert_converged(&cluster).await;
}

/// a node that has lost the end of its log waits with its backend kept. the backend restarts and loads for
/// longer than a running node waits for an answer: the node waits on, for the same marker, and
/// rebuilds the backend when its peers have supplied the log
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_a_waiting_node_outlives_a_slow_load() {
    let mut cluster = cluster().await;
    let before = [lose_one(&mut cluster).await];
    assert_kept(&cluster, &[VICTIM], &before, Log::EndsBelowAlone).await;
    save_backend(&cluster, VICTIM).await;
    let from = cluster.log_len(VICTIM);
    cluster
        .bounce_backend(VICTIM, DOWN)
        .await
        .expect("restart the backend");
    waits_for_a_load(&cluster, from, async || ()).await;
    assert_kept(&cluster, &[VICTIM], &before, Log::EndsBelowAlone).await;

    return_peers(&mut cluster).await;
    cluster
        .wait_ready(VICTIM, READY_TIMEOUT)
        .await
        .expect("the same process serves clients");
    assert_converged(&cluster).await;
}
