use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use redis::{Value, cmd};
use tokio::{sync::oneshot, time::timeout};
use valkeyraft_check::client::{CallError, Client};

use super::{Cluster, ClusterOpts, NODES, QUIESCE, reap::wall_ms, start};

const AHEAD: &str = "local clock is ahead of the cluster";

async fn offset(client: &mut Client, ms: i64) {
    assert_eq!(
        client
            .query(cmd("RING").arg(&["DEBUG", "CLOCK"]).arg(ms))
            .await,
        Ok(Value::Okay)
    );
}

async fn metric(cluster: &Cluster, node: usize, series: &str) -> f64 {
    let (status, body) = cluster.admin(node, "/metrics").await.unwrap();
    assert_eq!(status, 200);
    body.lines()
        .filter_map(|line| line.split_once(' '))
        .find(|&(name, _)| name == series)
        .unwrap_or_else(|| panic!("node {node} has no series {series}"))
        .1
        .parse()
        .unwrap()
}

async fn during_jump(cluster: &Cluster, ahead: usize, jump: i64, skew_ms: u64) {
    let mut control = cluster.client(ahead);
    let mut writer = cluster.client(ahead);
    let mut healthy = cluster.client((ahead + 1) % NODES);
    let (began, first_write) = oneshot::channel();
    let jumped = AtomicBool::new(false);
    let writes = async {
        let write = cmd("INCR").arg("fault-origin").clone();
        assert!(matches!(writer.query(&write).await, Ok(Value::Int(_))));
        began.send(()).unwrap();
        let mut refused = 0;
        while refused < 8 {
            let after_jump = jumped.load(Ordering::Relaxed);
            match writer.query(&write).await {
                Ok(Value::Int(_)) if !after_jump && refused == 0 => {}
                Err(CallError::Failed(message)) if message.contains(AHEAD) => refused += 1,
                answer => panic!("node {ahead} after {refused} clock refusals: {answer:?}"),
            }
        }
    };
    let change = async {
        first_write.await.unwrap();
        offset(&mut control, jump).await;
        jumped.store(true, Ordering::Relaxed);
        assert!(matches!(
            control.sync().await,
            Err(CallError::Failed(message)) if message.contains(AHEAD)
        ));
        assert!(matches!(
            control.query(cmd("ACL").arg(&["SETUSER", "clock-user", "off"])).await,
            Err(CallError::Failed(message)) if message.contains(AHEAD)
        ));
        let hour_key: i64 = healthy.query_as(cmd("INCR").arg("hour-key")).await.unwrap();
        assert!(
            hour_key > 41,
            "the hourly key must survive the write-path reap"
        );
        if ahead == 0 {
            cluster
                .wait_log(ahead, "event=\"clock\"", Duration::from_secs(5))
                .await
                .unwrap();
        }
    };
    timeout(Duration::from_secs(15), async {
        tokio::join!(writes, change)
    })
    .await
    .unwrap();

    for node in 0..NODES {
        if node != ahead {
            cluster.client(node).sync().await.unwrap();
        }
        let log_time = metric(cluster, node, "valkeyraft_log_time_seconds").await;
        assert!(
            (log_time * 1000.0) as u64 <= wall_ms() + skew_ms,
            "node {node}: {log_time}"
        );
    }
    let refusals = metric(
        cluster,
        ahead,
        "valkeyraft_clock_refused_writes_total{side=\"ahead\"}",
    )
    .await;
    assert!(refusals >= 10.0);
    // only node 2 never jumps. a sample from node 1 can outlive its reset for 20 beats.
    let series = "valkeyraft_peer_clock_offset_seconds{peer=\"2\"}";
    let observed = metric(cluster, ahead, series).await;
    assert!(
        observed < -((jump - skew_ms as i64) as f64 / 1000.0),
        "node {ahead}, jump {jump} ms, offset from node 2 was {observed} s"
    );

    offset(&mut control, 0).await;
    assert!(matches!(
        control.query(cmd("INCR").arg("fault-origin")).await,
        Ok(Value::Int(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ops7_clock_jumps_do_not_advance_the_log_or_expire_keys() {
    let opts = ClusterOpts {
        debug_faults: true,
        reap_interval_ms: 50,
        ..ClusterOpts::default()
    };
    let skew_ms = opts.max_skew_ms;
    let cluster = start(opts).await;
    assert_eq!(
        cluster
            .client(0)
            .query(cmd("SET").arg(&["hour-key", "41", "EX", "3600"]))
            .await,
        Ok(Value::Okay)
    );
    during_jump(&cluster, 1, 10_000, skew_ms).await;
    during_jump(&cluster, 0, 86_400_000, skew_ms).await;
    cluster.quiesce(QUIESCE).await.unwrap();
    for node in 0..NODES {
        let hour_key: i64 = cluster
            .client(node)
            .query_as(cmd("GET").arg("hour-key"))
            .await
            .unwrap();
        assert_eq!(hour_key, 43);
        let ttl: i64 = cluster
            .client(node)
            .query_as(cmd("PTTL").arg("hour-key"))
            .await
            .unwrap();
        assert!((1..=3_600_000).contains(&ttl));
    }
}
