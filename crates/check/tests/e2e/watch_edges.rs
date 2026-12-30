use std::time::{Duration, Instant};

use redis::{Value, cmd};
use valkeyraft_check::client::Client;

use super::{
    Cluster, ClusterOpts, Mode,
    reap::{sleep_until, soon},
    start,
};

async fn empty_exec(client: &mut Client) -> Value {
    assert_eq!(client.query(&cmd("MULTI")).await.unwrap(), Value::Okay);
    client.query(&cmd("EXEC")).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn watch_distinguishes_expiry_before_and_after_observation() {
    let cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    let mut early = cluster.client(0);
    let mut late = cluster.client(0).with_resp3();
    let key = "watch:expires";
    let mut watch = cmd("WATCH");
    watch.arg(key);

    // a SET and a WATCH have to come before the deadline: how long they take on this host
    let started = Instant::now();
    assert_eq!(
        early.query(cmd("SET").arg(key).arg("v")).await.unwrap(),
        Value::Okay
    );
    assert_eq!(early.query(&watch).await.unwrap(), Value::Okay);
    assert_eq!(early.query(&cmd("UNWATCH")).await.unwrap(), Value::Okay);
    let pxat = soon(started.elapsed());
    assert_eq!(
        early
            .query(cmd("SET").arg(key).arg("v").arg("PXAT").arg(pxat))
            .await
            .unwrap(),
        Value::Okay
    );
    assert_eq!(early.query(&watch).await.unwrap(), Value::Okay);
    let deadline: i64 = early.query_as(cmd("PEXPIRETIME").arg(key)).await.unwrap();
    assert!(
        deadline > 0,
        "expected a live key at the first WATCH, PEXPIRETIME={deadline}"
    );
    // EXEC compares the deadline with log time, the clock of the host. the backend hides the key by
    // its own clock, and that of the VM of docker can be ahead or behind
    sleep_until(deadline as u64 + 20).await;
    let limit = Instant::now() + Duration::from_secs(5);
    while late.query(cmd("EXISTS").arg(key)).await.unwrap() != Value::Int(0) {
        assert!(Instant::now() < limit, "the backend still shows the key");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // No ordered command advances log time between the two observations.
    assert_eq!(late.query(&watch).await.unwrap(), Value::Okay);
    assert_eq!(empty_exec(&mut early).await, Value::Nil);
    assert_eq!(empty_exec(&mut late).await, Value::Array(vec![]));
    drop((early, late));
    watch_certifies_cross_db_copy_even_when_source_is_missing(&cluster).await;
}

async fn watch_certifies_cross_db_copy_even_when_source_is_missing(cluster: &Cluster) {
    let mut dest_db = cluster.client(1).with_db(1).with_resp3();
    let mut other_db = cluster.client(2).with_db(2);
    let mut watch = cmd("WATCH");
    watch.arg("dest");
    for client in [&mut dest_db, &mut other_db] {
        assert_eq!(client.query(&watch).await.unwrap(), Value::Okay);
    }
    let copied = cluster
        .client(0)
        .with_mode(Mode::Full)
        .query(cmd("COPY").arg("missing").arg("dest").arg("DB").arg(1))
        .await
        .unwrap();
    assert_eq!(copied, Value::Int(0));
    assert_eq!(empty_exec(&mut dest_db).await, Value::Nil);
    assert_eq!(empty_exec(&mut other_db).await, Value::Array(vec![]));
}
