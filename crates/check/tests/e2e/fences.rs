use super::{Cluster, ClusterOpts, NODES, start};
use std::time::Duration;

use redis::Value;
use tokio::{task::JoinHandle, time::timeout};
use valkeyraft_check::client::{CallError, Client, Mode, RingInfo};

const ORIGIN: usize = 0;
const FOLLOWER: usize = 2;
/// shorter than the pause of the backend, which ends by itself
const WAIT: Duration = Duration::from_secs(15);
const OBSERVE_PENDING: Duration = Duration::from_millis(100);

pub(super) async fn pause_writes(backend: &mut Client) {
    backend
        .query(redis::cmd("CLIENT").arg("PAUSE").arg(20_000).arg("WRITE"))
        .await
        .expect("pause writes on the test backend");
}

pub(super) async fn unpause(backend: &mut Client) {
    backend
        .query(redis::cmd("CLIENT").arg("UNPAUSE"))
        .await
        .expect("unpause the test backend");
}

pub(super) async fn wait_for_blocked_apply(backend: &mut Client) {
    timeout(WAIT, async {
        loop {
            let info: String = backend
                .query_as(redis::cmd("INFO").arg("clients"))
                .await
                .expect("backend INFO clients");
            let info = RingInfo::parse(&info);
            assert_eq!(
                info.0.get("paused_actions").map(String::as_str),
                Some("write")
            );
            // the applier is the only connection sending writes to this backend
            if info.num("blocked_clients") == Some(1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the apply batch did not reach the paused backend");
}

async fn pending_full_write(
    cluster: &Cluster,
    backend: &mut Client,
    key: &'static str,
) -> JoinHandle<Result<Value, CallError>> {
    pause_writes(backend).await;
    let mut writer = cluster
        .client(ORIGIN)
        .with_mode(Mode::Full)
        .with_timeout(WAIT * 3);
    let mut write = tokio::spawn(async move {
        writer
            .query(redis::cmd("SET").arg(key).arg("applied"))
            .await
    });
    wait_for_blocked_apply(backend).await;

    let mut source = cluster.client(ORIGIN);
    let info = timeout(WAIT, async {
        loop {
            let value: Option<String> = source
                .query_as(redis::cmd("GET").arg(key))
                .await
                .expect("read on origin");
            if value.as_deref() == Some("applied") {
                break source.info().await.expect("RING INFO on origin");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("full write did not apply on the origin");
    assert_eq!(info.view(), (0..NODES).collect::<Vec<_>>());
    let applied = info.num("applied").expect("origin applied watermark");
    let follower_applied = info
        .num(&format!("peer_applied_{FOLLOWER}"))
        .expect("follower applied watermark");
    assert!(follower_applied < applied, "{info:?}");
    assert!(
        timeout(OBSERVE_PENDING, &mut write).await.is_err(),
        "full write replied while the live follower was behind"
    );
    write
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g4_full_ack_visible_on_ready_nodes() {
    let cluster = start(ClusterOpts::default()).await;
    let mut backend = cluster.backend(FOLLOWER);
    let key = "g4:full-visible";
    let write = pending_full_write(&cluster, &mut backend, key).await;
    unpause(&mut backend).await;
    let reply = timeout(WAIT, write)
        .await
        .expect("full write did not finish after unpausing")
        .expect("write task")
        .expect("full write");
    assert_eq!(reply, Value::Okay);

    // a plain GET on each node tests the full acknowledgment without a read barrier
    for node in 0..NODES {
        let value: String = cluster
            .client(node)
            .query_as(redis::cmd("GET").arg(key))
            .await
            .unwrap_or_else(|error| panic!("GET on node {node}: {error}"));
        assert_eq!(value, "applied", "full write missing on node {node}");
    }
    let info = cluster.client(ORIGIN).info().await.expect("RING INFO");
    assert_eq!(info.view(), (0..NODES).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a14_fences_pending_full_reply() {
    let cluster = start(ClusterOpts {
        debug_faults: true,
        // expire the lease before removing the follower from the view
        suspect_ms: 10_000,
        ..ClusterOpts::default()
    })
    .await;
    let mut backend = cluster.backend(FOLLOWER);
    let write = pending_full_write(&cluster, &mut backend, "a14:pending").await;

    let mut source = cluster.client(ORIGIN);
    for peer in 1..NODES {
        source.isolate(peer).await.expect("isolate the origin");
    }
    let reply = timeout(WAIT, write)
        .await
        .expect("pending full reply did not finish after fencing")
        .expect("write task");
    assert!(
        matches!(&reply, Err(CallError::Unknown(msg)) if msg.starts_with("CLUSTERDOWN ")),
        "pending full reply after fencing: {reply:?}"
    );
    let info = source.info().await.expect("RING INFO after fencing");
    assert_eq!(info.num("fenced"), Some(1));
    assert!(info.view().contains(&FOLLOWER), "{info:?}");
    unpause(&mut backend).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9_read_waits_for_apply_batch() {
    let cluster = start(ClusterOpts::default()).await;
    let mut backend = cluster.backend(ORIGIN);
    let mut reader = cluster.client(ORIGIN);
    let mut write = redis::cmd("MSET");
    write.arg("a9:first").arg("old").arg("a9:second").arg("old");
    assert_eq!(
        reader.query(&write).await.expect("initial MSET"),
        Value::Okay
    );

    let mut get = redis::cmd("MGET");
    get.arg("a9:first").arg("a9:second");
    pause_writes(&mut backend).await;
    let mut writer = cluster.client(ORIGIN).with_timeout(WAIT * 2);
    let write = tokio::spawn(async move {
        writer
            .query(
                redis::cmd("MSET")
                    .arg("a9:first")
                    .arg("new")
                    .arg("a9:second")
                    .arg("new"),
            )
            .await
    });
    wait_for_blocked_apply(&mut backend).await;

    let mut read = std::pin::pin!(reader.query_as::<(String, String)>(&get));
    let early = timeout(OBSERVE_PENDING, read.as_mut()).await;
    assert!(
        early.is_err(),
        "MGET finished during blocked apply: {early:?}"
    );
    // reads are still available on the test backend during a write-only pause
    let old: (String, String) = backend
        .query_as(&get)
        .await
        .expect("backend read during pause");
    assert_eq!(old, ("old".into(), "old".into()));
    unpause(&mut backend).await;

    let new = read
        .await
        .expect("overlapping read after batch verification");
    assert_eq!(new, ("new".into(), "new".into()));
    assert_eq!(write.await.expect("write task").expect("MSET"), Value::Okay);
}
