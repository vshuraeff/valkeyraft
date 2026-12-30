//! tracking on a three-node cluster, with real reply and invalidation order

use std::time::Duration;

use redis::Value;
use tokio::time::{sleep, timeout};
use valkeyraft_check::{client::Mode, cluster::ClusterOpts};

use super::pubsub::{F, Raw, WAIT, subscribe};
use super::start;

const WRITER: usize = 0;
const TRACKER: usize = 1;

fn invalidation(key: &str) -> F {
    F::Push(vec![
        F::bulk("invalidate"),
        F::Array(Some(vec![F::bulk(key)])),
    ])
}

async fn expect_frame(client: &mut Raw, expected: F, step: &str) {
    println!("{step}: waits for {expected:?}");
    assert_eq!(client.next().await, Some(expected), "{step}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_keeps_order_after_the_last_unsubscribe_in_all_modes() {
    let cluster = start(ClusterOpts::default()).await;
    let mut seed = cluster.client(WRITER).with_mode(Mode::Full);
    let mut barrier = cluster.client(TRACKER);
    let remote = "ct1:after-unsubscribe:remote";
    let own = "ct1:after-unsubscribe:own";
    let channel = "ct1:last-channel";

    for mode in Mode::ALL {
        assert_eq!(
            seed.query(redis::cmd("MSET").arg(&[remote, "old", own, "old"]))
                .await
                .expect("seed both keys on the cluster"),
            Value::Okay
        );
        let mut writer = cluster.client(WRITER).with_mode(mode);
        let mut tracker = Raw::connect(&cluster, TRACKER, true).await;
        assert_eq!(
            tracker.call(&["RING", "MODE", mode.as_str()]).await.text(),
            "OK"
        );
        subscribe(&mut tracker, true, "SUBSCRIBE", channel, 1).await;
        assert_eq!(
            tracker.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
            "OK"
        );
        assert_eq!(tracker.call(&["GET", remote]).await, F::bulk("old"));
        assert_eq!(tracker.call(&["GET", own]).await, F::bulk("old"));
        subscribe(&mut tracker, true, "UNSUBSCRIBE", channel, 0).await;

        assert_eq!(
            writer
                .query(redis::cmd("SET").arg(remote).arg("new-remote"))
                .await
                .expect("write from another node"),
            Value::Okay
        );
        writer.sync().await.expect("apply the write at its origin");
        barrier
            .sync()
            .await
            .expect("apply the write at the tracker");
        if mode == Mode::Async {
            // an early acknowledgement can pass queued invalidations from older writes.
            expect_frame(&mut tracker, invalidation(remote), mode.as_str()).await;
        }
        tracker.send(&["SET", own, "new-own"]).await;
        if mode != Mode::Async {
            expect_frame(&mut tracker, invalidation(remote), mode.as_str()).await;
        }
        expect_frame(&mut tracker, F::Simple("OK".into()), mode.as_str()).await;
        expect_frame(&mut tracker, invalidation(own), mode.as_str()).await;
        assert_eq!(tracker.call(&["GET", remote]).await, F::bulk("new-remote"));
        assert_eq!(tracker.call(&["GET", own]).await, F::bulk("new-own"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_resets_once_per_recipient_on_quorum_loss_and_recovers() {
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        ..ClusterOpts::default()
    })
    .await;
    let keys = ["ct1:quorum:direct", "ct1:quorum:first", "ct1:quorum:second"];
    let changed = "ct1:quorum:changed";
    let mut seed = cluster.client(WRITER).with_mode(Mode::Full);
    assert_eq!(
        seed.query(redis::cmd("MSET").arg(&[keys[0], "old", keys[1], "old", keys[2], "old"]))
            .await
            .expect("seed the keys before isolating the tracker"),
        Value::Okay
    );

    let mut direct = Raw::connect(&cluster, TRACKER, true).await;
    let mut first = Raw::connect(&cluster, TRACKER, true).await;
    let mut second = Raw::connect(&cluster, TRACKER, true).await;
    let mut target = Raw::connect(&cluster, TRACKER, true).await;
    let mut probe = Raw::connect(&cluster, TRACKER, true).await;
    let F::Int(target_id) = target.call(&["CLIENT", "ID"]).await else {
        panic!("expected proxy id of the shared redirect target");
    };
    let id = target_id.to_string();
    assert_eq!(
        direct.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
        "OK"
    );
    for tracker in [&mut first, &mut second] {
        assert_eq!(
            tracker
                .call(&["CLIENT", "TRACKING", "ON", "REDIRECT", &id])
                .await
                .text(),
            "OK"
        );
    }
    for (tracker, key) in [&mut direct, &mut first, &mut second].into_iter().zip(keys) {
        assert_eq!(tracker.call(&["GET", key]).await, F::bulk("old"));
    }

    let mut control = cluster.client(TRACKER);
    for peer in [0, 2] {
        control
            .isolate(peer)
            .await
            .expect("isolate the tracking node");
    }
    timeout(WAIT, async {
        loop {
            match probe.call(&["GET", keys[0]]).await {
                F::Error(msg) if msg.starts_with("CLUSTERDOWN ") => break,
                found if found == F::bulk("old") => sleep(Duration::from_millis(25)).await,
                found => panic!("unexpected read while waiting for quorum loss: {found:?}"),
            }
        }
    })
    .await
    .expect("the isolated tracking node should start refusing reads");

    let reset = F::Push(vec![F::bulk("invalidate"), F::Null]);
    for (recipient, step) in [
        (&mut direct, "direct reset"),
        (&mut target, "shared redirect reset"),
    ] {
        expect_frame(recipient, reset.clone(), step).await;
        // a later reply shows whether a second reset was already queued for this recipient
        let next = recipient.call(&["GET", keys[0]]).await;
        assert!(
            matches!(&next, F::Error(msg) if msg.starts_with("CLUSTERDOWN ")),
            "{step}: {next:?}"
        );
    }

    let mut majority = cluster.client(WRITER).with_mode(Mode::Quorum);
    assert_eq!(
        majority
            .query(redis::cmd("SET").arg(changed).arg("partition"))
            .await
            .expect("write on the healthy majority"),
        Value::Okay
    );
    control
        .heal(None)
        .await
        .expect("restore the tracking node's links");
    cluster
        .wait_ready(TRACKER, WAIT)
        .await
        .expect("tracking node serves again");
    majority
        .sync()
        .await
        .expect("apply the majority write at its origin");
    control
        .sync()
        .await
        .expect("apply the majority write at the tracker");

    for tracker in [&mut direct, &mut first, &mut second] {
        assert_eq!(tracker.call(&["GET", changed]).await, F::bulk("partition"));
    }
    for (recipient, keys) in [(&mut direct, &keys[..1]), (&mut target, &keys[1..])] {
        for key in keys {
            assert_eq!(
                seed.query(redis::cmd("SET").arg(key).arg("restored"))
                    .await
                    .expect("write after the tracking node returns"),
                Value::Okay
            );
            expect_frame(recipient, invalidation(key), key).await;
        }
    }
}
