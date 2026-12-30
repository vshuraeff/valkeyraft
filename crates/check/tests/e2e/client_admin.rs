//! B5 exits on a three-node cluster with the actual socket replies and pushes.

use rand::{RngExt, SeedableRng, rngs::StdRng};
use valkeyraft_check::cluster::{Cluster, ClusterOpts};

use super::pubsub::{F, Raw, WAIT};
use super::reap::{sleep_until, soon, wall_ms};
use super::start;

pub(super) async fn bare_redirect(
    cluster: &valkeyraft_check::cluster::Cluster,
    node: usize,
    resp3: bool,
    broadcast: bool,
) -> (Raw, Raw) {
    let mut origin = Raw::connect(cluster, node, true).await;
    let mut target = Raw::connect(cluster, node, resp3).await;
    let F::Int(id) = target.call(&["CLIENT", "ID"]).await else {
        panic!("expected a redirect target ID");
    };
    let id = id.to_string();
    let mut tracking = vec!["CLIENT", "TRACKING", "ON", "REDIRECT", &id];
    if broadcast {
        tracking.extend(["BCAST", "PREFIX", "ct2:recovery:"]);
    }
    assert_eq!(origin.call(&tracking).await.text(), "OK");
    assert!(matches!(
        origin.call(&["GET", "ct2:recovery:key"]).await,
        F::Null
    ));
    (origin, target)
}

/// checks wire compatibility of command replies, pushes and active redirect identities in
/// ordinary tracking, EXEC and subscriber sequences. the seed varies command order and modes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, or VR_CT2_FRONTEND"]
async fn b5_ct2_tracking_connection_model() {
    let configured = std::env::var("VR_CT2_FRONTEND").ok();
    let cluster = if configured.is_none() {
        Some(start(ClusterOpts::default()).await)
    } else {
        None
    };
    let frontend = configured.unwrap_or_else(|| cluster.as_ref().unwrap().addr(0).to_string());
    let native = std::env::var("VR_CT2_NATIVE").ok();
    for address in [&frontend].into_iter().chain(native.iter()) {
        let mut rng = StdRng::seed_from_u64(1337);
        for index in 0..6 {
            let mut origin = Raw::open(address, false).await;
            let mut writer = Raw::open(address, false).await;
            let mut redirect = if rng.random_bool(0.5) {
                Some(Raw::open(address, true).await)
            } else {
                None
            };
            if let Some(target) = redirect.as_mut() {
                let F::Int(id) = target.call(&["CLIENT", "ID"]).await else {
                    panic!("expected a redirect target ID");
                };
                assert_eq!(
                    origin
                        .call(&["CLIENT", "TRACKING", "ON", "REDIRECT", &id.to_string()])
                        .await
                        .text(),
                    "OK"
                );
                assert!(matches!(target.call(&["RESET"]).await, F::Simple(s) if s == "RESET"));
                assert!(matches!(target.call(&["HELLO", "3"]).await, F::Map(_)));
                assert_eq!(origin.call(&["CLIENT", "GETREDIR"]).await, F::Int(id));
            } else {
                assert_eq!(
                    origin.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
                    "OK"
                );
            }
            assert_eq!(origin.call(&["MULTI"]).await.text(), "OK");
            let mut controls = vec![&["CLIENT", "TRACKINGINFO"][..], &["HELLO", "3"]];
            if rng.random_bool(0.5) {
                controls.swap(0, 1);
            }
            if index % 3 == 2 {
                controls.insert(1, &["AUTH", "ct2-fixture-missing", "fixture"]);
            }
            for command in &controls {
                assert_eq!(origin.call(command).await.text(), "QUEUED");
            }
            assert!(
                matches!(origin.call(&["EXEC"]).await, F::Array(Some(results)) if results.len() == controls.len())
            );

            let key = format!("ct2:model:{index}");
            assert_eq!(writer.call(&["SET", &key, "before"]).await.text(), "OK");
            origin.send(&["CLIENT", "REPLY", "SKIP"]).await;
            origin.send(&["GET", &key]).await;
            assert_eq!(origin.call(&["PING", "visible"]).await, F::bulk("visible"));
            assert_eq!(origin.call(&["GET", &key]).await, F::bulk("before"));
            assert_eq!(writer.call(&["SET", &key, "after"]).await.text(), "OK");
            let recipient = redirect.as_mut().unwrap_or(&mut origin);
            assert_eq!(recipient.frame().await, invalidates(&key));

            let resp3 = rng.random_bool(0.5);
            let mut subscriber = Raw::open(address, resp3).await;
            let subscribe = ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"][rng.random_range(0..3)];
            let default_channel = format!("ct2:model:events:{index}");
            let channel = std::env::var("VR_CT2_MODEL_CHANNEL").unwrap_or(default_channel);
            let confirmation = subscriber.call(&[subscribe, &channel]).await;
            assert!(matches!(confirmation, F::Push(_) | F::Array(Some(_))));
            let publish = if subscribe == "SSUBSCRIBE" {
                "SPUBLISH"
            } else {
                "PUBLISH"
            };
            assert_eq!(
                writer.call(&[publish, &channel, "before reset"]).await,
                F::Int(1)
            );
            assert_eq!(
                subscriber.frame().await.message().unwrap().2,
                "before reset"
            );
            subscriber.send(&["RESET"]).await;
            assert_eq!(
                subscriber.call(&["PING", "after reset"]).await.text(),
                "RESET"
            );
            assert_eq!(subscriber.frame().await, F::bulk("after reset"));
        }
        let mut tracker = Raw::open(address, true).await;
        let mut writer = Raw::open(address, false).await;
        let key = "ct2:model:self:value";
        let F::Int(id) = tracker.call(&["CLIENT", "ID"]).await else {
            panic!("expected the tracking connection ID");
        };
        assert_eq!(writer.call(&["SET", key, "old"]).await.text(), "OK");
        assert_eq!(
            tracker
                .call(&[
                    "CLIENT",
                    "TRACKING",
                    "ON",
                    "BCAST",
                    "PREFIX",
                    "ct2:model:self:",
                    "REDIRECT",
                    &id.to_string()
                ])
                .await
                .text(),
            "OK"
        );
        assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
        assert_eq!(tracker.call(&["GET", key]).await.text(), "QUEUED");
        assert_eq!(tracker.call(&["SET", key, "new"]).await.text(), "QUEUED");
        assert_eq!(
            tracker.call(&["EXEC"]).await,
            F::Array(Some(vec![F::bulk("old"), F::Simple("OK".into())]))
        );
        assert_eq!(tracker.frame().await, invalidates(key));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_admin_reports_only_proxy_clients_and_suppresses_replies() {
    let cluster = start(ClusterOpts::default()).await;
    let mut viewer = Raw::connect(&cluster, 1, false).await;
    let mut peer = Raw::connect(&cluster, 1, false).await;
    let mut remote = Raw::connect(&cluster, 0, false).await;
    assert_eq!(
        peer.call(&["CLIENT", "SETNAME", "watched-socket"])
            .await
            .text(),
        "OK"
    );
    assert_eq!(
        peer.call(&["CLIENT", "CAPA", "redirect"]).await.text(),
        "OK"
    );
    assert_eq!(
        remote
            .call(&["CLIENT", "SETNAME", "other-node"])
            .await
            .text(),
        "OK"
    );
    let F::Int(id) = peer.call(&["CLIENT", "ID"]).await else {
        panic!("expected proxy client id");
    };
    let list = viewer.call(&["CLIENT", "LIST"]).await;
    assert!(list.text().contains(" name=watched-socket "));
    assert!(list.text().contains(" capa=r "));
    assert!(!list.text().contains("other-node"));
    let id = id.to_string();
    let selected = viewer.call(&["CLIENT", "LIST", "ID", &id]).await;
    assert_eq!(selected.text().lines().count(), 1);
    assert!(selected.text().starts_with(&format!("id={id} ")));
    peer.send(&["CLIENT", "REPLY", "OFF"]).await;
    peer.send(&["PING", "muted"]).await;
    assert_eq!(peer.call(&["CLIENT", "REPLY", "ON"]).await.text(), "OK");
    peer.send(&["CLIENT", "REPLY", "SKIP"]).await;
    peer.send(&["PING", "skipped"]).await;
    assert_eq!(peer.call(&["PING", "visible"]).await, F::bulk("visible"));
    peer.send(&["CLIENT", "REPLY", "OFF"]).await;
    assert_eq!(
        peer.call(&["UNSUBSCRIBE", "idle-channel"]).await,
        F::Array(Some(vec![
            F::bulk("unsubscribe"),
            F::bulk("idle-channel"),
            F::Int(0)
        ]))
    );
    assert_eq!(peer.call(&["CLIENT", "REPLY", "ON"]).await.text(), "OK");
    assert_eq!(peer.call(&["QUIT"]).await.text(), "OK");
    assert!(peer.next().await.is_none());
    assert_eq!(
        viewer.call(&["CLIENT", "LIST", "ID", &id]).await,
        F::bulk("")
    );

    let mut subscribed = Raw::connect(&cluster, 1, true).await;
    assert!(matches!(
        subscribed.call(&["SUBSCRIBE", "ct1:replies"]).await,
        F::Push(_)
    ));
    assert_eq!(
        viewer
            .call(&[
                "MSET",
                "ct1:tag",
                "message",
                "ct1:channel",
                "ct1:replies",
                "ct1:body",
                "muted"
            ])
            .await
            .text(),
        "OK"
    );
    subscribed.send(&["CLIENT", "REPLY", "OFF"]).await;
    subscribed
        .send(&["MGET", "ct1:tag", "ct1:channel", "ct1:body"])
        .await;
    subscribed
        .send(&["PUBLISH", "ct1:replies", "visible"])
        .await;
    assert_eq!(
        subscribed.frame().await,
        F::Push(vec![
            F::bulk("message"),
            F::bulk("ct1:replies"),
            F::bulk("visible")
        ]),
    );
    assert_eq!(
        subscribed.call(&["CLIENT", "REPLY", "ON"]).await.text(),
        "OK"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_monitor_includes_local_commands_and_remote_applies_with_redaction() {
    let cluster = start(ClusterOpts::default()).await;
    let mut monitor = Raw::connect(&cluster, 1, false).await;
    let mut local = Raw::connect(&cluster, 1, false).await;
    let mut remote = Raw::connect(&cluster, 0, false).await;
    assert_eq!(monitor.call(&["MONITOR"]).await.text(), "OK");
    assert_eq!(local.call(&["SELECT", "4"]).await.text(), "OK");
    assert!(matches!(
        local.call(&["AUTH", "fixture-local-mon"]).await,
        F::Error(_)
    ));
    assert_eq!(local.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(
        local.call(&["GET", "queued-at-exec"]).await.text(),
        "QUEUED"
    );
    assert!(matches!(local.call(&["EXEC"]).await, F::Array(Some(_))));
    assert_eq!(remote.call(&["SELECT", "4"]).await.text(), "OK");
    assert_eq!(remote.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(
        remote.call(&["GET", "remote-read-skipped"]).await.text(),
        "QUEUED"
    );
    assert_eq!(
        remote.call(&["SET", "remote-apply", "yes"]).await.text(),
        "QUEUED"
    );
    assert!(matches!(remote.call(&["EXEC"]).await, F::Array(Some(_))));
    assert_eq!(
        remote
            .call(&[
                "ACL",
                "SETUSER",
                "monitor-probe",
                "on",
                ">fixture-remote-mon"
            ])
            .await
            .text(),
        "OK"
    );
    let mut exec_since_get = false;
    let mut missing = 0b111111;
    while missing != 0 {
        let frame = monitor.frame().await;
        let line = frame.text();
        assert!(!line.contains("remote-read-skipped"), "{line}");
        assert!(!line.contains("fixture-local-mon"));
        assert!(!line.contains("fixture-remote-mon"));
        if line.ends_with(" \"AUTH\" \"(redacted)\"") {
            missing &= !1;
        }
        if line.ends_with(" \"GET\" \"queued-at-exec\"") {
            missing &= !2;
            exec_since_get = true;
        }
        if line.ends_with(" \"EXEC\"") {
            assert!(exec_since_get);
            missing &= !4;
        }
        if line.ends_with(" \"SET\" \"remote-apply\" \"yes\"") {
            assert!(line.contains("[4 "));
            missing &= !8;
        }
        if line.contains("\"ACL\" \"SETUSER\" \"vr:monitor-probe\"") {
            assert!(line.ends_with(" \"(redacted)\""));
            missing &= !16;
        }
        if line.ends_with(" \"RPUSH\" \"__vr:acl:log\" \"(redacted)\"") {
            assert!(line.contains("[16 "));
            missing &= !32;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_invalidates_remote_keys_and_orders_own_replies() {
    let cluster = start(ClusterOpts::default()).await;
    let mut writer = Raw::connect(&cluster, 0, false).await;
    let mut tracker = Raw::connect(&cluster, 1, true).await;
    let key = "ct1:watched";
    for client in [&mut writer, &mut tracker] {
        assert_eq!(client.call(&["SELECT", "4"]).await.text(), "OK");
    }
    assert_eq!(writer.call(&["SET", key, "old"]).await.text(), "OK");
    cluster
        .client(1)
        .sync()
        .await
        .expect("wait for the initial value");
    assert!(matches!(
        tracker.call(&["CLIENT", "TRACKING", "ON", "NOLOOP"]).await,
        F::Error(msg) if msg == "ERR NOLOOP is not supported"
    ));
    assert_eq!(
        tracker
            .call(&["CLIENT", "TRACKING", "ON", "OPTIN"])
            .await
            .text(),
        "OK"
    );
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", key]).await, F::bulk("old"));
    assert_eq!(writer.call(&["SET", key, "remote"]).await.text(), "OK");
    let invalidation = F::Push(vec![
        F::bulk("invalidate"),
        F::Array(Some(vec![F::bulk(key)])),
    ]);
    assert_eq!(tracker.frame().await, invalidation);
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", key]).await, F::bulk("remote"));
    assert_eq!(tracker.call(&["SET", key, "own"]).await.text(), "OK");
    assert_eq!(tracker.frame().await, invalidation);
    drop((writer, tracker));
    b5_pfcount_registers_ordered_reads(&cluster).await;
    b5_tracking_protocol_changes_and_pin_replacement_preserve_reply_order(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_exec_registers_reads_in_order_and_redirects_to_proxy_client_ids() {
    let cluster = start(ClusterOpts::default()).await;
    let mut writer = Raw::connect(&cluster, 0, false).await;
    let mut target = Raw::connect(&cluster, 1, false).await;
    let mut tracker = Raw::connect(&cluster, 1, true).await;
    let F::Int(id) = target.call(&["CLIENT", "ID"]).await else {
        panic!("expected proxy client id");
    };
    let target_id = id.to_string();
    let channel = "__redis__:invalidate";
    let redirects = ["CLIENT", "TRACKING", "ON", "REDIRECT", &target_id, "OPTIN"];
    assert_eq!(tracker.call(&redirects).await.text(), "OK");
    assert_eq!(
        target.call(&["SUBSCRIBE", channel]).await,
        F::Array(Some(vec![
            F::bulk("subscribe"),
            F::bulk(channel),
            F::Int(1)
        ]))
    );
    assert_eq!(tracker.call(&["CLIENT", "GETREDIR"]).await, F::Int(id));
    let key = "ct1:exec-redir";
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(tracker.call(&["SET", key, "inside"]).await.text(), "QUEUED");
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "QUEUED"
    );
    assert_eq!(tracker.call(&["GET", key]).await.text(), "QUEUED");
    assert_eq!(
        tracker.call(&["EXEC"]).await,
        F::Array(Some(vec![
            F::Simple("OK".into()),
            F::Simple("OK".into()),
            F::bulk("inside")
        ]))
    );
    let message = F::Array(Some(vec![
        F::bulk("message"),
        F::bulk(channel),
        F::Array(Some(vec![F::bulk(key)])),
    ]));
    // pre-registration can invalidate once on the write that precedes the read.
    assert_eq!(target.frame().await, message);
    assert_eq!(writer.call(&["SET", key, "after"]).await.text(), "OK");
    assert_eq!(
        target.frame().await,
        message,
        "post-registration is still effective"
    );

    let cas = "ct1:aborted";
    assert_eq!(tracker.call(&["WATCH", cas]).await.text(), "OK");
    assert_eq!(writer.call(&["SET", cas, "before-exec"]).await.text(), "OK");
    cluster
        .client(1)
        .sync()
        .await
        .expect("apply the watch conflict");
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "QUEUED"
    );
    assert_eq!(tracker.call(&["GET", cas]).await.text(), "QUEUED");
    let abort = tracker.call(&["EXEC"]).await;
    assert!(matches!(abort, F::Null | F::Array(None)));
    assert_eq!(writer.call(&["SET", cas, "after-exec"]).await.text(), "OK");
    assert_eq!(
        writer.call(&["SET", key, "tracked-again"]).await.text(),
        "OK"
    );
    // the previous write consumes the registration. re-register a separate key to make the
    // absence of a CAS invalidation observable without assuming a socket timeout.
    let sentinel = "ct1:sentinel";
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", sentinel]).await, F::Null);
    assert_eq!(writer.call(&["SET", sentinel, "done"]).await.text(), "OK");
    assert_eq!(
        target.frame().await,
        F::Array(Some(vec![
            F::bulk("message"),
            F::bulk(channel),
            F::Array(Some(vec![F::bulk(sentinel)]))
        ])),
    );

    assert!(matches!(
        target.call(&["UNSUBSCRIBE", channel]).await,
        F::Array(Some(_))
    ));
    assert_eq!(target.call(&["RESET"]).await.text(), "RESET");
    assert!(matches!(target.call(&["HELLO", "3"]).await, F::Map(_)));
    assert_eq!(target.call(&["CLIENT", "ID"]).await, F::Int(id));
    assert_eq!(tracker.call(&["CLIENT", "GETREDIR"]).await, F::Int(id));
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", "ct1:bare-target"]).await, F::Null);
    assert_eq!(
        writer
            .call(&["SET", "ct1:bare-target", "first"])
            .await
            .text(),
        "OK"
    );
    assert_eq!(target.frame().await, invalidates("ct1:bare-target"));
}

fn invalidates(key: &str) -> F {
    F::Push(vec![
        F::bulk("invalidate"),
        F::Array(Some(vec![F::bulk(key)])),
    ])
}

async fn b5_pfcount_registers_ordered_reads(cluster: &Cluster) {
    let mut tracker = Raw::connect(cluster, 1, true).await;
    let mut writer = Raw::connect(cluster, 0, true).await;
    let key = "ct1:cardinality";
    assert_eq!(tracker.call(&["PFADD", key, "one"]).await, F::Int(1));
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["PFCOUNT", key]).await, F::Int(1));
    assert_eq!(writer.call(&["PFADD", key, "two"]).await, F::Int(1));
    assert_eq!(tracker.frame().await, invalidates(key));
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(
        tracker.call(&["PFCOUNT", key, "ct1:missing"]).await.text(),
        "QUEUED"
    );
    assert_eq!(
        tracker.call(&["EXEC"]).await,
        F::Array(Some(vec![F::Int(2)]))
    );
    assert_eq!(writer.call(&["PFADD", key, "three"]).await, F::Int(1));
    assert_eq!(tracker.frame().await, invalidates(key));
}

async fn b5_tracking_protocol_changes_and_pin_replacement_preserve_reply_order(cluster: &Cluster) {
    let mut tracker = Raw::connect(cluster, 1, false).await;
    let key = "ct1:tracking-protocol";
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", key]).await, F::Bulk(None));
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(tracker.call(&["SET", key, "up"]).await.text(), "QUEUED");
    assert_eq!(tracker.call(&["HELLO", "3"]).await.text(), "QUEUED");
    let F::Array(Some(elements)) = tracker.call(&["EXEC"]).await else {
        panic!("expected EXEC result");
    };
    assert_eq!(elements[0].text(), "OK");
    assert!(matches!(elements[1], F::Map(_)));
    assert_eq!(tracker.frame().await, invalidates(key));

    assert_eq!(tracker.call(&["GET", key]).await, F::bulk("up"));
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "OFF"]).await.text(),
        "OK"
    );
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
        "OK"
    );
    assert_eq!(
        tracker.frame().await,
        F::Push(vec![F::bulk("invalidate"), F::Null])
    );
    assert_eq!(tracker.call(&["GET", key]).await, F::bulk("up"));
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(tracker.call(&["SET", key, "down"]).await.text(), "QUEUED");
    assert_eq!(tracker.call(&["HELLO", "2"]).await.text(), "QUEUED");
    let F::Array(Some(elements)) = tracker.call(&["EXEC"]).await else {
        panic!("expected EXEC result");
    };
    assert_eq!(elements[0].text(), "OK");
    assert!(matches!(elements[1], F::Array(Some(_))));
    assert_eq!(tracker.call(&["PING", "next"]).await, F::bulk("next"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_bcast_prefix_and_optout_keep_native_cache_controls() {
    let cluster = start(ClusterOpts::default()).await;
    let mut writer = Raw::connect(&cluster, 0, false).await;
    let mut tracker = Raw::connect(&cluster, 1, true).await;
    let invalidate = |key: &str| {
        F::Push(vec![
            F::bulk("invalidate"),
            F::Array(Some(vec![F::bulk(key)])),
        ])
    };
    assert_eq!(
        tracker
            .call(&["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "ct1:match:"])
            .await
            .text(),
        "OK"
    );
    assert_eq!(
        writer.call(&["SET", "unmatched", "skip"]).await.text(),
        "OK"
    );
    assert_eq!(
        writer.call(&["SET", "ct1:match:a", "send"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.frame().await, invalidate("ct1:match:a"));
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "OFF"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["CLIENT", "GETREDIR"]).await, F::Int(-1));
    assert_eq!(
        tracker
            .call(&["CLIENT", "TRACKING", "ON", "OPTOUT"])
            .await
            .text(),
        "OK"
    );
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "NO"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", "ct1:optout:no"]).await, F::Null);
    assert_eq!(tracker.call(&["GET", "ct1:optout:yes"]).await, F::Null);
    assert_eq!(
        writer.call(&["SET", "ct1:optout:no", "skip"]).await.text(),
        "OK"
    );
    assert_eq!(
        writer.call(&["SET", "ct1:optout:yes", "send"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.frame().await, invalidate("ct1:optout:yes"));
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "NO"]).await.text(),
        "OK"
    );
    assert!(matches!(
        tracker.call(&["CLIENT", "CACHING", "other"]).await,
        F::Error(_)
    ));
    let after_error = "ct1:optout:after-error";
    assert_eq!(tracker.call(&["GET", after_error]).await, F::Null);
    assert_eq!(
        writer.call(&["SET", after_error, "send"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.frame().await, invalidate(after_error));
    assert_eq!(tracker.call(&["RESET"]).await.text(), "RESET");
    let info = tracker.call(&["CLIENT", "TRACKINGINFO"]).await;
    assert_eq!(
        info,
        F::Array(Some(vec![
            F::bulk("flags"),
            F::Array(Some(vec![F::bulk("off")])),
            F::bulk("redirect"),
            F::Int(-1),
            F::bulk("prefixes"),
            F::Array(Some(vec![])),
        ]))
    );
}

/// a node without the client applies LMOVE and GETEX with receipts in its state database. a client that
/// tracks every key of that node hears the keys of the entries, and those receipts never; a client's own
/// key is told although its name begins like theirs
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_never_names_the_receipts_of_an_apply() {
    let cluster = start(ClusterOpts::default()).await;
    let mut writer = Raw::connect(&cluster, 0, false).await;
    let mut all = Raw::connect(&cluster, 1, true).await;
    let mut private = Raw::connect(&cluster, 1, true).await;
    let similar = "__vr:apply-evidence:of-a-client";
    let track = ["CLIENT", "TRACKING", "ON", "BCAST"];
    assert_eq!(all.call(&track).await.text(), "OK");
    let prefix = [&track[..], &["PREFIX", "__vr:apply-evidence"]].concat();
    assert_eq!(private.call(&prefix).await.text(), "OK");
    let push = ["RPUSH", "source", "a", "b", "c", "d"];
    assert_eq!(writer.call(&push).await, F::Int(4));
    assert_eq!(writer.call(&["SET", "kept", "v"]).await.text(), "OK");
    for _ in 0..4 {
        let moved = writer
            .call(&["LMOVE", "source", "target", "LEFT", "RIGHT"])
            .await;
        assert!(matches!(moved, F::Bulk(Some(_))), "{moved:?}");
        let kept = writer.call(&["GETEX", "kept", "PERSIST"]).await;
        assert_eq!(kept, F::bulk("v"));
    }
    assert_eq!(writer.call(&["SET", similar, "v"]).await.text(), "OK");
    assert_eq!(writer.call(&["SET", "end", "v"]).await.text(), "OK");
    let mut heard = Vec::new();
    while !heard.contains(&F::bulk("end")) {
        let frame = all.frame().await;
        let F::Push(parts) = &frame else {
            panic!("{frame:?}");
        };
        let [kind, F::Array(Some(keys))] = &parts[..] else {
            panic!("{frame:?}");
        };
        assert_eq!(*kind, F::bulk("invalidate"));
        heard.extend_from_slice(keys);
    }
    for key in ["source", "target", similar] {
        assert!(heard.contains(&F::bulk(key)), "{key}: {heard:?}");
    }
    let clients = ["source", "target", "kept", similar, "end"].map(F::bulk);
    assert!(heard.iter().all(|key| clients.contains(key)), "{heard:?}");
    let only = F::Push(vec![
        F::bulk("invalidate"),
        F::Array(Some(vec![F::bulk(similar)])),
    ]);
    assert_eq!(private.frame().await, only);
    assert_eq!(private.call(&["PING", "last"]).await, F::bulk("last"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_exec_keeps_mode_and_describes_state_at_each_element() {
    let cluster = start(ClusterOpts::default()).await;
    let mut tracker = Raw::connect(&cluster, 1, true).await;
    let mut recipient = Raw::connect(&cluster, 1, false).await;
    let mut writer = Raw::connect(&cluster, 1, false).await;
    let F::Int(id) = recipient.call(&["CLIENT", "ID"]).await else {
        panic!("expected proxy client id");
    };
    let id_arg = id.to_string();
    let channel = "__redis__:invalidate";
    assert_eq!(
        recipient.call(&["SUBSCRIBE", channel]).await,
        F::Array(Some(vec![
            F::bulk("subscribe"),
            F::bulk(channel),
            F::Int(1)
        ])),
    );
    assert_eq!(
        tracker
            .call(&["CLIENT", "TRACKING", "ON", "OPTIN", "REDIRECT", &id_arg])
            .await
            .text(),
        "OK"
    );
    let info = |flags: &[&str]| {
        F::Map(vec![
            (
                F::bulk("flags"),
                F::Set(flags.iter().map(|flag| F::bulk(flag)).collect()),
            ),
            (F::bulk("redirect"), F::Int(id)),
            (F::bulk("prefixes"), F::Array(Some(Vec::new()))),
        ])
    };
    let registered = "ct1:queue-stays-tracked";
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", registered]).await, F::Null);
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "OFF"]).await,
        F::Error("ERR CLIENT TRACKING must be sent outside MULTI".into()),
    );
    let aborted = "ct1:queue-mode-write";
    assert_eq!(
        tracker.call(&["SET", aborted, "unapplied"]).await.text(),
        "QUEUED"
    );
    assert_eq!(
        tracker.call(&["EXEC"]).await,
        F::Error("EXECABORT Transaction discarded because of previous errors.".into()),
    );
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKINGINFO"]).await,
        info(&["on", "optin"])
    );
    assert_eq!(writer.call(&["GET", aborted]).await, F::Bulk(None));
    assert_eq!(
        writer.call(&["SET", registered, "apply"]).await.text(),
        "OK"
    );
    assert_eq!(
        recipient.frame().await,
        F::Array(Some(vec![
            F::bulk("message"),
            F::bulk(channel),
            F::Array(Some(vec![F::bulk(registered)])),
        ])),
    );

    let broken = "ct1:queue-breaks-redirect";
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(tracker.call(&["GET", broken]).await, F::Null);
    drop(recipient);
    tokio::time::timeout(WAIT, async {
        while !writer
            .call(&["CLIENT", "LIST", "ID", &id_arg])
            .await
            .text()
            .is_empty()
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("redirect target disappeared");
    assert_eq!(tracker.call(&["MULTI"]).await.text(), "OK");
    for argv in [
        &["CLIENT", "TRACKINGINFO"][..],
        &["CLIENT", "CACHING", "YES"],
        &["CLIENT", "GETREDIR"],
        &["SET", broken, "applied"],
        &["CLIENT", "TRACKINGINFO"],
    ] {
        assert_eq!(tracker.call(argv).await.text(), "QUEUED");
    }
    assert_eq!(
        tracker.call(&["EXEC"]).await,
        F::Array(Some(vec![
            info(&["on", "optin"]),
            F::Simple("OK".into()),
            F::Int(id),
            F::Simple("OK".into()),
            info(&["on", "optin", "caching-yes"]),
        ])),
    );
    assert_eq!(
        tracker.frame().await,
        F::Push(vec![F::bulk("tracking-redir-broken"), F::Int(id)]),
    );
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKINGINFO"]).await,
        info(&["on", "optin", "broken_redirect"]),
    );
    assert_eq!(
        tracker.call(&["CLIENT", "CACHING", "YES"]).await.text(),
        "OK"
    );
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKINGINFO"]).await,
        info(&["on", "optin", "caching-yes", "broken_redirect"]),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_tracking_reap_delivers_after_logical_expiry() {
    let cluster = start(ClusterOpts::default()).await;
    let mut writer = Raw::connect(&cluster, 0, false).await;
    let mut tracker = Raw::connect(&cluster, 1, true).await;
    let key = "ct1:reap";
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
        "OK"
    );
    let mut set = async |key: &str, deadline: u64| {
        let started = std::time::Instant::now();
        let pxat = deadline.to_string();
        assert_eq!(
            writer
                .call(&["SET", key, "soon", "PXAT", &pxat])
                .await
                .text(),
            "OK"
        );
        cluster
            .client(1)
            .sync()
            .await
            .expect("apply the expiring value");
        assert_eq!(tracker.call(&["GET", key]).await, F::bulk("soon"));
        started.elapsed()
    };
    // the first key shows how long the steps before the deadline take on this host
    let took = set("ct1:reap:later", wall_ms() + 3_600_000).await;
    let deadline = soon(took);
    set(key, deadline).await;
    sleep_until(deadline).await;

    // only a committed background reap can send this push, because no command touches the key.
    assert_eq!(
        tracker.frame().await,
        F::Push(vec![
            F::bulk("invalidate"),
            F::Array(Some(vec![F::bulk(key)])),
        ])
    );
    let mut reader = cluster.client(0);
    reader.sync().await.expect("apply the background reap");
    assert_eq!(
        reader
            .info()
            .await
            .expect("RING INFO")
            .num("reaped_keys_total"),
        Some(1)
    );
    assert_eq!(tracker.call(&["GET", key]).await, F::Null);
}
