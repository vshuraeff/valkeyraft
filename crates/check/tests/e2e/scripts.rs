use std::time::Duration;

use redis::Value;
use valkeyraft_check::client::Client;

use super::fences::{pause_writes, unpause, wait_for_blocked_apply};
use super::pubsub::{F, Raw, subscribe};
use super::{ClusterOpts, Mode, NODES, assert_converged, start};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn wait_counts_from_a_script_write_alone_and_in_exec() {
    let cluster = start(ClusterOpts::default()).await;
    let body = "return redis.call('INCR', KEYS[1])";
    let mut loader = Raw::connect(&cluster, 0, false).await;
    assert_eq!(loader.call(&["RING", "MODE", "FULL"]).await.text(), "OK");
    let sha = loader
        .call(&["SCRIPT", "LOAD", body])
        .await
        .text()
        .to_owned();
    let mut backend = cluster.backend(2);
    for transaction in [false, true] {
        let mut origin = Raw::connect(&cluster, 0, false).await;
        assert_eq!(origin.call(&["RING", "MODE", "QUORUM"]).await.text(), "OK");
        pause_writes(&mut backend).await;
        assert_eq!(origin.call(&["WAIT", "2", "200"]).await, F::Int(2));
        if transaction {
            assert_eq!(origin.call(&["MULTI"]).await.text(), "OK");
            assert_eq!(
                origin
                    .call(&["EVALSHA", &sha, "1", "wait:count"])
                    .await
                    .text(),
                "QUEUED"
            );
            assert_eq!(
                origin.call(&["EXEC"]).await,
                F::Array(Some(vec![F::Int(2)]))
            );
        } else {
            assert_eq!(
                origin.call(&["EVAL", body, "1", "wait:count"]).await,
                F::Int(1)
            );
        }
        wait_for_blocked_apply(&mut backend).await;
        let partial = origin.call(&["WAIT", "2", "200"]).await;
        assert!(
            matches!(partial, F::Int(0 | 1)),
            "paused follower, transaction {transaction}: {partial:?}"
        );
        unpause(&mut backend).await;
        assert_eq!(origin.call(&["WAIT", "2", "5000"]).await, F::Int(2));
    }
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn nested_script_errors_preserve_every_backend() {
    use super::persist::info_field;

    let cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let mut origin = Raw::connect(&cluster, 0, false).await;
    let key = "nested:count";
    let warm = ["EVAL", "return redis.call('INCR', KEYS[1])", "1", key];
    assert_eq!(origin.call(&warm).await, F::Int(1));
    assert_converged(&cluster).await;
    let snapshot = async || {
        let mut observations = Vec::new();
        for node in 0..NODES {
            let mut backend = cluster.backend(node);
            let run = info_field(&mut backend, "server", "run_id").await.unwrap();
            let flushes = info_field(&mut backend, "commandstats", "cmdstat_flushall").await;
            let errors = info_field(&mut backend, "errorstats", "errorstat_OOM").await;
            // the origin also returns registry observations through ECHO
            let visits = if node == 0 {
                None
            } else {
                info_field(&mut backend, "commandstats", "cmdstat_echo").await
            };
            observations.push((run, flushes, errors, visits));
        }
        observations
    };
    let before = snapshot().await;
    let body = "local n = redis.call('INCR', KEYS[1]); return {n, {err = 'OOM nested fixture'}}";
    let call = ["EVAL", body, "1", key];
    let expected = |n| F::Array(Some(vec![F::Int(n), F::Error("OOM nested fixture".into())]));
    assert_eq!(origin.call(&call).await, expected(2));
    assert_eq!(origin.call(&["MULTI"]).await.text(), "OK");
    assert_eq!(origin.call(&call).await.text(), "QUEUED");
    assert_eq!(
        origin.call(&["EXEC"]).await,
        F::Array(Some(vec![expected(3)]))
    );
    assert_converged(&cluster).await;
    for node in 0..NODES {
        let mut reader = Raw::connect(&cluster, node, false).await;
        assert_eq!(reader.call(&["GET", key]).await, F::bulk("3"));
    }
    assert_eq!(snapshot().await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn script_reads_track_remote_writes_and_monitor_reports_the_apply() {
    let cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let mut origin = Raw::connect(&cluster, 0, false).await;
    let mut tracker = Raw::connect(&cluster, 1, true).await;
    let key = "s2:tracked";
    for command in ["SLOWLOG", "COMMANDLOG"] {
        let refused = origin
            .call(&[
                "EVAL_RO",
                "return redis.pcall(ARGV[1], 'GET')",
                "0",
                command,
            ])
            .await;
        assert!(
            refused
                .text()
                .contains("is not allowed in a ValkeyRaft script"),
            "{refused:?}"
        );
    }
    assert_eq!(origin.call(&["SET", key, "old"]).await.text(), "OK");
    assert_eq!(
        tracker.call(&["CLIENT", "TRACKING", "ON"]).await.text(),
        "OK"
    );
    assert_eq!(
        tracker
            .call(&["EVAL_RO", "return redis.call('GET', KEYS[1])", "1", key])
            .await,
        F::bulk("old")
    );

    let mut monitor = Raw::connect(&cluster, 1, false).await;
    assert_eq!(monitor.call(&["MONITOR"]).await.text(), "OK");
    let write = "return redis.call('SET', KEYS[1], ARGV[1])";
    assert_eq!(
        origin.call(&["EVAL", write, "1", key, "new"]).await.text(),
        "OK"
    );
    assert_eq!(
        tracker.frame().await,
        F::Push(vec![
            F::bulk("invalidate"),
            F::Array(Some(vec![F::bulk(key)]))
        ])
    );
    let event = monitor.frame().await;
    let (_, call) = event
        .text()
        .split_once(" \"EVALSHA\" \"")
        .expect("remote script event");
    let (sha, args) = call.split_once('"').expect("native wrapper SHA");
    assert_eq!(sha.len(), 40);
    assert!(sha.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(args, " \"1\" \"s2:tracked\" \"new\"");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn scripts_registry_order_and_replay() {
    let mut cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let db = 3;
    let mut client = cluster.client(0).with_db(db);
    // the first read fits, but both reads spend more than the shared account
    let mut raw = Raw::connect(&cluster, 0, false).await;
    assert_eq!(raw.call(&["SELECT", "3"]).await.text(), "OK");
    let read = ["EVAL_RO", "return #string.rep('v', 750000)", "0"];
    let write = [
        "EVAL",
        "return redis.call('INCR', KEYS[1])",
        "1",
        "s2:budget",
    ];
    assert_eq!(raw.call(&["MULTI"]).await.text(), "OK");
    for command in [
        read.as_slice(),
        &["SET", "s2:between", "yes"],
        &read,
        &write,
        &["EVAL_RO", "return 9", "0"],
        &["SET", "s2:after", "yes"],
    ] {
        assert_eq!(raw.call(command).await.text(), "QUEUED");
    }
    let stopped = F::Error("ERR ValkeyRaft script budget exceeded".into());
    assert_eq!(
        raw.call(&["EXEC"]).await,
        F::Array(Some(vec![
            F::Int(750000),
            F::Simple("OK".into()),
            stopped.clone(),
            stopped.clone(),
            stopped,
            F::Simple("OK".into()),
        ]))
    );
    assert_eq!(raw.call(&write).await, F::Int(1));
    let body = "return redis.call('INCR', KEYS[1])";
    let key = "s2:counter";
    let sha: String = client
        .query_as(redis::cmd("SCRIPT").arg("LOAD").arg(body))
        .await
        .expect("SCRIPT LOAD");
    let shown: String = client
        .query_as(redis::cmd("SCRIPT").arg("SHOW").arg(&sha))
        .await
        .unwrap();
    assert_eq!(shown, body);
    let mut evalsha = redis::cmd("EVALSHA");
    evalsha.arg(&sha).arg(1).arg(key);
    assert_eq!(client.query(&evalsha).await.unwrap(), Value::Int(1));
    let mut eval = redis::cmd("EVAL");
    eval.arg(body).arg(1).arg(key);
    assert_eq!(client.query(&eval).await.unwrap(), Value::Int(2));

    assert_eq!(
        client.query(&redis::cmd("MULTI")).await.unwrap(),
        Value::Okay
    );
    for command in [
        redis::cmd("SCRIPT").arg("FLUSH").clone(),
        redis::cmd("SCRIPT").arg("LOAD").arg(body).clone(),
        evalsha.clone(),
        redis::cmd("GET").arg(key).clone(),
    ] {
        assert_eq!(
            client.query(&command).await.unwrap(),
            Value::SimpleString("QUEUED".into())
        );
    }
    assert_eq!(
        client.query(&redis::cmd("EXEC")).await.unwrap(),
        Value::Array(vec![
            Value::Okay,
            Value::BulkString(sha.as_bytes().to_vec()),
            Value::Int(3),
            Value::BulkString(b"3".to_vec()),
        ])
    );

    let victim = 1;
    assert_converged(&cluster).await;
    cluster.kill(victim);
    cluster.restart_backend(victim).await.unwrap();
    cluster.restart(victim).await.unwrap();
    // RING SYNC gets LOADING until the slots that the node had reserved are settled
    cluster.settled([victim]).await.unwrap();
    for node in 0..NODES {
        let mut client = cluster.client(node).with_db(db);
        client.sync().await.unwrap();
        let answer = client
            .query(
                redis::cmd("EVAL_RO")
                    .arg("return redis.call('GET', KEYS[1])")
                    .arg(1)
                    .arg(key),
            )
            .await
            .unwrap();
        assert_eq!(answer, Value::BulkString(b"3".to_vec()));
        let present: Vec<i64> = client
            .query_as(redis::cmd("SCRIPT").arg("EXISTS").arg(&sha))
            .await
            .unwrap();
        assert_eq!(present, [1]);
        let effects: Vec<String> = client
            .query_as(redis::cmd("MGET").arg(&["s2:between", "s2:budget", "s2:after"]))
            .await
            .unwrap();
        assert_eq!(effects, ["yes", "1", "yes"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn scripts_publish_after_their_reply_on_a_subscribed_origin() {
    let cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let mut issuer = cluster.client(0);
    let mut origin = Raw::connect(&cluster, 0, true).await;
    let mut observer = Raw::connect(&cluster, 1, false).await;
    let channel = "s2:publication";
    subscribe(&mut origin, true, "SUBSCRIBE", channel, 1).await;
    subscribe(&mut observer, false, "SUBSCRIBE", channel, 1).await;
    let mut second_observer = Raw::connect(&cluster, 1, false).await;
    subscribe(&mut second_observer, false, "SUBSCRIBE", channel, 1).await;
    let body =
        "local n=redis.call('PUBLISH',ARGV[1],ARGV[2]); redis.call('RPUSH',KEYS[1],n); return n";
    let sha: String = issuer
        .query_as(redis::cmd("SCRIPT").arg("LOAD").arg(body))
        .await
        .unwrap();

    assert_eq!(
        origin
            .call(&["EVAL", body, "1", "s2:counts", channel, "eval"])
            .await,
        F::Int(0)
    );
    assert_eq!(origin.frame().await.message().unwrap().2, "eval");
    assert_eq!(origin.call(&["MULTI"]).await, F::Simple("OK".into()));
    assert_eq!(
        origin
            .call(&["EVALSHA", &sha, "1", "s2:counts", channel, "exec"])
            .await,
        F::Simple("QUEUED".into())
    );
    assert_eq!(
        origin.call(&["EXEC"]).await,
        F::Array(Some(vec![F::Int(0)]))
    );
    assert_eq!(origin.frame().await.message().unwrap().2, "exec");
    for peer in [&mut observer, &mut second_observer] {
        assert_eq!(peer.frame().await.message().unwrap().2, "eval");
        assert_eq!(peer.frame().await.message().unwrap().2, "exec");
    }
    assert_converged(&cluster).await;
    for node in 0..NODES {
        let mut client = cluster.client(node);
        let counts: Vec<i64> = client
            .query_as(redis::cmd("LRANGE").arg("s2:counts").arg(0).arg(-1))
            .await
            .unwrap();
        assert_eq!(counts, [0, 0]);
    }
}

/// a script cannot stop the nodes, and what it stores when its budget runs out is the same on all of
/// them: neither a range that valkey does not define nor the address of a table shows (B3)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn scripts_end_alike_and_leave_every_node_running() {
    let mut cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let mut origin = Raw::connect(&cluster, 0, false).await;
    let scores = ["ZADD", "s2:scores", "1", "b", "2", "z", "3", "c"];
    assert_eq!(origin.call(&scores).await, F::Int(3));
    let store = "return redis.call('ZRANGESTORE', KEYS[2], KEYS[1], '[m', '[a', 'BYLEX', 'REV')";
    let refused = origin
        .call(&["EVAL", store, "2", "s2:scores", "s2:stored"])
        .await;
    assert!(
        refused
            .text()
            .starts_with("ERR lexicographic range requires equal scores"),
        "{refused:?}"
    );

    let slots: String = (1..=60).map(|i| format!(", [{i}] = 1")).collect();
    let counters = ["s2:packed", "s2:encoded"];
    for (key, call) in counters.into_iter().zip(["cmsgpack.pack", "cjson.encode"]) {
        let spend = format!(
            "for i = 1, 200 do local t = {{[{{}}] = 1{slots}}} pcall({call}, t) end
             local s, b = string.rep('x', 256000), 0 for i = 1, 440 do b = s < s end
             while true do redis.call('INCR', KEYS[1]) end"
        );
        let stopped = origin.call(&["EVAL", &spend, "1", key]).await;
        assert_eq!(stopped.text(), "ERR ValkeyRaft script budget exceeded");
    }
    assert_converged(&cluster).await;

    // the same log again, into an empty backend
    let victim = 1;
    cluster.kill(victim);
    cluster.restart_backend(victim).await.unwrap();
    cluster.restart(victim).await.unwrap();
    cluster.settled([victim]).await.unwrap();
    let mut counts = Vec::new();
    for node in 0..NODES {
        let mut client = Raw::connect(&cluster, node, false).await;
        assert_eq!(client.call(&["SET", "s2:alive", "yes"]).await.text(), "OK");
        let mut count = Vec::new();
        for key in counters {
            count.push(client.call(&["GET", key]).await.text().to_owned());
        }
        counts.push(count);
    }
    assert!(counts.iter().all(|count| *count == counts[0]), "{counts:?}");
    assert_converged(&cluster).await;
}

/// a script runs with the rights of the backend's own user, so its caller needs every right (B3),
/// also at EXEC, where the rights can be others than when the call was queued
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn scripts_need_every_right_when_they_run() {
    const PASSWORD: &str = "fixture-script-5b20";
    let cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let ok = || F::Simple("OK".into());
    let mut admin = Raw::connect(&cluster, 1, false).await;
    let rule = format!(">{PASSWORD}");
    let every = ["on", &rule, "~*", "&*", "alldbs", "+@all"];
    for (user, less) in [("every", None), ("fewer", Some("-flushall"))] {
        let mut set = vec!["ACL", "SETUSER", user];
        set.extend(every);
        set.extend(less);
        assert_eq!(admin.call(&set).await, ok());
    }
    let body = "return redis.call('INCR', KEYS[1])";
    let count = "s2:permitted";
    let sha = admin
        .call(&["SCRIPT", "LOAD", body])
        .await
        .text()
        .to_owned();

    let mut fewer = Raw::connect(&cluster, 0, false).await;
    assert_eq!(fewer.call(&["AUTH", "fewer", PASSWORD]).await, ok());
    assert_eq!(fewer.call(&["SET", "s2:plain", "own"]).await, ok());
    for call in [
        &["EVAL", body, "1", count][..],
        &["EVALSHA", &sha, "1", count],
        &["EVAL_RO", "return 1", "0"],
        &["SCRIPT", "LOAD", "return 1"],
        &["SCRIPT", "FLUSH"],
    ] {
        let refused = fewer.call(call).await;
        assert!(
            refused.text().starts_with("NOPERM "),
            "{call:?}: {refused:?}"
        );
    }

    let mut every = Raw::connect(&cluster, 0, false).await;
    assert_eq!(every.call(&["AUTH", "every", PASSWORD]).await, ok());
    assert_eq!(every.call(&["EVAL", body, "1", count]).await, F::Int(1));
    assert_eq!(every.call(&["MULTI"]).await, ok());
    for call in [
        &["EVALSHA", &sha, "1", count][..],
        &["SET", "s2:plain", "queued"],
    ] {
        assert_eq!(every.call(call).await, F::Simple("QUEUED".into()));
    }
    let revoke = ["ACL", "SETUSER", "every", "-flushall"];
    assert_eq!(admin.call(&revoke).await, ok());
    let F::Array(Some(replies)) = every.call(&["EXEC"]).await else {
        panic!("EXEC did not run");
    };
    assert_eq!(replies.len(), 2);
    assert!(
        replies[0].text().starts_with("NOPERM ACLs rules changed"),
        "{replies:?}"
    );
    assert_eq!(replies[1], ok());
    let refused = every.call(&["EVALSHA", &sha, "1", count]).await;
    assert!(refused.text().starts_with("NOPERM "), "{refused:?}");

    assert_converged(&cluster).await;
    for node in 0..NODES {
        let mut client = Raw::connect(&cluster, node, false).await;
        assert_eq!(client.call(&["GET", count]).await, F::bulk("1"));
        assert_eq!(client.call(&["GET", "s2:plain"]).await, F::bulk("queued"));
    }
}

/// one node loads and flushes a script that another one calls. a node that has not applied the
/// record yet holds the call back until it has (A9), and a call runs on every node or on none
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn scripts_called_while_another_node_loads_and_flushes() {
    const CALLER: usize = 2;
    let cluster = start(ClusterOpts::default()).await;
    let mut loader = Raw::connect(&cluster, 0, false).await;
    let mut caller = Raw::connect(&cluster, CALLER, false).await;
    let mut backend = Client::new(CALLER, &cluster.backend_addrs()[CALLER]);
    let body = "return redis.call('RPUSH', KEYS[1], ARGV[1])";
    let list = "s2:calls";

    pause_writes(&mut backend).await;
    let load = loader.call(&["SCRIPT", "LOAD", body]).await;
    let sha = load.text().to_owned();
    wait_for_blocked_apply(&mut backend).await;
    caller.send(&["EVALSHA", &sha, "1", list, "held"]).await;
    let early = tokio::time::timeout(Duration::from_millis(100), caller.frame()).await;
    assert!(early.is_err(), "answered before the record: {early:?}");
    unpause(&mut backend).await;
    assert_eq!(caller.frame().await, F::Int(1));

    let loads = tokio::spawn(async move {
        for _ in 0..40 {
            assert_eq!(loader.call(&["SCRIPT", "FLUSH"]).await.text(), "OK");
            // the code outlived the flush: this gives it its name back
            assert_eq!(loader.call(&["SCRIPT", "LOAD", body]).await, load);
        }
        loader
    });
    let (mut ran, mut unknown) = (vec!["held".to_owned()], 0);
    for i in 0.. {
        if loads.is_finished() {
            break;
        }
        let item = i.to_string();
        match caller.call(&["EVALSHA", &sha, "1", list, &item]).await {
            F::Int(length) => {
                ran.push(item);
                assert_eq!(length, ran.len() as i64);
            }
            F::Error(e) if e.starts_with("NOSCRIPT ") => unknown += 1,
            other => panic!("call {i}: {other:?}"),
        }
    }
    println!("{} calls ran, {unknown} did not find the script", ran.len());
    let mut loader = loads.await.expect("loads and flushes");
    assert_eq!(caller.call(&["RING", "SYNC"]).await.text(), "OK");
    let last = ["EVALSHA", &sha, "1", list, "last"];
    ran.push("last".into());
    assert_eq!(caller.call(&last).await, F::Int(ran.len() as i64));
    assert_eq!(loader.call(&["SCRIPT", "FLUSH"]).await.text(), "OK");
    assert_eq!(caller.call(&["RING", "SYNC"]).await.text(), "OK");
    let flushed = caller.call(&last).await;
    assert!(flushed.text().starts_with("NOSCRIPT "), "{flushed:?}");

    assert_converged(&cluster).await;
    for node in 0..NODES {
        let mut client = cluster.client(node);
        let items: Vec<String> = client
            .query_as(redis::cmd("LRANGE").arg(list).arg(0).arg(-1))
            .await
            .unwrap();
        assert_eq!(items, ran, "node {node}");
    }
}
