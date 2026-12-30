//! docs/decisions.md B2: blocking commands on a 3-node cluster

use super::{Cluster, ClusterOpts, NODES, READY_TIMEOUT as WAIT, assert_converged, pubsub, start};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use redis::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinHandle,
    time::{sleep, timeout},
};
use valkeyraft_check::client::{CallError, Client, RingInfo};
use valkeyraft_check::converge;
use valkeyraft_resp::frame_len;

fn bulk(v: &Value) -> String {
    match v {
        Value::BulkString(b) => String::from_utf8_lossy(b).into_owned(),
        Value::SimpleString(s) => s.clone(),
        other => panic!("not a string: {other:?}"),
    }
}

/// a client socket read byte for byte, for exact reply frames and for a hard disconnect
struct Raw(TcpStream, Vec<u8>);

impl Raw {
    async fn connect(cluster: &Cluster, node: usize) -> Raw {
        Raw(
            TcpStream::connect(cluster.addr(node))
                .await
                .expect("connect"),
            Vec::new(),
        )
    }

    async fn send(&mut self, args: &[&str]) {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("\x24{}\r\n{a}\r\n", a.len()).as_bytes());
        }
        self.0.write_all(&out).await.expect("send");
    }

    /// the bytes of the next complete reply
    async fn reply(&mut self) -> Vec<u8> {
        timeout(WAIT, async {
            loop {
                if let Some(len) = frame_len(&self.1).expect("valid reply") {
                    return self.1.drain(..len).collect();
                }
                assert_ne!(self.0.read_buf(&mut self.1).await.expect("read"), 0);
            }
        })
        .await
        .expect("reply in time")
    }
}

/// a blocking command on its own connection, in a task
fn spawn(mut c: Client, cmd: redis::Cmd) -> JoinHandle<Result<Value, CallError>> {
    tokio::spawn(async move { c.query(&cmd).await })
}

fn cmd(args: &[&str]) -> redis::Cmd {
    let mut c = redis::cmd(args[0]);
    for a in &args[1..] {
        c.arg(*a);
    }
    c
}

async fn done(task: JoinHandle<Result<Value, CallError>>) -> Value {
    timeout(WAIT, task)
        .await
        .expect("blocking command did not finish")
        .expect("task")
        .expect("blocking command")
}

/// exit criterion of B2: producers and consumers on all nodes, BLPOP, BRPOP, BLMOVE and
/// BZPOPMIN; every element reaches exactly one consumer, nothing is left, no consumer hangs
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b2_producers_and_consumers_on_three_nodes() {
    const PER_NODE: usize = 60;
    let cluster = start(ClusterOpts::default()).await;
    let all_done = Arc::new(AtomicBool::new(false));
    let mut consumers = Vec::new();
    for id in 0..4 * NODES {
        let mut c = cluster.client(id % NODES).with_timeout(WAIT);
        let stop = all_done.clone();
        let kind = id / NODES;
        consumers.push(tokio::spawn(async move {
            let mut got = Vec::new();
            while !stop.load(Ordering::SeqCst) {
                let command = match kind {
                    0 => cmd(&["BLPOP", "b2:l", "0.5"]),
                    1 => cmd(&["BRPOP", "b2:l", "0.5"]),
                    2 => cmd(&["BLMOVE", "b2:src", "b2:dst", "LEFT", "RIGHT", "0.5"]),
                    _ => cmd(&["BZPOPMIN", "b2:z", "0.5"]),
                };
                match c.query(&command).await {
                    Ok(Value::Nil) => {}
                    Ok(Value::Array(v)) => got.push((bulk(&v[0]), bulk(&v[1]))),
                    Ok(v @ Value::BulkString(_)) => got.push(("b2:src".into(), bulk(&v))),
                    other => panic!("consumer {id}: {other:?}"),
                }
            }
            got
        }));
    }
    let producers: Vec<_> = (0..NODES)
        .map(|node| {
            let mut c = cluster.client(node);
            tokio::spawn(async move {
                for i in 0..PER_NODE {
                    let e = format!("{node}-{i}");
                    for command in [
                        cmd(&["RPUSH", "b2:l", &format!("l{e}")]),
                        cmd(&["RPUSH", "b2:src", &format!("m{e}")]),
                        cmd(&["ZADD", "b2:z", &i.to_string(), &format!("z{e}")]),
                    ] {
                        c.query(&command).await.expect("produce");
                    }
                    sleep(Duration::from_millis(3)).await;
                }
            })
        })
        .collect();
    for p in producers {
        p.await.expect("producer");
    }
    // every node drains: wait until the structures are empty everywhere
    let empty = timeout(WAIT, async {
        loop {
            let mut left = 0i64;
            for node in 0..NODES {
                let mut c = cluster.client(node);
                c.sync().await.expect("RING SYNC");
                for key in ["b2:l", "b2:src"] {
                    left += c.query_as::<i64>(&cmd(&["LLEN", key])).await.unwrap();
                }
                left += c.query_as::<i64>(&cmd(&["ZCARD", "b2:z"])).await.unwrap();
            }
            if left == 0 {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    all_done.store(true, Ordering::SeqCst);
    assert!(empty.is_ok(), "elements left unconsumed");
    let mut got = Vec::new();
    for c in consumers {
        got.extend(
            timeout(WAIT, c)
                .await
                .expect("a consumer hangs")
                .expect("consumer"),
        );
    }
    let expected: BTreeSet<(String, String)> = (0..NODES)
        .flat_map(|node| (0..PER_NODE).map(move |i| format!("{node}-{i}")))
        .flat_map(|e| {
            [
                ("b2:l".to_string(), format!("l{e}")),
                ("b2:src".to_string(), format!("m{e}")),
                ("b2:z".to_string(), format!("z{e}")),
            ]
        })
        .collect();
    let received: BTreeSet<_> = got.iter().cloned().collect();
    assert_eq!(received.len(), got.len(), "an element was delivered twice");
    assert_eq!(received, expected, "delivered elements");
    let moved: BTreeSet<String> = cluster
        .client(0)
        .query_as::<Vec<String>>(&cmd(&["LRANGE", "b2:dst", "0", "-1"]))
        .await
        .unwrap()
        .into_iter()
        .collect();
    let blmoved: BTreeSet<String> = got
        .iter()
        .filter(|(k, _)| k == "b2:src")
        .map(|(_, e)| e.clone())
        .collect();
    assert_eq!(moved, blmoved);
    println!("b2: {} elements delivered once", got.len());
    assert_converged(&cluster).await;
}

/// timeouts in RESP2 and RESP3, FIFO on one node, a consumer killed while blocked, XREAD BLOCK
/// with $ and +, WAIT, and blocking commands inside MULTI
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b2_timeouts_fifo_disconnect_xread_wait() {
    let cluster = start(ClusterOpts::default()).await;

    // timeouts: nil after at least the timeout, from the receipt of the command
    let mut raw = Raw::connect(&cluster, 0).await;
    for (proto, nil) in [
        (None, b"*-1\r\n".as_slice()),
        (Some("3"), b"_\r\n".as_slice()),
    ] {
        if let Some(p) = proto {
            raw.send(&["HELLO", p]).await;
            raw.reply().await;
        }
        for args in [
            ["BLPOP", "b2:none", "0.5"].as_slice(),
            ["BZPOPMAX", "b2:none", "0.5"].as_slice(),
            ["BLMOVE", "b2:none", "b2:x", "LEFT", "LEFT", "0.5"].as_slice(),
            ["XREAD", "BLOCK", "500", "STREAMS", "b2:nostream", "+"].as_slice(),
        ] {
            let started = Instant::now();
            raw.send(args).await;
            assert_eq!(raw.reply().await, nil, "{args:?} {proto:?}");
            let took = started.elapsed();
            assert!(
                took >= Duration::from_millis(500) && took < Duration::from_secs(3),
                "{args:?}: {took:?}"
            );
        }
    }
    // inside MULTI nothing blocks; BLMOVE answers $-1 in RESP2
    let mut raw = Raw::connect(&cluster, 1).await;
    for (args, want) in [
        (["MULTI"].as_slice(), b"+OK\r\n".as_slice()),
        (
            ["BLMOVE", "b2:none", "b2:x", "LEFT", "LEFT", "0"].as_slice(),
            b"+QUEUED\r\n",
        ),
        (["BLPOP", "b2:none", "0"].as_slice(), b"+QUEUED\r\n"),
        (["EXEC"].as_slice(), b"*2\r\n$-1\r\n*-1\r\n"),
        (
            ["BLPOP", "b2:none", "-1"].as_slice(),
            b"-ERR timeout is negative\r\n",
        ),
    ] {
        raw.send(args).await;
        assert_eq!(raw.reply().await, want, "{args:?}");
    }

    // FIFO: two waiters on node 0, one element, the earlier waiter gets it
    let first = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["BLPOP", "b2:fifo", "0"]),
    );
    sleep(Duration::from_millis(300)).await;
    let second = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["BLPOP", "b2:fifo", "0"]),
    );
    sleep(Duration::from_millis(300)).await;
    let mut producer = cluster.client(1);
    producer
        .query(&cmd(&["RPUSH", "b2:fifo", "one"]))
        .await
        .unwrap();
    let got = done(first).await;
    assert_eq!(
        got,
        Value::Array(vec![
            Value::BulkString(b"b2:fifo".to_vec()),
            Value::BulkString(b"one".to_vec())
        ])
    );
    sleep(Duration::from_millis(300)).await;
    assert!(
        !second.is_finished(),
        "the later waiter was served without an element"
    );
    producer
        .query(&cmd(&["RPUSH", "b2:fifo", "two"]))
        .await
        .unwrap();
    assert_eq!(bulk(&done(second).await.as_sequence().unwrap()[1]), "two");

    // a consumer killed while blocked does not take the next element
    let mut dead = Raw::connect(&cluster, 0).await;
    dead.send(&["BLPOP", "b2:kill", "0"]).await;
    sleep(Duration::from_millis(300)).await;
    drop(dead);
    sleep(Duration::from_millis(300)).await;
    let live = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["BLPOP", "b2:kill", "5"]),
    );
    sleep(Duration::from_millis(300)).await;
    cluster
        .client(2)
        .query(&cmd(&["RPUSH", "b2:kill", "x"]))
        .await
        .unwrap();
    assert_eq!(bulk(&done(live).await.as_sequence().unwrap()[1]), "x");

    // XREAD BLOCK with $: only entries added after the command
    let mut writer = cluster.client(1);
    writer
        .query(&cmd(&["XADD", "b2:s", "1-1", "f", "a"]))
        .await
        .unwrap();
    let mut reader = cluster.client(0);
    reader.sync().await.unwrap();
    let after = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["XREAD", "BLOCK", "5000", "STREAMS", "b2:s", "$"]),
    );
    sleep(Duration::from_millis(300)).await;
    writer
        .query(&cmd(&["XADD", "b2:s", "2-1", "f", "b"]))
        .await
        .unwrap();
    let entries = format!("{:?}", done(after).await);
    assert!(
        entries.contains("2-1") && !entries.contains("1-1"),
        "{entries}"
    );
    // with +: at once with the last entry of a stream that has one
    let started = Instant::now();
    let last = format!(
        "{:?}",
        reader
            .query(&cmd(&["XREAD", "BLOCK", "3000", "STREAMS", "b2:s", "+"]))
            .await
            .unwrap()
    );
    assert!(
        started.elapsed() < Duration::from_secs(1) && last.contains("2-1"),
        "{last}"
    );
    // blocked on + of a missing stream: woken with the last entry at wake time
    let plus = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["XREAD", "BLOCK", "5000", "STREAMS", "b2:s2", "+"]),
    );
    sleep(Duration::from_millis(300)).await;
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("XADD")
        .arg("b2:s2")
        .arg("1-1")
        .arg("f")
        .arg("one")
        .cmd("XADD")
        .arg("b2:s2")
        .arg("1-2")
        .arg("f")
        .arg("two");
    writer.query_pipe(&pipe).await.unwrap();
    let woken = format!("{:?}", done(plus).await);
    assert!(woken.contains("1-2") && !woken.contains("1-1"), "{woken}");

    // WAIT: the other nodes that applied this connection's last write
    let mut w = cluster.client(0);
    assert_eq!(
        w.query(&cmd(&["WAIT", "0", "0"])).await.unwrap(),
        Value::Int(2),
        "no write yet"
    );
    w.query(&cmd(&["SET", "b2:w", "v"])).await.unwrap();
    let started = Instant::now();
    assert_eq!(
        w.query(&cmd(&["WAIT", "2", "5000"])).await.unwrap(),
        Value::Int(2)
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(
        w.query(&cmd(&["WAIT", "3", "300"])).await.unwrap(),
        Value::Int(2)
    ));
    // inside MULTI: the nodes that applied the transaction when the origin answers EXEC; an
    // argument error stays valkey's EXEC element
    let mut raw = Raw::connect(&cluster, 0).await;
    for args in [
        ["MULTI"].as_slice(),
        ["SET", "b2:w", "v2"].as_slice(),
        ["WAIT", "2", "0"].as_slice(),
        ["WAIT", "x", "0"].as_slice(),
    ] {
        raw.send(args).await;
        raw.reply().await;
    }
    raw.send(&["EXEC"]).await;
    let exec = String::from_utf8(raw.reply().await).unwrap();
    assert!(
        ["0", "1", "2"].iter().any(|n| exec
            == format!("*3\r\n+OK\r\n:{n}\r\n-ERR value is not an integer or out of range\r\n")),
        "{exec:?}"
    );
    // in full mode EXEC is released once every node applied it, and WAIT counts them then
    // (a count taken at the local apply missed later acknowledgements)
    raw.send(&["RING", "MODE", "FULL"]).await;
    assert_eq!(raw.reply().await, b"+OK\r\n");
    for i in 0..20 {
        for args in [
            ["MULTI"].as_slice(),
            ["SET", "b2:w", "v3"].as_slice(),
            ["WAIT", "2", "0"].as_slice(),
        ] {
            raw.send(args).await;
            raw.reply().await;
        }
        raw.send(&["EXEC"]).await;
        assert_eq!(raw.reply().await, b"*2\r\n+OK\r\n:2\r\n", "round {i}");
    }

    // these writes touch a destination database even though their own entry db is 0
    for (key, transfer) in [
        (
            "b2:copy",
            ["COPY", "b2:copy", "b2:copy", "DB", "2"].as_slice(),
        ),
        ("b2:move", ["MOVE", "b2:move", "2"].as_slice()),
        ("b2:swap", ["SWAPDB", "0", "2"].as_slice()),
    ] {
        let mut consumer = Raw::connect(&cluster, 0).await;
        consumer.send(&["SELECT", "2"]).await;
        assert_eq!(consumer.reply().await, b"+OK\r\n");
        consumer.send(&["BLPOP", key, "3"]).await;
        sleep(Duration::from_millis(150)).await;
        let mut producer = cluster.client(1);
        producer.query(&cmd(&["RPUSH", key, "v"])).await.unwrap();
        producer.query(&cmd(transfer)).await.unwrap();
        let reply = format!("*2\r\n${}\r\n{key}\r\n$1\r\nv\r\n", key.len());
        assert_eq!(consumer.reply().await, reply.as_bytes(), "{transfer:?}");
    }
    assert_converged(&cluster).await;
}

/// a deadline that falls between the proposal of a pop and its apply: the client gets the element
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b2_pop_outlives_its_deadline() {
    let cluster = start(ClusterOpts::default()).await;
    let mut origin = cluster.client(0);
    origin.query(&cmd(&["RPUSH", "b2:c", "v"])).await.unwrap();
    let mut backend = Client::new(0, &cluster.backend_addrs()[0]);
    backend
        .query(&cmd(&["CLIENT", "PAUSE", "20000", "WRITE"]))
        .await
        .expect("pause writes on the origin's backend");
    let started = Instant::now();
    let pop = spawn(
        cluster.client(0).with_timeout(WAIT * 2),
        cmd(&["BLPOP", "b2:c", "0.5"]),
    );
    timeout(WAIT, async {
        loop {
            let info: String = backend.query_as(&cmd(&["INFO", "clients"])).await.unwrap();
            if RingInfo::parse(&info).num("blocked_clients") == Some(1) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pop did not reach the paused backend");
    sleep(Duration::from_millis(1500).saturating_sub(started.elapsed())).await;
    assert!(!pop.is_finished(), "the pop answered before its apply");
    backend
        .query(&cmd(&["CLIENT", "UNPAUSE"]))
        .await
        .expect("unpause");
    let got = done(pop).await;
    assert_eq!(
        bulk(&got.as_sequence().expect("an element, not nil")[1]),
        "v"
    );
    assert!(started.elapsed() >= Duration::from_millis(1500));
    assert_converged(&cluster).await;
}

/// a waiter in full mode holds its key until its pop applied on its node, not until a stalled peer
/// applied it too; and a woken waiter runs its command again as valkey does: not for a write of
/// another type, and with the permissions its user has by then
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b2_full_mode_with_a_stalled_peer_and_changes_while_waiting() {
    let cluster = start(ClusterOpts::default()).await;
    let parked = Duration::from_millis(300);
    let element = |e: &str| format!("*2\r\n$6\r\nb2:key\r\n${}\r\n{e}\r\n", e.len());
    let mut full = Raw::connect(&cluster, 0).await;
    full.send(&["RING", "MODE", "FULL"]).await;
    assert_eq!(full.reply().await, b"+OK\r\n");
    full.send(&["BLPOP", "b2:key", "0"]).await;
    sleep(parked).await;
    let mut quorum = Raw::connect(&cluster, 0).await;
    quorum.send(&["BLPOP", "b2:key", "5"]).await;
    sleep(parked).await;
    let mut stalled = Client::new(2, &cluster.backend_addrs()[2]);
    stalled
        .query(&cmd(&["CLIENT", "PAUSE", "20000", "WRITE"]))
        .await
        .expect("pause writes on the backend of node 2");
    let mut producer = cluster.client(1);
    producer
        .query(&cmd(&["RPUSH", "b2:key", "first", "second"]))
        .await
        .unwrap();
    assert_eq!(quorum.reply().await, element("second").as_bytes());
    let early = timeout(parked, full.0.readable()).await;
    assert!(early.is_err(), "answered before every node applied the pop");
    stalled
        .query(&cmd(&["CLIENT", "UNPAUSE"]))
        .await
        .expect("unpause");
    assert_eq!(full.reply().await, element("first").as_bytes());

    // a string in the place of the list wakes nobody
    quorum.send(&["BLPOP", "b2:key", "0"]).await;
    sleep(parked).await;
    producer.query(&cmd(&["SET", "b2:key", "v"])).await.unwrap();
    let woken = timeout(parked, quorum.0.readable()).await;
    assert!(woken.is_err(), "woken by a write of another type");
    producer.query(&cmd(&["DEL", "b2:key"])).await.unwrap();
    producer
        .query(&cmd(&["RPUSH", "b2:key", "third"]))
        .await
        .unwrap();
    assert_eq!(quorum.reply().await, element("third").as_bytes());

    // a permission taken away while the command waits: NOPERM, and the element stays
    let rights = ["ACL", "SETUSER", "b2:user", "on", ">pw", "~*", "+@all"];
    producer.query(&cmd(&rights)).await.unwrap();
    cluster.client(0).sync().await.expect("RING SYNC");
    quorum.send(&["AUTH", "b2:user", "pw"]).await;
    assert_eq!(quorum.reply().await, b"+OK\r\n");
    quorum.send(&["BLPOP", "b2:key", "0"]).await;
    sleep(parked).await;
    for command in [
        ["ACL", "SETUSER", "b2:user", "-blpop"].as_slice(),
        ["RPUSH", "b2:key", "kept"].as_slice(),
    ] {
        producer.query(&cmd(command)).await.unwrap();
    }
    let refused = String::from_utf8(quorum.reply().await).unwrap();
    assert!(refused.starts_with("-NOPERM "), "{refused:?}");
    let left = producer.query(&cmd(&["LLEN", "b2:key"])).await.unwrap();
    assert_eq!(left, Value::Int(1));
    assert_converged(&cluster).await;
}

/// a subscribed RESP3 client (B4) gets its messages while its command waits and the reply behind them;
/// when its pinned connection ends, the command ends with the client's connection and frees its key
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b2_a_waiting_subscriber_gets_its_messages() {
    let cluster = start(ClusterOpts::default()).await;
    let mut subscriber = pubsub::Raw::connect(&cluster, 0, true).await;
    pubsub::subscribe(&mut subscriber, true, "SUBSCRIBE", "b2:c", 1).await;
    subscriber.send(&["BLPOP", "b2:sub", "0"]).await;
    let mut producer = cluster.client(1);
    for command in [
        ["PUBLISH", "b2:c", "one"],
        ["PUBLISH", "b2:c", "two"],
        ["RPUSH", "b2:sub", "v"],
    ] {
        producer.query(&cmd(&command)).await.unwrap();
    }
    let message = |text: &str| ("message".into(), "b2:c".into(), text.into());
    assert_eq!(
        subscriber.messages(2).await,
        [message("one"), message("two")]
    );
    let element = [pubsub::F::bulk("b2:sub"), pubsub::F::bulk("v")];
    assert_eq!(
        subscriber.frame().await,
        pubsub::F::Array(Some(element.into()))
    );

    subscriber.send(&["BLPOP", "b2:sub", "0"]).await;
    sleep(Duration::from_millis(300)).await;
    let next = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["BLPOP", "b2:sub", "5"]),
    );
    sleep(Duration::from_millis(300)).await;
    let killed = Client::new(0, &cluster.backend_addrs()[0])
        .query(&cmd(&["CLIENT", "KILL", "TYPE", "pubsub"]))
        .await
        .expect("kill the pinned connection");
    assert_eq!(killed, Value::Int(1));
    assert_eq!(subscriber.next().await, None, "no reply, only the close");
    producer
        .query(&cmd(&["RPUSH", "b2:sub", "w"]))
        .await
        .unwrap();
    assert_eq!(bulk(&done(next).await.as_sequence().unwrap()[1]), "w");
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b5_combined_blocking_xread_tracks_on_wake_and_on_timeout() {
    use pubsub::F;

    let cluster = start(ClusterOpts::default()).await;
    let mut backend = converge::connect(&cluster.backend_addrs()[0])
        .await
        .unwrap();
    let mut writer = cluster.client(1);
    for (stream, block) in [("b2:timeout", "5000"), ("b2:wake", "0")] {
        writer
            .query(&cmd(&["XADD", stream, "1-0", "f", "old"]))
            .await
            .unwrap();
        cluster.client(0).sync().await.unwrap();
        let mut tracker = pubsub::Raw::connect(&cluster, 0, true).await;
        assert_eq!(
            tracker.call(&["CLIENT", "TRACKING", "ON"]).await,
            F::Simple("OK".into())
        );
        tracker
            .send(&["XREAD", "BLOCK", block, "STREAMS", stream, "$"])
            .await;

        timeout(WAIT, async {
            loop {
                let info: String = redis::cmd("INFO")
                    .arg("stats")
                    .query_async(&mut backend)
                    .await
                    .unwrap();
                if RingInfo::parse(&info)
                    .num("tracking_total_keys")
                    .unwrap_or_default()
                    > 0
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the first snapshot registers on the pin");

        if block != "0" {
            assert_eq!(tracker.frame().await, F::Null);
        }
        let invalidate = F::Push(vec![
            F::bulk("invalidate"),
            F::Array(Some(vec![F::bulk(stream)])),
        ]);
        writer
            .query(&cmd(&["XADD", stream, "2-0", "f", "new"]))
            .await
            .unwrap();
        assert_eq!(tracker.frame().await, invalidate);
        if block == "0" {
            let reply = tracker.frame().await;
            assert_eq!(
                reply,
                F::Map(vec![(
                    F::bulk(stream),
                    F::Array(Some(vec![F::Array(Some(vec![
                        F::bulk("2-0"),
                        F::Array(Some(vec![F::bulk("f"), F::bulk("new")])),
                    ]))])),
                )])
            );
            writer
                .query(&cmd(&["XADD", stream, "3-0", "f", "later"]))
                .await
                .unwrap();
            assert_eq!(tracker.frame().await, invalidate);
        }
    }
    assert_converged(&cluster).await;
}

/// a waiter's timeout runs while its node is fenced: nil when no pop was proposed; a new blocking
/// command on the fenced node is refused at once (vote V3)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b2_timeout_runs_while_fenced() {
    let cluster = start(ClusterOpts {
        debug_faults: true,
        lease_ms: 1_000,
        suspect_ms: 10_000,
        ..ClusterOpts::default()
    })
    .await;
    let started = Instant::now();
    let waiter = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["BLPOP", "b2:d", "3"]),
    );
    // an admitted XREAD keeps its deadline through the fence too
    let reader = spawn(
        cluster.client(0).with_timeout(WAIT),
        cmd(&["XREAD", "BLOCK", "3000", "STREAMS", "b2:ds", "$"]),
    );
    sleep(Duration::from_millis(300)).await;
    let mut fenced = cluster.client(0);
    for peer in 1..NODES {
        fenced.isolate(peer).await.expect("isolate node 0");
    }
    timeout(WAIT, async {
        while fenced.info().await.unwrap().num("fenced") != Some(1) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("node 0 is not fenced");
    let refused = fenced.query(&cmd(&["BLPOP", "b2:d", "0"])).await;
    assert!(
        matches!(&refused, Err(CallError::Unknown(m)) if m.starts_with("CLUSTERDOWN")),
        "{refused:?}"
    );
    assert_eq!(done(waiter).await, Value::Nil);
    assert_eq!(done(reader).await, Value::Nil);
    let took = started.elapsed();
    assert!(
        took >= Duration::from_secs(3) && took < Duration::from_secs(6),
        "{took:?}"
    );
    fenced.heal(None).await.expect("heal");
}
