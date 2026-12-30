use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    task::JoinSet,
    time::timeout,
};
use valkeyraft_resp::{frame_len, parse_request};

use super::*;

/// the origin, node 0, is read last, so a follower is at most as far behind as this shows
async fn apply_watermarks(readers: &mut [valkeyraft_check::client::Client; NODES]) -> [i64; NODES] {
    let mut applied = [0; NODES];
    for (reader, slot) in readers.iter_mut().zip(&mut applied).rev() {
        *slot = reader.info().await.unwrap().num("applied").unwrap();
    }
    applied
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn guarded_script_progress_is_observable_on_all_nodes() {
    const WRITES: i64 = 12;
    let cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    let mut writer = cluster.client(0).with_mode(Mode::Quorum);
    let mut readers = std::array::from_fn(|i| cluster.client(i));
    let key = "s2:apply-progress";
    let mut load = redis::cmd("SCRIPT");
    load.arg("LOAD").arg("return redis.call('INCR',KEYS[1])");
    let sha: String = writer.query_as(&load).await.unwrap();
    cluster.quiesce(QUIESCE).await.unwrap();
    let baseline = apply_watermarks(&mut readers).await;

    let mut eval = redis::cmd("EVALSHA");
    eval.arg(sha).arg(1).arg(key);
    let (checkpoints, mut checkpoints_rx) = tokio::sync::mpsc::channel(1);
    let drive = async {
        let mut active = Duration::ZERO;
        for count in 1..=WRITES {
            let start = Instant::now();
            assert_eq!(writer.query_as::<i64>(&eval).await.unwrap(), count);
            active += start.elapsed();
            if matches!(count, 4 | 8) {
                let (seen, resume) = tokio::sync::oneshot::channel();
                checkpoints.send(seen).await.unwrap();
                resume.await.unwrap();
            }
        }
        active
    };
    let sample = async {
        let mut previous = baseline;
        for _ in 0..2 {
            let ack = checkpoints_rx.recv().await.unwrap();
            let observed = apply_watermarks(&mut readers).await;
            assert!(
                observed[0] > previous[0],
                "origin watermark did not advance"
            );
            for i in 1..NODES {
                assert!(
                    observed[i] >= previous[i],
                    "follower watermark went backwards"
                );
            }
            eprintln!("script apply watermarks during the run: {observed:?}");
            previous = observed;
            ack.send(()).unwrap();
        }
    };
    let (active, ()) = timeout(READY_TIMEOUT, async { tokio::join!(drive, sample) })
        .await
        .expect("the bounded script run and its two samples should finish");
    eprintln!("{WRITES} guarded writes took {active:?} in client requests");
    cluster.quiesce(QUIESCE).await.unwrap();
    for reader in &mut readers {
        assert_eq!(
            reader
                .query_as::<i64>(redis::cmd("GET").arg(key))
                .await
                .unwrap(),
            WRITES
        );
    }
    assert_converged(&cluster).await;
}

#[derive(Default)]
struct Cut {
    arm: AtomicBool,
    closed: AtomicBool,
    sorts: AtomicUsize,
    received: Notify,
}

async fn frame(stream: &mut TcpStream, input: &mut Vec<u8>) -> anyhow::Result<Vec<u8>> {
    let mut chunk = [0; 8192];
    loop {
        if let Some(n) = frame_len(input)? {
            return Ok(input.drain(..n).collect());
        }
        let n = stream.read(&mut chunk).await?;
        anyhow::ensure!(n > 0, "relay connection closed");
        input.extend_from_slice(&chunk[..n]);
    }
}

async fn relay(
    mut client: TcpStream,
    target: String,
    cut: Arc<Cut>,
    mut recovery: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    if cut.closed.load(Ordering::Acquire) {
        recovery.wait_for(|ready| *ready).await?;
    }
    let mut backend = TcpStream::connect(target).await?;
    let (mut requests, mut replies) = (Vec::new(), Vec::new());
    loop {
        let request = frame(&mut client, &mut requests).await?;
        let (argv, _) = parse_request(&request)?.expect("relay sees a request");
        let command = &argv[0][..];
        if command == b"SORT_RO" {
            cut.sorts.fetch_add(1, Ordering::Relaxed);
        }
        backend.write_all(&request).await?;
        if command == b"PSYNC" {
            // no more replies but the stream of a snapshot (C9), which this scenario does not touch
            tokio::io::copy_bidirectional(&mut client, &mut backend).await?;
            return Ok(());
        }
        let reply = frame(&mut backend, &mut replies).await?;
        if command == b"EXEC" && cut.arm.swap(false, Ordering::AcqRel) {
            cut.closed.store(true, Ordering::Release);
            cut.received.notify_one();
            return Ok(());
        }
        client.write_all(&reply).await?;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn transaction_reply_loss_recovers_without_running_the_read_again() {
    let mut cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = listener.local_addr().unwrap();
    let target = cluster.backend_addrs()[0].clone();
    let cut = Arc::new(Cut::default());
    let (resume, recovery) = watch::channel(false);
    let mut proxy_task = JoinSet::new();
    proxy_task.spawn({
        let cut = cut.clone();
        let target = target.clone();
        async move {
            let mut conns = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        conns.spawn(relay(stream, target.clone(), cut.clone(), recovery.clone()));
                    }
                    Some(_) = conns.join_next() => {}
                }
            }
        }
    });

    let config = cluster.dir().join("node0.toml");
    let original = std::fs::read_to_string(&config).unwrap();
    let wired = original.replace(
        &format!("backend_addr = \"{target}\""),
        &format!("backend_addr = \"{proxy}\""),
    );
    assert_ne!(original, wired);
    std::fs::write(&config, wired).unwrap();
    cluster.restart(0).await.unwrap();
    cluster.settled(0..NODES).await.expect("settled");

    let mut peer = cluster.client(1);
    peer.query(redis::cmd("RPUSH").arg("sort-me").arg(&[3, 1, 2]))
        .await
        .unwrap();
    let mut origin = cluster.client(0);
    origin.sync().await.unwrap();
    let mut txn = redis::pipe();
    txn.atomic()
        .cmd("SORT_RO")
        .arg("sort-me")
        .cmd("INCR")
        .arg("sequence")
        .cmd("GET")
        .arg("sequence");
    assert_eq!(
        origin.query_pipe(&txn).await.unwrap(),
        Value::Array(vec![
            Value::Array(
                ["1", "2", "3"]
                    .map(|n| Value::BulkString(n.as_bytes().to_vec()))
                    .to_vec()
            ),
            Value::Int(1),
            Value::BulkString(b"1".to_vec()),
        ])
    );
    cut.arm.store(true, Ordering::Release);
    let result = tokio::spawn(async move { origin.query_pipe(&txn).await });
    timeout(READY_TIMEOUT, cut.received.notified())
        .await
        .unwrap();
    assert_eq!(
        peer.query(redis::cmd("INCR").arg("during-recovery"))
            .await
            .unwrap(),
        Value::Int(1)
    );
    resume.send(true).unwrap();
    assert!(
        matches!(result.await.unwrap(), Err(CallError::Unknown(message))
        if message.contains("write result unavailable"))
    );
    assert_converged(&cluster).await;
    assert_eq!(cut.sorts.load(Ordering::Relaxed), 2);
    let mut origin = cluster.client(0);
    assert_eq!(
        origin.info().await.unwrap().num("lost_apply_replies_total"),
        Some(1)
    );
    for (key, value) in [("sequence", 2), ("during-recovery", 1)] {
        assert_eq!(
            finals::<i64>(&cluster, redis::cmd("GET").arg(key)).await,
            [value; NODES]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn repeated_set_and_getex_deadlines_agree_after_replay() {
    let mut cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    // The absolute timestamp must survive a restart. Expiry itself is not under test.
    let deadline = 4_102_444_800_000_i64;
    let mut origin = cluster.client(0);
    let mut txn = redis::pipe();
    txn.atomic()
        .cmd("SET")
        .arg("set-deadline")
        .arg("value")
        .arg("PXAT")
        .arg(0)
        .arg("GET")
        .arg("PXAT")
        .arg(deadline)
        .cmd("SET")
        .arg("getex-deadline")
        .arg("value")
        .cmd("GETEX")
        .arg("getex-deadline")
        .arg("PXAT")
        .arg(0)
        .arg("PXAT")
        .arg(deadline);
    assert_eq!(
        origin.query_pipe(&txn).await.unwrap(),
        Value::Array(vec![
            Value::Nil,
            Value::Okay,
            Value::BulkString(b"value".to_vec())
        ])
    );
    assert_converged(&cluster).await;
    cluster.kill(1);
    cluster.restart_backend(1).await.unwrap();
    cluster.start_node(1).unwrap();
    cluster.wait_ready(1, cluster::READY_TIMEOUT).await.unwrap();
    assert_converged(&cluster).await;
    for key in ["set-deadline", "getex-deadline"] {
        assert_eq!(
            finals::<i64>(&cluster, redis::cmd("PEXPIRETIME").arg(key)).await,
            [deadline; NODES]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn ordinary_replacement_draws_return_every_origin_element() {
    let cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    let mut client = cluster.client(0);
    assert_eq!(
        client
            .query(
                redis::cmd("SADD")
                    .arg("draws")
                    .arg(&["one", "two", "three"])
            )
            .await
            .unwrap(),
        Value::Int(3)
    );
    for count in [16, 64, 256] {
        let mut txn = redis::pipe();
        txn.atomic()
            .cmd("SRANDMEMBER")
            .arg("draws")
            .arg(-count)
            .cmd("SCARD")
            .arg("draws");
        let mut elapsed = Vec::new();
        for _ in 0..7 {
            let started = Instant::now();
            let result = client.query_pipe(&txn).await.unwrap();
            elapsed.push(started.elapsed().as_micros());
            assert!(matches!(result, Value::Array(parts)
                if matches!(&parts[..], [Value::Array(draws), Value::Int(3)]
                    if draws.len() == count as usize)));
        }
        elapsed.sort_unstable();
        eprintln!(
            "serial EXEC with {count} draws, median of 7: {} us",
            elapsed[3]
        );
    }
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn queue_followers_keep_the_same_contents_after_a_bounded_single_client_run() {
    const ITEMS: usize = 1 << 17;
    const BATCH: usize = 16;
    const RUN: Duration = Duration::from_secs(6);
    const SAMPLE: Duration = Duration::from_millis(75);
    let cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..ClusterOpts::default()
    })
    .await;
    // on a busy host one answer to each of many connections takes seconds
    let quorum = || {
        let client = cluster.client(0).with_mode(Mode::Quorum);
        client.with_timeout(READY_TIMEOUT)
    };
    let mut driver = quorum();
    let mut readers = std::array::from_fn(|i| cluster.client(i));
    let values: Vec<_> = (0..ITEMS).map(|i| format!("item-{i:06}")).collect();

    // one connection waits for a durable round per entry; many of them fill the windows of a follower
    for (verb, connections) in [("LPOP", 1), ("LMOVE", 1), ("LPOP", 64), ("LMOVE", 64)] {
        let source = &format!("{verb}-source-{connections}");
        let target = &format!("{verb}-target-{connections}");
        assert_eq!(
            driver
                .query_as::<usize>(redis::cmd("RPUSH").arg(source).arg(&values))
                .await
                .unwrap(),
            ITEMS
        );
        cluster.quiesce(QUIESCE).await.unwrap();
        let start_slots = apply_watermarks(&mut readers).await;
        let (done, mut finished) = watch::channel(false);
        let drive = async {
            let mut pipe = redis::pipe();
            for _ in 0..BATCH {
                pipe.cmd(verb).arg(source);
                if verb == "LMOVE" {
                    pipe.arg(target).arg("LEFT").arg("RIGHT");
                }
            }
            let start = Instant::now();
            let mut drivers = JoinSet::new();
            for _ in 0..connections {
                let (mut driver, pipe) = (quorum(), pipe.clone());
                drivers.spawn(async move {
                    let mut got: Vec<String> = Vec::new();
                    while start.elapsed() < RUN {
                        let replies = driver.query_pipe(&pipe).await.unwrap();
                        got.extend(redis::from_redis_value::<Vec<String>>(replies).unwrap());
                    }
                    got
                });
            }
            let mut taken = Vec::new();
            while let Some(got) = drivers.join_next().await {
                let got = got.unwrap();
                assert!(
                    got.is_sorted(),
                    "a connection takes the items in their order"
                );
                taken.extend(got);
            }
            let stopped = Instant::now();
            done.send_replace(true);
            taken.sort_unstable();
            (taken, stopped.duration_since(start), stopped)
        };
        let sample = async {
            let mut ticks = tokio::time::interval(SAMPLE);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut peak = [0; NODES];
            let mut samples = 0;
            let mut last_origin = start_slots[0];
            let mut first = None;
            let mut last = [0; NODES];
            loop {
                tokio::select! {
                    _ = finished.changed() => return (samples, peak, first, last),
                    _ = ticks.tick() => {
                        let applied = apply_watermarks(&mut readers).await;
                        if *finished.borrow() || applied[0] <= last_origin {
                            continue;
                        }
                        last_origin = applied[0];
                        first.get_or_insert(applied);
                        last = applied;
                        for i in 1..NODES {
                            peak[i] = peak[i].max(applied[0] - applied[i]);
                        }
                        samples += 1;
                    }
                }
            }
        };
        let ((taken, elapsed, stopped), (samples, peak, first, last)) = tokio::join!(drive, sample);
        let completed = taken.len();
        assert!(completed >= BATCH);
        assert!(taken == values[..completed], "every item once");
        assert!(
            samples >= 2,
            "insufficient in-flight origin advances for {verb}: {samples}"
        );
        let at_stop = apply_watermarks(&mut readers).await;
        let target_slot = at_stop[0];
        let mut settled = at_stop;
        timeout(READY_TIMEOUT, async {
            while settled.iter().any(|&slot| slot < target_slot) {
                sleep(Duration::from_millis(25)).await;
                settled = apply_watermarks(&mut readers).await;
            }
        })
        .await
        .expect("followers reached the last origin watermark");
        println!(
            "{verb} over {connections} connections, {completed} entries, {:.0}/s, {samples} advancing in-flight samples, peak follower lag {:?} slots, start {start_slots:?}, first {first:?}, last {last:?}, first sample after stop {at_stop:?}, caught up at {settled:?} within {:.1} ms",
            completed as f64 / elapsed.as_secs_f64(),
            &peak[1..],
            stopped.elapsed().as_secs_f64() * 1000.0
        );

        let source_contents =
            finals::<Vec<String>>(&cluster, redis::cmd("LRANGE").arg(source).arg(0).arg(-1)).await;
        assert!(
            source_contents
                .iter()
                .all(|list| list == &values[completed..])
        );
        if verb == "LMOVE" {
            let moved =
                finals::<Vec<String>>(&cluster, redis::cmd("LRANGE").arg(target).arg(0).arg(-1))
                    .await;
            assert!(moved.iter().all(|list| list == &values[..completed]));
        }
        assert_converged(&cluster).await;
    }
}
