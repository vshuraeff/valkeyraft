//! clients that send requests of a million arguments, whole and half, signed in and not, beside the
//! writes of other clients: reading a request costs its bytes once, so nobody's request holds a node.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

use redis::{Value, cmd};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};
use valkeyraft_check::{
    check::{ViewSample, full_views},
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT, Secret},
};

use super::{assert_converged, report, start};

const PASSWORD: &str = "fixture-large-58b1";
/// more clients than a node has threads
const CLIENTS: usize = 12;
/// what a write may take beside them. it is far above the time on a busy host and far below what the
/// parser took that began again after every read: 11 s of a thread for each of these requests
const SLOWEST: Duration = Duration::from_secs(5);
/// the writes of each node that the run has to see beside the large requests. the count covers the
/// run of its writer up to the limit of the wait for it, also outside the time with a pending request
const MIN_SETS: u32 = 10;

/// whether a writer has its MIN_SETS: writes that began before `limit`. one in flight there counts
fn has_sample(begun: &[Instant], limit: Instant) -> bool {
    begun.iter().filter(|&&at| at < limit).count() >= MIN_SETS as usize
}

#[test]
fn large_requests_counts_no_write_begun_after_the_limit_of_its_wait() {
    let limit = Instant::now();
    let in_time = limit - Duration::from_millis(1);
    let mut begun = vec![in_time; MIN_SETS as usize - 1];
    begun.push(limit);
    assert!(!has_sample(&begun, limit));
    *begun.last_mut().unwrap() = in_time;
    assert!(has_sample(&begun, limit));
}

fn request(name: &str, arguments: usize) -> Vec<u8> {
    let header = format!("*{}\r\n${}\r\n{name}\r\n", arguments + 1, name.len());
    (header + &"$1\r\nk\r\n".repeat(arguments)).into_bytes()
}

/// sends `wire` and returns the first `len` bytes that come back, or less when the connection ends. a
/// node that refuses a request need not read the rest of it
async fn ask(addr: String, wire: Vec<u8>, len: usize) -> Vec<u8> {
    let (mut read, mut write) = TcpStream::connect(addr).await.unwrap().into_split();
    let sending = tokio::spawn(async move {
        let _ = write.write_all(&wire).await;
        write
    });
    let mut reply = Vec::new();
    let mut chunk = vec![0; 64 * 1024];
    while reply.len() < len {
        match read.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => reply.extend_from_slice(&chunk[..n]),
        }
    }
    sending.abort();
    reply
}

/// sends `wire` and keeps the connection open
async fn hold(addr: String, wire: Vec<u8>) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(&wire).await.unwrap();
    stream
}

/// writes to node `i` one after the other until told to stop, and counts them: the slowest
fn writer(
    cluster: &Cluster,
    i: usize,
    stop: watch::Receiver<bool>,
    count: Arc<AtomicU32>,
) -> JoinHandle<(Duration, Vec<Instant>)> {
    let mut client = cluster.client(i);
    tokio::spawn(async move {
        let mut slowest = Duration::ZERO;
        let mut begun = Vec::new();
        while !*stop.borrow() {
            let began = Instant::now();
            let n = count.load(Ordering::SeqCst);
            let reply = client
                .query(cmd("SET").arg(format!("large:{i}")).arg(n))
                .await;
            slowest = slowest.max(began.elapsed());
            assert_eq!(reply.expect("SET"), Value::Okay, "node {i}");
            count.store(n + 1, Ordering::SeqCst);
            begun.push(began);
        }
        (slowest, begun)
    })
}

/// asks every node in turn for its view until nobody receives the samples any more. a sample is pending
/// when `pending` was set before the question and after the answer. an error ends the samples
fn observer(
    cluster: &Cluster,
    pending: Arc<AtomicBool>,
) -> mpsc::UnboundedReceiver<Result<ViewSample, String>> {
    let mut clients: Vec<_> = (0..NODES).map(|i| cluster.client(i)).collect();
    let (send, samples) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            for (node, client) in clients.iter_mut().enumerate() {
                let before = pending.load(Ordering::SeqCst);
                let sample = match client.info().await {
                    Ok(info) => Ok(ViewSample {
                        node,
                        pending: before && pending.load(Ordering::SeqCst),
                        view: info.view(),
                    }),
                    Err(error) => Err(format!("RING INFO of node {node}: {error:#}")),
                };
                let failed = sample.is_err();
                if send.send(sample).is_err() || failed {
                    return;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    });
    samples
}

/// takes samples until every node has given one, a pending one when that is asked for
async fn sampled(
    samples: &mut mpsc::UnboundedReceiver<Result<ViewSample, String>>,
    taken: &mut Vec<ViewSample>,
    pending: bool,
) {
    let mut missing: Vec<_> = (0..NODES).collect();
    while !missing.is_empty() {
        let sample = samples.recv().await.expect("the observer runs").unwrap();
        missing.retain(|node| *node != sample.node || pending && !sample.pending);
        taken.push(sample);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn large_requests_hold_nobody_up() {
    let cluster = start(ClusterOpts {
        password: Some(Secret(PASSWORD.into())),
        // a busy host alone must not cost a node its place in the view
        suspect_ms: 2000,
        lease_ms: 6000,
        // a million arguments take up to 100 MiB while they are read, and 26 clients send them at once.
        // what a node does at its total is the matter of the tests of the server (memory.rs)
        request_memory_mb: 4096,
        ..ClusterOpts::default()
    })
    .await;
    let auth = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{PASSWORD}\r\n", PASSWORD.len()).into_bytes();
    let signed_in = |wire: &[u8]| [&auth[..], wire].concat();
    // a wrong number of arguments costs nothing behind the parser; one MGET shows that they arrive
    let whole = request("GET", 1_000_000);
    let read = request("MGET", 1_000_000);
    let half = &whole[..whole.len() / 2];
    // ten arguments are within the limits before the sign-in, the last one never comes
    let within = request("MGET", 9);
    let within = &within[..within.len() - 4];

    let (stop, stopped) = watch::channel(false);
    let counts: [Arc<AtomicU32>; NODES] = std::array::from_fn(|_| Arc::default());
    let writers: Vec<_> = (0..NODES)
        .map(|i| writer(&cluster, i, stopped.clone(), counts[i].clone()))
        .collect();
    let addr = cluster.addr(0);
    let pending = Arc::new(AtomicBool::new(false));
    let mut samples = observer(&cluster, pending.clone());
    let mut views = Vec::new();
    sampled(&mut samples, &mut views, false).await;
    // one request lacks its last byte until every other one has its reply
    let (last, but_last) = whole.split_last().unwrap();
    let mut latch = hold(addr.clone(), signed_in(but_last)).await;
    pending.store(true, Ordering::SeqCst);
    let mut held = Vec::new();
    for _ in 0..CLIENTS {
        held.push(hold(addr.clone(), within.to_vec()).await);
    }
    let halves: Vec<_> = (0..CLIENTS)
        .map(|_| tokio::spawn(hold(addr.clone(), signed_in(half))))
        .collect();
    let asked = |wire: &[u8], len| tokio::spawn(ask(addr.clone(), wire.to_vec(), len));
    let refused: Vec<_> = (0..CLIENTS).map(|_| asked(&whole, usize::MAX)).collect();
    let error = b"+OK\r\n-ERR wrong number of arguments for 'get' command\r\n";
    let answered: Vec<_> = (0..CLIENTS)
        .map(|_| asked(&signed_in(&whole), error.len()))
        .collect();
    let nulls = ["+OK\r\n*1000000\r\n", &"$-1\r\n".repeat(1_000_000)].concat();
    let values = asked(&signed_in(&read), nulls.len());

    let began = Instant::now();
    let limit = began + READY_TIMEOUT / 2;
    timeout(READY_TIMEOUT, async {
        for client in refused {
            assert_eq!(
                String::from_utf8_lossy(&client.await.unwrap()),
                "-ERR Protocol error: unauthenticated multibulk length\r\n"
            );
        }
        for client in answered {
            assert_eq!(client.await.unwrap(), error);
        }
        assert!(values.await.unwrap() == nulls.as_bytes());
        let replies = began.elapsed();
        println!("large requests: every reply after {replies:?}");
        for client in halves {
            held.push(client.await.unwrap());
        }
        sampled(&mut samples, &mut views, true).await;
        // a busy host can give a writer fewer than its sample while the requests take their time: the
        // last one stays pending until each writer has it. the counts are judged below
        let lacking = || counts.iter().any(|n| n.load(Ordering::SeqCst) < MIN_SETS);
        while lacking() && Instant::now() < limit {
            sleep(Duration::from_millis(50)).await;
        }
        pending.store(false, Ordering::SeqCst);
        latch.write_all(&[*last]).await.unwrap();
        let mut reply = vec![0; error.len()];
        latch.read_exact(&mut reply).await.unwrap();
        assert_eq!(reply, error);
        // a node that was held up is missed only after a while
        sleep(Duration::from_secs(3).saturating_sub(began.elapsed())).await;
        while let Ok(sample) = samples.try_recv() {
            views.push(sample.unwrap());
        }
        sampled(&mut samples, &mut views, false).await;
    })
    .await
    .expect("every large request has its reply");
    let took = began.elapsed();
    stop.send(true).unwrap();
    for (i, writer) in writers.into_iter().enumerate() {
        let (slowest, begun) = writer.await.expect("writer");
        let count = begun.len();
        println!(
            "large requests for {took:?}: node {i} did {count} SET in the whole run of its writer, also \
             outside the time with a pending request, the slowest in {slowest:?}"
        );
        assert!(
            has_sample(&begun, limit),
            "node {i} did {count} SET, not {MIN_SETS} of them before the limit of the wait"
        );
        assert!(slowest < SLOWEST, "node {i}: a SET took {slowest:?}");
    }
    println!(
        "large requests: {} views, {} of them while one was pending",
        views.len(),
        views.iter().filter(|view| view.pending).count()
    );
    report("large requests", full_views(&views, NODES));
    drop(held);
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn prepared_commands_reach_all_three_nodes() {
    let cluster = start(ClusterOpts::default()).await;
    let mut clients = (0..NODES).map(|i| cluster.client(i)).collect::<Vec<_>>();
    const KEYS: i64 = 16_384;
    const COMMANDS: i64 = 4_096;
    let backend_times = async |phase: &str| {
        let stats: String = cluster
            .backend(0)
            .query_as(cmd("INFO").arg("commandstats"))
            .await
            .unwrap();
        for row in stats.lines().filter(|row| {
            [
                "cmdstat_mset:",
                "cmdstat_del:",
                "cmdstat_incr:",
                "cmdstat_xread:",
            ]
            .iter()
            .any(|name| row.starts_with(name))
        }) {
            println!("backend_node=0 phase={phase} {row}");
        }
    };
    backend_times("before").await;
    let wide = async {
        let mut writer = cluster.client(0);
        let mut mset = cmd("MSET");
        let mut del = cmd("DEL");
        for i in 0..KEYS {
            let key = format!("prepared:{i}");
            mset.arg(&key).arg(i);
            del.arg(&key);
        }
        assert_eq!(writer.query(&mset).await.unwrap(), Value::Okay);
        assert_eq!(writer.query(&del).await.unwrap(), Value::Int(KEYS));
        let mut txn = redis::pipe();
        txn.atomic();
        for _ in 0..COMMANDS {
            txn.cmd("INCR").arg("counter");
        }
        let expected = (1..=COMMANDS).map(Value::Int).collect();
        assert_eq!(
            writer.query_pipe(&txn).await.unwrap(),
            Value::Array(expected)
        );
    };
    let streams = async {
        let name = "x".repeat(1024 * 1024);
        let read = || {
            let mut q = cmd("XREAD");
            q.arg("BLOCK")
                .arg(3000)
                .arg("STREAMS")
                .arg(&name)
                .arg("0-0");
            q
        };
        let (mut a, mut b, mut writer) = (cluster.client(0), cluster.client(0), cluster.client(1));
        let (qa, qb) = (read(), read());
        let mut add = cmd("XADD");
        add.arg(&name).arg("1-0").arg("f").arg("v");
        let (first, second, inserted) =
            tokio::join!(a.query(&qa), b.query(&qb), writer.query(&add));
        assert!(matches!(inserted.unwrap(), Value::BulkString(id) if id == b"1-0"));
        let first = first.unwrap();
        assert!(matches!(first, Value::Array(_)));
        assert_eq!(second.unwrap(), first);
    };
    with_set_probes(
        &cluster,
        "MSET/DEL 16384 keys, EXEC 4096 commands, two XREADs 1 MiB",
        async {
            tokio::join!(wide, streams);
        },
    )
    .await;
    backend_times("after").await;
    let value_len = 16 * 1024 * 1024 - 512;
    let mut large = cmd("SET");
    large.arg("peer-value").arg(vec![0x61_u8; value_len]);
    let mut receiver = cluster.client(1);
    with_set_probes(&cluster, "peer value 16776704 bytes", async {
        assert_eq!(clients[0].query(&large).await.unwrap(), Value::Okay);
        receiver.sync().await.unwrap();
        assert_eq!(
            receiver
                .query(cmd("STRLEN").arg("peer-value"))
                .await
                .unwrap(),
            Value::Int(value_len as i64)
        );
    })
    .await;
    for client in &mut clients {
        client.sync().await.unwrap();
        assert_eq!(
            client.query(cmd("STRLEN").arg("peer-value")).await.unwrap(),
            Value::Int(value_len as i64)
        );
        assert_eq!(client.info().await.unwrap().0["fenced"], "0");
    }
    assert_converged(&cluster).await;
}

async fn with_set_probes(cluster: &Cluster, name: &str, work: impl Future<Output = ()>) {
    let done = AtomicBool::new(false);
    let mut origin_probe = cluster.client(0);
    let mut peer_probe = cluster.client(1);
    for probe in [&mut origin_probe, &mut peer_probe] {
        probe.info().await.unwrap();
    }
    let began = Instant::now();
    let work = async {
        work.await;
        done.store(true, Ordering::Release);
        began.elapsed()
    };
    let probe = async |mut client: valkeyraft_check::client::Client| {
        let mut samples = Vec::new();
        while !done.load(Ordering::Acquire) {
            let start = began.elapsed();
            assert_eq!(
                client
                    .query(cmd("SET").arg(format!("probe:{}", client.node())).arg(1))
                    .await
                    .unwrap(),
                Value::Okay
            );
            samples.push((start, began.elapsed()));
            sleep(Duration::from_millis(10)).await;
        }
        samples
    };
    let (window, origin, peer) = tokio::join!(work, probe(origin_probe), probe(peer_probe));
    for (node, samples) in [(0, origin), (1, peer)] {
        let completed = samples.iter().any(|(_, end)| *end <= window);
        println!("node={node} case={name} window={window:?} ordinary_SET_intervals={samples:?}");
        assert!(completed, "node {node} made no SET during replication");
    }
}
