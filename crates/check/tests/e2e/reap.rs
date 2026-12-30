//! B8: the background reap on a three-node cluster

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use redis::{Cmd, Value, cmd};
use tokio::time::sleep;
use valkeyraft_check::{client::Client, latency::percentile};

use super::{
    Cluster, ClusterOpts, Mode, NODES, QUIESCE, Turn, assert_converged, converge, start,
    wait_evicted,
};

const REAPER: usize = 0;
/// from the last deadline until the keys are gone everywhere, with the default interval
const WINDOW: Duration = Duration::from_secs(5);

pub(super) fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub(super) async fn sleep_until(wall: u64) {
    sleep(Duration::from_millis(wall.saturating_sub(wall_ms()))).await;
}

fn command(words: &[&str]) -> Cmd {
    let mut command = cmd(words[0]);
    command.arg(&words[1..]);
    command
}

async fn run(client: &mut Client, words: &[&str]) -> Value {
    client
        .query(&command(words))
        .await
        .unwrap_or_else(|e| panic!("{words:?}: {e}"))
}

/// the clock of a backend, in unix ms
pub(super) async fn time_ms(client: &mut Client) -> u64 {
    let (s, us): (u64, u64) = client.query_as(&cmd("TIME")).await.expect("TIME");
    s * 1000 + us / 1000
}

/// direct connections to the backends: nothing a test reads here passes a node or the log
pub(super) struct Backends(Vec<Client>);

impl Backends {
    pub(super) fn of(cluster: &Cluster) -> Self {
        Self((0..NODES).map(|i| cluster.backend(i)).collect())
    }

    /// (keys, expires) of every client database in INFO keyspace, checked against DBSIZE
    async fn keyspace(&mut self, node: usize) -> BTreeMap<u8, (usize, usize)> {
        let client = &mut self.0[node];
        let info: String = client
            .query_as(&command(&["INFO", "keyspace"]))
            .await
            .unwrap();
        let mut dbs = BTreeMap::new();
        for (db, stats) in info.lines().filter_map(|line| line.split_once(':')) {
            let db: u8 = db.strip_prefix("db").unwrap().parse().unwrap();
            let stat = |name: &str| -> usize {
                let mut stats = stats.split(',').filter_map(|stat| stat.split_once('='));
                stats
                    .find(|(key, _)| *key == name)
                    .unwrap()
                    .1
                    .parse()
                    .unwrap()
            };
            dbs.insert(db, (stat("keys"), stat("expires")));
        }
        dbs.remove(&16);
        dbs
    }

    async fn dbsize(&mut self, node: usize, db: u8) -> usize {
        let client = &mut self.0[node];
        assert_eq!(run(client, &["SELECT", &db.to_string()]).await, Value::Okay);
        client.query_as(&command(&["DBSIZE"])).await.unwrap()
    }

    /// until every backend's own clock is past `wall`. it decides what a read hides, and in the VM of
    /// docker it can be tens of milliseconds behind the host's
    pub(super) async fn sleep_past(&mut self, wall: u64) {
        for client in &mut self.0 {
            loop {
                let now = time_ms(client).await;
                if now > wall {
                    break;
                }
                sleep(Duration::from_millis(wall - now + 1)).await;
            }
        }
    }

    /// waits until the keyspace of each of `nodes` is `want`
    async fn wait(
        &mut self,
        nodes: &[usize],
        want: &BTreeMap<u8, (usize, usize)>,
        limit: Duration,
    ) {
        let deadline = Instant::now() + limit;
        for &node in nodes {
            loop {
                let got = self.keyspace(node).await;
                if got == *want {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "node {node}: {got:?}, want {want:?}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

pub(super) async fn reaped(cluster: &Cluster, node: usize) -> i64 {
    let info = cluster.client(node).info().await.expect("RING INFO");
    info.num("reaped_keys_total").expect("reaped_keys_total")
}

/// writes `n` strings named after `prefix` with one deadline through `node`
async fn expiring(cluster: &Cluster, node: usize, prefix: &str, n: usize, deadline: u64) {
    let mut client = cluster.client(node);
    for first in (0..n).step_by(500) {
        let last = n.min(first + 500);
        let mut msetex = cmd("MSETEX");
        msetex.arg(last - first);
        for i in first..last {
            msetex.arg(format!("{prefix}:{i}")).arg("v");
        }
        msetex.arg("PXAT").arg(deadline);
        assert_eq!(client.query(&msetex).await.expect("MSETEX"), Value::Int(1));
    }
}

/// a deadline that a host as slow as it was during `took` keeps: the same steps have just taken that
pub(super) fn soon(took: Duration) -> u64 {
    wall_ms() + 3000 + 5 * took.as_millis() as u64
}

fn assert_before(deadline: u64) {
    assert!(wall_ms() < deadline, "the host got slower during this test");
}

/// `expiring` with a deadline that is still to come when the write is done
async fn expiring_soon(cluster: &Cluster, node: usize, prefix: &str, n: usize) -> u64 {
    let started = Instant::now();
    expiring(cluster, node, prefix, n, wall_ms() + 3_600_000).await;
    let took = started.elapsed();
    println!("b8: {n} keys {prefix} written in {took:?}");
    let deadline = soon(took);
    expiring(cluster, node, prefix, n, deadline).await;
    assert_before(deadline);
    deadline
}

/// the exit criterion: keys of every type in several databases expire with no further traffic and
/// leave DBSIZE and INFO keyspace on every node, with equal digests; then an idle cluster writes
/// nothing, and a node that replays the log into an empty backend gets the same state
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b8_expired_keys_leave_every_backend() {
    const DBS: [u8; 3] = [0, 3, 15];
    const PER_TYPE: usize = 8;
    const STRINGS: usize = 700;
    const TYPES: [&[&str]; 8] = [
        &["SET", "v"],
        &["SETBIT", "7", "1"],
        &["RPUSH", "a", "b"],
        &["SADD", "a", "b"],
        &["HSET", "f", "v"],
        &["ZADD", "1", "a"],
        &["XADD", "1-1", "f", "v"],
        &["PFADD", "a", "b"],
    ];
    let mut cluster = start(ClusterOpts::default()).await;
    let mut backends = Backends::of(&cluster);
    let far = (wall_ms() + 3_600_000).to_string();
    // the deadline of all but two keys of every database: two writes on each node
    let expire = async |clients: &mut Vec<Client>, pxat: String| {
        let sets = std::mem::take(clients).into_iter().map(|mut client| {
            let pxat = pxat.clone();
            tokio::spawn(async move {
                assert_eq!(run(&mut client, &["MULTI"]).await, Value::Okay);
                for t in 0..TYPES.len() {
                    for i in 0..PER_TYPE {
                        let key = format!("type:{t}:{i}");
                        run(&mut client, &["PEXPIREAT", &key, &pxat]).await;
                    }
                }
                let set = run(&mut client, &["EXEC"]).await;
                assert_eq!(
                    set,
                    Value::Array(vec![Value::Int(1); TYPES.len() * PER_TYPE])
                );
                let mut msetex = cmd("MSETEX");
                msetex.arg(STRINGS);
                for i in 0..STRINGS {
                    msetex.arg(format!("s:{i}")).arg("v");
                }
                msetex.arg("PXAT").arg(&pxat);
                assert_eq!(client.query(&msetex).await.expect("MSETEX"), Value::Int(1));
                client
            })
        });
        for set in sets.collect::<Vec<_>>() {
            clients.push(set.await.expect("deadlines"));
        }
    };
    let writers = DBS.iter().enumerate().map(|(node, &db)| {
        let mut client = cluster.client(node).with_db(db);
        let far = far.clone();
        tokio::spawn(async move {
            run(&mut client, &["SET", "plain", "v"]).await;
            run(&mut client, &["SET", "later", "v", "PXAT", &far]).await;
            for (t, words) in TYPES.iter().enumerate() {
                for i in 0..PER_TYPE {
                    let key = format!("type:{t}:{i}");
                    let mut write = vec![words[0], &key];
                    write.extend(&words[1..]);
                    run(&mut client, &write).await;
                }
            }
            client
        })
    });
    let mut clients = Vec::new();
    for writer in writers.collect::<Vec<_>>() {
        clients.push(writer.await.expect("writer"));
    }
    // a far deadline first: how long these writes take on this host
    let started = Instant::now();
    expire(&mut clients, far).await;
    let took = started.elapsed();
    println!("b8: the deadlines on each node took {took:?}");
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let expiring = TYPES.len() * PER_TYPE + STRINGS;
    let full = DBS.map(|db| (db, (expiring + 2, expiring + 1))).into();
    for node in 0..NODES {
        assert_eq!(backends.keyspace(node).await, full, "node {node}");
    }

    // then a near one for all of them
    let deadline = soon(took);
    expire(&mut clients, deadline.to_string()).await;
    assert_before(deadline);

    // no traffic through any node from here on
    sleep_until(deadline).await;
    let rest = DBS.map(|db| (db, (2, 1))).into();
    backends.wait(&[0, 1, 2], &rest, WINDOW).await;
    println!("b8: gone {} ms after the deadline", wall_ms() - deadline);
    for node in 0..NODES {
        for db in DBS {
            assert_eq!(backends.dbsize(node, db).await, 2, "node {node} db {db}");
        }
    }
    let compared = converge::compare(&cluster.backend_addrs()).await.unwrap();
    println!("{compared}");
    assert!(compared.equal());
    let info = cluster.client(REAPER).info().await.expect("RING INFO");
    assert_eq!(
        info.num("reaped_keys_total"),
        Some((expiring * DBS.len()) as i64)
    );
    let p99 = info.num("reap_latency_ms_p99").unwrap();
    println!(
        "b8: reap latency p50 {:?} p99 {p99} ms",
        info.num("reap_latency_ms_p50")
    );
    assert!((0..=WINDOW.as_millis() as i64).contains(&p99));
    for node in [1, 2] {
        assert_eq!(reaped(&cluster, node).await, 0, "node {node} reaped");
    }

    // three intervals with keys left, one of them with a deadline: no entry is written
    let before = compared.0[0].marker.clone();
    let proposed = info.num("proposed_total");
    sleep(Duration::from_secs(3)).await;
    let compared = converge::compare(&cluster.backend_addrs()).await.unwrap();
    assert_eq!(
        compared.0[0].marker, before,
        "an idle cluster wrote to the log"
    );
    let info = cluster.client(REAPER).info().await.expect("RING INFO");
    assert_eq!(info.num("proposed_total"), proposed);

    // replay from slot 0, the reaping node included, whose counters start again
    for node in [2, REAPER] {
        cluster.kill(node);
        cluster.restart_backend(node).await.expect("empty backend");
        let emptied = Backends::of(&cluster).keyspace(node).await;
        assert!(emptied.is_empty(), "{emptied:?}");
        cluster.restart(node).await.expect("replay with its WAL");
        assert_eq!(reaped(&cluster, node).await, 0);
    }
    Backends::of(&cluster).wait(&[0, 1, 2], &rest, WINDOW).await;
    assert_converged(&cluster).await;
}

/// what the acknowledged replies say about a key at the end
enum Left {
    Gone,
    /// its value, and whether it still has a deadline
    Value(String, bool),
}

/// one key: a short TTL, then a renewal sent around its deadline. the replies decide what is left
async fn renew(client: &mut Client, rng: &mut StdRng, key: &str) -> Left {
    let ttl: u64 = rng.random_range(80..200);
    let sent = Instant::now();
    let set = run(client, &["SET", key, "100", "PX", &ttl.to_string()]).await;
    assert_eq!(set, Value::Okay);
    let at = Duration::from_millis(ttl + rng.random_range(0..110)) - Duration::from_millis(40);
    sleep(at.saturating_sub(sent.elapsed())).await;
    match rng.random_range(0..5) {
        0 => {
            assert_eq!(run(client, &["SET", key, "new"]).await, Value::Okay);
            Left::Value("new".into(), false)
        }
        1 => match run(client, &["PERSIST", key]).await {
            Value::Int(1) => Left::Value("100".into(), false),
            Value::Int(0) => Left::Gone,
            other => panic!("PERSIST: {other:?}"),
        },
        2 => match run(client, &["PEXPIRE", key, "3600000"]).await {
            Value::Int(1) => Left::Value("100".into(), true),
            Value::Int(0) => Left::Gone,
            other => panic!("PEXPIRE: {other:?}"),
        },
        3 => match run(client, &["SET", key, "new", "PX", "3600000", "GET"]).await {
            Value::Nil | Value::BulkString(_) => Left::Value("new".into(), true),
            other => panic!("SET GET: {other:?}"),
        },
        _ => {
            let Value::Int(count) = run(client, &["INCR", key]).await else {
                panic!("INCR");
            };
            let persisted = run(client, &["PERSIST", key]).await;
            match (count, persisted) {
                // the key had expired: INCR made a new one without a deadline
                (1, Value::Int(0)) => Left::Value("1".into(), false),
                (101, Value::Int(1)) => Left::Value("101".into(), false),
                // it expired between the two commands
                (101, Value::Int(0)) => Left::Gone,
                other => panic!("INCR, PERSIST: {other:?}"),
            }
        }
    }
}

/// keys renewed through every node while the reaper deletes expired ones: the final state is the
/// one the acknowledged replies describe, on every node
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b8_renewed_keys_survive_a_concurrent_reap() {
    const CLIENTS: usize = 72;
    const KEYS: usize = 20;
    let cluster = start(ClusterOpts {
        reap_interval_ms: 5,
        ..ClusterOpts::default()
    })
    .await;
    let seed: u64 = rand::random();
    println!("b8 renewals: seed {seed}");
    let writers: Vec<_> = (0..CLIENTS)
        .map(|id| {
            let mut client = cluster.client(id % NODES);
            let mut rng = StdRng::seed_from_u64(seed.wrapping_add(id as u64));
            tokio::spawn(async move {
                let mut model = Vec::new();
                for i in 0..KEYS {
                    let key = format!("renew:{id}:{i}");
                    let left = renew(&mut client, &mut rng, &key).await;
                    model.push((key, left));
                }
                model
            })
        })
        .collect();
    let mut model = Vec::new();
    for writer in writers {
        model.extend(writer.await.expect("writer"));
    }
    let kept = model
        .iter()
        .filter(|(_, left)| matches!(left, Left::Value(..)))
        .count();
    let timed = model
        .iter()
        .filter(|(_, left)| matches!(left, Left::Value(_, true)))
        .count();
    let gone = model.len() - kept;
    let background = reaped(&cluster, REAPER).await;
    println!(
        "b8 renewals: kept {kept}, expired first {gone}, reaped in the background {background}"
    );
    assert!(
        kept >= 100 && gone >= 50 && background >= 20,
        "no race was exercised"
    );

    let mut backends = Backends::of(&cluster);
    let want = BTreeMap::from([(0, (kept, timed))]);
    backends.wait(&[0, 1, 2], &want, WINDOW).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let model = Arc::new(model);
    let readers: Vec<_> = (0..NODES)
        .map(|node| {
            let (mut client, model) = (cluster.client(node), model.clone());
            tokio::spawn(async move {
                for (key, left) in model.iter() {
                    let get = command(&["GET", key]);
                    let value: Option<String> = client.query_as(&get).await.unwrap();
                    let ttl: i64 = client.query_as(&command(&["PTTL", key])).await.unwrap();
                    match left {
                        Left::Gone => assert_eq!(value, None, "{key} on node {node}"),
                        Left::Value(want, deadline) => {
                            assert_eq!(value.as_ref(), Some(want), "{key} on node {node}");
                            assert_eq!(ttl > 0, *deadline, "{key} on node {node}: PTTL {ttl}");
                        }
                    }
                }
            })
        })
        .collect();
    for reader in readers {
        reader.await.expect("reader");
    }
    assert_converged(&cluster).await;
}

/// the job follows the view: a restarted backend of the reaping node is recovered without traffic,
/// a partition hands the job to the next node and its heal hands it back, and so does a crash
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b8_the_next_node_takes_over() {
    const N: usize = 300;
    const NEXT: usize = 1;
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        reap_interval_ms: 300,
        ..ClusterOpts::default()
    })
    .await;
    let empty = BTreeMap::new();
    let all = [0, 1, 2];

    // the backend restarts empty under the running node
    let deadline = expiring_soon(&cluster, REAPER, "restart", N).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    cluster
        .restart_backend_under_node(REAPER)
        .await
        .expect("restart the reaper's backend");
    sleep_until(deadline).await;
    Backends::of(&cluster).wait(&all, &empty, WINDOW).await;
    assert_converged(&cluster).await;
    assert_eq!(reaped(&cluster, REAPER).await, N as i64);

    // a partitioned reaper deletes nothing, not even on its own backend
    let mut backends = Backends::of(&cluster);
    let mut isolated = cluster.client(REAPER);
    let deadline = expiring_soon(&cluster, REAPER, "partition", N).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    for peer in [1, 2] {
        isolated.isolate(peer).await.expect("isolate");
    }
    assert_before(deadline);
    sleep_until(deadline).await;
    backends.wait(&[1, 2], &empty, WINDOW).await;
    assert_eq!(reaped(&cluster, NEXT).await, N as i64);
    assert_eq!(backends.dbsize(REAPER, 0).await, N);
    isolated.heal(None).await.expect("heal");
    backends.wait(&all, &empty, WINDOW).await;
    assert_converged(&cluster).await;

    // the reaper dies
    cluster.kill(REAPER);
    // the first write would wait for that, and its time counts for the deadline
    wait_evicted(&cluster, REAPER).await;
    sleep_until(expiring_soon(&cluster, NEXT, "crash", N).await).await;
    backends.wait(&[1, 2], &empty, WINDOW).await;
    assert_eq!(reaped(&cluster, NEXT).await, 2 * N as i64);

    // and comes back
    cluster.restart(REAPER).await.expect("restart the reaper");
    sleep_until(expiring_soon(&cluster, NEXT, "back", N).await).await;
    backends.wait(&all, &empty, WINDOW).await;
    assert_converged(&cluster).await;
    assert_eq!(reaped(&cluster, REAPER).await, N as i64);
    assert_eq!(reaped(&cluster, NEXT).await, 2 * N as i64);
}

/// a WATCH across a background reap: a key seen live aborts (rule (b) of B1) whichever node
/// watched it, a key already expired when watched does not, and neither does another key of the
/// same reaped database
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b8_watch_across_a_background_reap() {
    let cluster = start(ClusterOpts::default()).await;
    let mut writer = cluster.client(1).with_mode(Mode::Full);
    let far = wall_ms() + 3_600_000;
    let mut deadline = far;
    let mut watchers = Vec::new();
    // the first round shows how long it takes
    for last in [false, true] {
        let started = Instant::now();
        watchers.clear();
        for (key, pxat) in [("dies", deadline), ("stays", far)] {
            run(&mut writer, &["SET", key, "v", "PXAT", &pxat.to_string()]).await;
        }
        for (key, aborts) in [("dies", true), ("stays", false)] {
            for node in 0..NODES {
                let mut client = cluster.client(node);
                assert_eq!(run(&mut client, &["WATCH", key]).await, Value::Okay);
                watchers.push((client, key, aborts));
            }
        }
        if !last {
            println!(
                "b8: both keys written and watched in {:?}",
                started.elapsed()
            );
            deadline = soon(started.elapsed());
        }
    }
    assert_before(deadline);
    sleep_until(deadline).await;
    let mut backends = Backends::of(&cluster);
    backends.sleep_past(deadline).await;
    for node in 0..NODES {
        let mut client = cluster.client(node);
        assert_eq!(run(&mut client, &["EXISTS", "dies"]).await, Value::Int(0));
        assert_eq!(run(&mut client, &["WATCH", "dies"]).await, Value::Okay);
        watchers.push((client, "dies, expired", false));
    }
    let rest = BTreeMap::from([(0, (1, 1))]);
    backends.wait(&[0, 1, 2], &rest, WINDOW).await;
    assert_eq!(reaped(&cluster, REAPER).await, 1);

    for (client, key, aborts) in &mut watchers {
        assert_eq!(run(client, &["MULTI"]).await, Value::Okay);
        let exec = run(client, &["EXEC"]).await;
        let want = if *aborts {
            Value::Nil
        } else {
            Value::Array(vec![])
        };
        assert_eq!(exec, want, "{key} watched on node {}", client.node());
    }
    assert_converged(&cluster).await;
}

/// SET latency of one client per node for `span`
async fn set_latency(cluster: &Cluster, span: Duration) -> String {
    let until = Instant::now() + span;
    let tasks: Vec<_> = (0..NODES)
        .map(|node| {
            let mut client = cluster.client(node);
            tokio::spawn(async move {
                let set = command(&["SET", &format!("load:{node}"), "v"]);
                let mut times = Vec::new();
                while Instant::now() < until {
                    let sent = Instant::now();
                    client.query(&set).await.expect("SET");
                    times.push(sent.elapsed());
                }
                times
            })
        })
        .collect();
    let mut times = Vec::new();
    for task in tasks {
        times.extend(task.await.expect("load"));
    }
    times.sort_unstable();
    let ms = |p| percentile(&times, p).as_secs_f64() * 1e3;
    format!(
        "SET n={} p50={:.2} p99={:.2} max={:.2} ms",
        times.len(),
        ms(50.0),
        ms(99.0),
        ms(100.0)
    )
}

/// a measurement, not a gate (docs/E2E.md): reap latency and SET latency with 200k keys
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b8_measure_200k_keys() {
    const N: usize = 200_000;
    const SPAN: Duration = Duration::from_secs(15);
    if std::env::var("VR_REAP_BENCH").as_deref() != Ok("1") {
        println!("skipped: set VR_REAP_BENCH=1 to measure");
        return;
    }
    for (fsync, reap_interval_ms) in [
        ("always", 0),
        ("always", 1000),
        ("never", 0),
        ("never", 1000),
    ] {
        let cluster = start(ClusterOpts {
            fsync,
            reap_interval_ms,
            turn: Turn::Alone,
            ..ClusterOpts::default()
        })
        .await;
        let on = if reap_interval_ms == 0 { "off" } else { "on" };
        println!("fsync {fsync}");
        println!("reap {on}, empty: {}", set_latency(&cluster, SPAN).await);
        expiring(&cluster, 1, "live", N, wall_ms() + 3_600_000).await;
        let load = set_latency(&cluster, SPAN).await;
        println!("reap {on}, {N} live keys with a TTL: {load}");
        let deadline = wall_ms() + 60_000;
        expiring(&cluster, 1, "dead", N, deadline).await;
        assert!(wall_ms() < deadline, "loading took too long");
        let mut backends = Backends::of(&cluster);
        sleep_until(deadline).await;
        let empty = tokio::spawn(async move {
            let left = BTreeMap::from([(0, (N + NODES, N))]);
            if reap_interval_ms > 0 {
                backends
                    .wait(&[0, 1, 2], &left, Duration::from_secs(120))
                    .await;
                println!(
                    "reap on: {N} keys gone {} ms after the deadline",
                    wall_ms() - deadline
                );
            }
        });
        let load = set_latency(&cluster, SPAN).await;
        println!("reap {on}, {N} live and {N} expired keys: {load}");
        empty.await.expect("wait for the reap");
        if reap_interval_ms > 0 {
            for run in 0..5 {
                let deadline = wall_ms() + 1000 + run * 170;
                expiring(&cluster, 1, "few", 250, deadline).await;
                sleep_until(deadline + 8000).await;
            }
            let info = cluster.client(REAPER).info().await.expect("RING INFO");
            println!(
                "reap latency with {N} live keys, last 1024 keys: p50 {} p99 {} ms, {} reaped",
                info.0["reap_latency_ms_p50"],
                info.0["reap_latency_ms_p99"],
                info.0["reaped_keys_total"]
            );
        }
    }
}
