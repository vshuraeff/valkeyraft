//! end-to-end scenarios against a 3-node cluster, gates G2-G7 of docs/decisions.md section 8.
//! needs docker and a release build of the node, see docs/E2E.md:
//!   cargo build --release -p valkeyraft-server
//!   VR_E2E=1 cargo test -p valkeyraft-check --test e2e -- --ignored --nocapture

use std::{
    collections::BTreeMap,
    ops::Range,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Result;
use redis::{FromRedisValue, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};
use valkeyraft_check::{
    check::{self, Lin},
    client::{CallError, Client, Mode},
    cluster::{
        self, Backends, Cluster, ClusterOpts, IMAGE, NODES, PROFILE_OPTS, READY_TIMEOUT, Turn,
    },
    converge,
    history::{Call, Op, Outcome, Recorder, Ret},
    latency,
    workload::{self, MixedStats},
};
use valkeyraft_testbed::LastWill;

#[path = "e2e/admin.rs"]
mod admin;
#[path = "e2e/apply.rs"]
mod apply;
#[path = "e2e/blocking.rs"]
mod blocking;
#[path = "e2e/client_admin.rs"]
mod client_admin;
#[path = "e2e/client_tls.rs"]
mod client_tls;
#[path = "e2e/clock.rs"]
mod clock;
#[path = "e2e/drain.rs"]
mod drain;
#[path = "e2e/dual.rs"]
mod dual;
#[path = "e2e/fences.rs"]
mod fences;
#[path = "e2e/kept.rs"]
mod kept;
#[path = "e2e/large_requests.rs"]
mod large_requests;
#[path = "e2e/lifecycle.rs"]
mod lifecycle;
#[path = "e2e/membership.rs"]
mod membership;
#[path = "e2e/pubsub.rs"]
mod pubsub;
#[path = "e2e/reap.rs"]
mod reap;
#[path = "e2e/rollout.rs"]
mod rollout;
#[path = "e2e/scripts.rs"]
mod scripts;
#[path = "e2e/spop.rs"]
mod spop;
#[path = "e2e/tracking_quorum.rs"]
mod tracking_quorum;
#[path = "e2e/transaction_replies.rs"]
mod transaction_replies;
#[path = "e2e/upgrade.rs"]
mod upgrade;
#[path = "e2e/wan.rs"]
mod wan;
#[path = "e2e/watch.rs"]
mod watch;
#[path = "e2e/watch_edges.rs"]
mod watch_edges;

const QUIESCE: Duration = Duration::from_secs(30);
/// a workload that made less progress than this has proven nothing: successful operations
/// needed over all nodes and on each node (on top of the half-of-attempts rule of check::require)
const MIN_OK: usize = 50;
const MIN_OK_NODE: usize = 10;
/// a busy host has run 21 good operations in 25 s where 50 are needed. a load ends as soon as it has
/// its counts, so only a run that fails takes this long
const G2_LIMIT: Duration = Duration::from_secs(60);
const G6_LIMIT: Duration = Duration::from_secs(40);
/// the load of G4 lasts this long at least
const G4_LOAD: Duration = Duration::from_secs(10);
/// and until each group of drivers has the samples that the gate needs, this long at most: a busy
/// host has run 302 to 349 operations of all three groups in 10 s, where the register group needs
/// 50 good SETs of its own and had 42 to 49
const G4_LIMIT: Duration = Duration::from_secs(60);
/// a SAVE writes the whole dataset to a disk that other runs on this host can keep busy
const SAVE_LIMIT: Duration = Duration::from_secs(30);

async fn start(opts: ClusterOpts) -> Cluster {
    Cluster::start(opts)
        .await
        .unwrap_or_else(|e| panic!("cluster start: {e:#}"))
}

async fn assert_converged(cluster: &Cluster) {
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let conv = converge::compare(&cluster.backend_addrs())
        .await
        .expect("convergence tool");
    println!("{conv}");
    assert!(conv.equal(), "backends diverged:\n{conv}");
}

/// one value per node, read after RING SYNC on that node
async fn finals<T: FromRedisValue>(cluster: &Cluster, cmd: &redis::Cmd) -> Vec<T> {
    let mut out = Vec::new();
    for i in 0..NODES {
        let mut c = cluster.client(i);
        c.sync().await.expect("RING SYNC");
        out.push(c.query_as(cmd).await.expect("final read"));
    }
    out
}

/// SAVE on the backend of `node`, on a connection of its own, because a client takes its time limit when it
/// connects. the backend sees the end of the child of a take up to 100 ms late, and refuses until then
async fn save_backend(cluster: &Cluster, node: usize) {
    const BUSY: &str = "ERR Background save already in progress";
    let mut backend = cluster.backend(node).with_timeout(SAVE_LIMIT);
    let asked = Instant::now();
    let reply = loop {
        let reply = backend.query(&redis::cmd("SAVE")).await;
        let busy = matches!(&reply, Err(CallError::Failed(text)) if text == BUSY);
        if !busy || asked.elapsed() > SAVE_LIMIT {
            break reply;
        }
        sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(reply, Ok(Value::Okay), "SAVE on backend {node}");
}

/// `per_node` clients on every node, client ids from `first_id`, each driving `make(id)`
fn drivers<F>(
    cluster: &Cluster,
    rec: &Arc<Recorder>,
    per_node: usize,
    first_id: usize,
    mode: Mode,
    until: Instant,
    make: impl Fn(usize) -> F,
) -> Vec<JoinHandle<()>>
where
    F: FnMut(u64) -> Option<Call> + Send + 'static,
{
    (first_id..first_id + per_node * NODES)
        .map(|id| {
            let c = cluster.client(id % NODES).with_mode(mode);
            tokio::spawn(workload::drive(rec.clone(), id, c, until, make(id)))
        })
        .collect()
}

/// the load of a scenario that ends it when it has seen enough: a call of `next` until `stop` is set
fn until_stopped(
    stop: &Arc<AtomicBool>,
    mut next: impl FnMut(u64) -> Option<Call> + Send + 'static,
) -> impl FnMut(u64) -> Option<Call> + Send + 'static {
    let stop = stop.clone();
    move |n| (!stop.load(Ordering::Relaxed)).then(|| next(n)).flatten()
}

/// waits until `enough` accepts the successful operations of the load, at most until `limit`: the
/// speed of the host decides how long that takes, not whether the test passes. `enough` sees no
/// failed operation, so a load goes on for missing counts alone, and a ratio is judged once, on the
/// complete history after the join. returns the verdict on the counts
async fn reach(
    load: impl Fn() -> Vec<Op>,
    limit: Instant,
    enough: impl Fn(&[Op]) -> check::Verdict,
) -> check::Verdict {
    loop {
        let mut ops = load();
        ops.retain(|o| matches!(o.outcome, Outcome::Ok(_)));
        let verdict = enough(&ops);
        if verdict.is_ok() || Instant::now() >= limit {
            return verdict;
        }
        sleep(Duration::from_millis(50)).await;
    }
}

/// waits until the peers have `node`, which is down, out of their views and so revoke its slots
async fn wait_evicted(cluster: &Cluster, node: usize) {
    let until = Instant::now() + READY_TIMEOUT;
    for peer in (0..NODES).filter(|&peer| peer != node) {
        let mut client = cluster.client(peer);
        while client
            .info()
            .await
            .expect("RING INFO")
            .view()
            .contains(&node)
        {
            assert!(Instant::now() < until, "node {peer} keeps node {node}");
            sleep(Duration::from_millis(50)).await;
        }
    }
}

async fn join(tasks: Vec<JoinHandle<()>>) {
    for t in tasks {
        t.await.expect("workload task");
    }
}

/// the complete history of a load that was told to stop or has reached its limit: its drivers begin
/// no call any more, and each records its last one before its task ends
async fn history(rec: &Recorder, tasks: Vec<JoinHandle<()>>) -> Vec<Op> {
    join(tasks).await;
    rec.ops()
}

fn report(name: &str, verdict: check::Verdict) {
    if let Err(errs) = verdict {
        panic!("{name} checker failed:\n{}", errs.join("\n"));
    }
}

/// without the background reap, so that copies of one key that differ are still there to compare
/// after their deadlines, unless the scenario is about the reaper
async fn g3(mode: Mode, reap_interval_ms: u64) {
    const CLIENTS: usize = 2 * NODES;
    const MIN_COMMANDS: u64 = 200;
    let cluster = start(ClusterOpts {
        reap_interval_ms,
        ..ClusterOpts::default()
    })
    .await;
    let mut total = MixedStats::default();
    // a busy host can need more than one round to collect the sample, in every mode
    for round in 0..6 {
        let until = Instant::now() + Duration::from_secs(10);
        let tasks: Vec<_> = (0..CLIENTS)
            .map(|id| {
                let c = cluster
                    .client(id % NODES)
                    .with_mode(mode)
                    .with_db((id % 3) as u8);
                tokio::spawn(workload::mixed(c, (round * CLIENTS + id) as u64, until))
            })
            .collect();
        for t in tasks {
            let s = t.await.expect("workload task");
            total.ok += s.ok;
            total.err += s.err;
            total.unknown += s.unknown;
        }
        if total.ok >= MIN_COMMANDS {
            break;
        }
    }
    println!("g3 {mode}: {total:?}");
    if let Err(e) = total.require(MIN_COMMANDS) {
        panic!("g3 {mode}: {e}");
    }
    assert_converged(&cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g3_convergence_async() {
    g3(Mode::Async, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g3_convergence_quorum() {
    g3(Mode::Quorum, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g3_convergence_full() {
    g3(Mode::Full, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g3_convergence_with_the_background_reap() {
    g3(Mode::Quorum, ClusterOpts::default().reap_interval_ms).await;
}

const REGISTER_KEYS: usize = 20;

fn is_incr(o: &Op, key: &str) -> bool {
    matches!(&o.call, Call::Incr { key: k } if k == key)
}

/// the progress that G4 needs of one group of drivers, or of a part of it
type Progress = fn(&[Op]) -> check::Verdict;

fn g4_progress(ops: &[Op], what: &str, keep: fn(&Op) -> bool) -> check::Verdict {
    check::require_each_node(ops, what, NODES, keep, MIN_OK, MIN_OK_NODE)
}

fn g4_incr(ops: &[Op]) -> check::Verdict {
    g4_progress(ops, "INCR g4:c", |o| is_incr(o, "g4:c"))
}

fn g4_rpush(ops: &[Op]) -> check::Verdict {
    g4_progress(
        ops,
        "RPUSH g4:l",
        |o| matches!(&o.call, Call::Rpush { key, .. } if key == "g4:l"),
    )
}

fn g4_register(ops: &[Op]) -> check::Verdict {
    check::all([
        g4_progress(ops, "register SET", |o| matches!(o.call, Call::Set { .. })),
        g4_progress(ops, "register GET", |o| matches!(o.call, Call::Get { .. })),
    ])
}

/// G4 verdict: every workload made progress (overall and on each node), then the checkers
fn g4_gate(
    ops: &[Op],
    counters: &[i64],
    lists: &[Vec<String>],
    lin: &BTreeMap<String, Lin>,
) -> check::Verdict {
    check::all([
        g4_incr(ops),
        g4_rpush(ops),
        g4_register(ops),
        check::counter(ops, "g4:c", counters),
        check::list(ops, "g4:l", lists),
        check::register_verdict(lin, REGISTER_KEYS / 2),
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g4_histories() {
    const PER_KEY: usize = 120;
    let cluster = start(ClusterOpts::default()).await;
    let rec = Arc::new(Recorder::default());
    let began = Instant::now();
    let limit = began + G4_LIMIT;
    let [incrs, rpushes, registers] = std::array::from_fn(|_| Arc::new(AtomicBool::new(false)));
    let budgets = workload::register_budgets(REGISTER_KEYS);
    // register histories are only linearizable when writes are acked after ordering: never async
    let mut tasks = drivers(&cluster, &rec, 2, 0, Mode::Quorum, limit, |_| {
        until_stopped(&incrs, workload::incr("g4:c"))
    });
    tasks.extend(drivers(&cluster, &rec, 2, 100, Mode::Quorum, limit, |id| {
        until_stopped(&rpushes, workload::rpush("g4:l", id))
    }));
    tasks.extend(drivers(&cluster, &rec, 2, 200, Mode::Quorum, limit, |id| {
        until_stopped(&registers, workload::register(budgets.clone(), PER_KEY, id))
    }));
    sleep(G4_LOAD).await;
    let end = async |stop: &AtomicBool, progress: Progress| {
        // the end of the load: the gate judges what a group has at the limit
        let _ = reach(|| rec.ops(), limit, progress).await;
        stop.store(true, Ordering::Relaxed);
    };
    tokio::join!(
        end(&incrs, g4_incr),
        end(&rpushes, g4_rpush),
        end(&registers, g4_register)
    );
    let ops = history(&rec, tasks).await;
    let took = began.elapsed();
    check_histories(&cluster, &ops, took).await;
}

async fn check_histories(cluster: &Cluster, ops: &[Op], took: Duration) {
    cluster.quiesce(QUIESCE).await.expect("quiesce");

    let counters: Vec<Option<i64>> = finals(cluster, redis::cmd("GET").arg("g4:c")).await;
    let counters: Vec<i64> = counters
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect();
    let lists: Vec<Vec<String>> =
        finals(cluster, redis::cmd("LRANGE").arg("g4:l").arg(0).arg(-1)).await;
    println!(
        "g4: {} ops in {took:?}, counter {counters:?}, list length {}",
        ops.len(),
        lists[0].len()
    );
    let lin = check::register(ops, check::DEFAULT_BUDGET);
    let count = |f: fn(&Lin) -> bool| lin.values().filter(|l| f(l)).count();
    println!(
        "g4 register: {} keys, {} linearizable, {} inconclusive",
        lin.len(),
        count(|l| matches!(l, Lin::Ok)),
        count(|l| matches!(l, Lin::Inconclusive(_)))
    );
    report("g4", g4_gate(ops, &counters, &lists, &lin));
    assert_converged(cluster).await;
}

/// when the node under test went down, when it was back, when it took writes again, and which node
/// it was
struct Crash {
    at_us: u64,
    restarted_us: u64,
    serving_us: u64,
    node: usize,
}

impl Crash {
    /// where the interval of `node` after the restart begins. PING answers before the node under test
    /// takes writes (A15), so it is judged from then; the others from the restart
    fn since(&self, node: usize) -> u64 {
        if node == self.node {
            self.serving_us
        } else {
            self.restarted_us
        }
    }
}

/// writes succeeded before the crash
fn g2_before(ops: &[Op], key: &str, at_us: u64) -> check::Verdict {
    check::require(
        ops,
        "INCR before the crash",
        |o| is_incr(o, key) && o.complete_us <= at_us,
        MIN_OK,
    )
}

/// writes succeeded after the restart, on the restarted node too
fn g2_after(ops: &[Op], key: &str, crash: &Crash) -> check::Verdict {
    let after = |o: &Op| is_incr(o, key) && o.invoke_us >= crash.since(o.node);
    check::all([
        check::require(ops, "INCR after the restart", after, MIN_OK),
        check::require(
            ops,
            "INCR on the restarted node after the restart",
            |o| o.node == crash.node && after(o),
            MIN_OK_NODE,
        ),
    ])
}

/// G2 verdict: writes succeeded before the crash and after the restart, the restarted node
/// serves writes again, and the counter bounds hold
fn g2_gate(ops: &[Op], key: &str, finals: &[i64], crash: &Crash) -> check::Verdict {
    check::all([
        g2_before(ops, key, crash.at_us),
        g2_after(ops, key, crash),
        check::counter(ops, key, finals),
    ])
}

/// the load of G2: it lasts until the scenario has seen the writes that its gate needs, at most as
/// long as the scenario says
struct G2Load {
    rec: Arc<Recorder>,
    limit: Instant,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

impl G2Load {
    /// returns when enough writes for a crash have succeeded. the load lasts `at_most` this long
    async fn start(cluster: &Cluster, at_most: Duration) -> G2Load {
        let rec = Arc::new(Recorder::default());
        let limit = Instant::now() + at_most;
        let stop = Arc::new(AtomicBool::new(false));
        let tasks = drivers(cluster, &rec, 2, 0, Mode::Quorum, limit, |_| {
            until_stopped(&stop, workload::incr("g2:c"))
        });
        let enough = |ops: &[Op]| g2_before(ops, "g2:c", u64::MAX);
        report("progress", reach(|| rec.ops(), limit, enough).await);
        G2Load {
            rec,
            limit,
            stop,
            tasks,
        }
    }
}

/// the outage of `node` and the part of G2 after it: the peers revoke its slots under load, it
/// restarts and serves writes again
async fn g2_restart(cluster: &mut Cluster, load: G2Load, node: usize, at_us: u64) {
    let G2Load {
        rec,
        limit,
        stop,
        tasks,
    } = load;
    wait_evicted(cluster, node).await;
    let evicted = rec.now_us();
    // the survivors' writes of the outage that were invoked before `end`
    let outage = |ops: &[Op], end: u64| {
        let during =
            |o: &Op| is_incr(o, "g2:c") && o.node != node && (evicted..end).contains(&o.invoke_us);
        check::require(ops, "INCR during the outage", during, MIN_OK_NODE)
    };
    let enough = |ops: &[Op]| outage(ops, u64::MAX);
    report("progress", reach(|| rec.ops(), limit, enough).await);
    let restarting = rec.now_us();
    cluster.restart(node).await.expect("restart the node");
    let restarted_us = rec.now_us();
    cluster.settled([node]).await.expect("settled");
    let crash = Crash {
        at_us,
        restarted_us,
        serving_us: rec.now_us(),
        node,
    };
    // the end of the load: the gate judges what it has at the limit
    let _ = reach(|| rec.ops(), limit, |ops| g2_after(ops, "g2:c", &crash)).await;
    stop.store(true, Ordering::Relaxed);
    g2_finish(cluster, &rec, tasks, crash).await;
    report("g2 outage", outage(&rec.ops(), restarting));
}

/// the part of G2 after the restart: drain the workload, quiesce, gate, convergence
async fn g2_finish(cluster: &Cluster, rec: &Recorder, tasks: Vec<JoinHandle<()>>, crash: Crash) {
    let ops = history(rec, tasks).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let counters: Vec<Option<i64>> = finals(cluster, redis::cmd("GET").arg("g2:c")).await;
    let counters: Vec<i64> = counters
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect();
    let count = |f: fn(&Outcome) -> bool| ops.iter().filter(|o| f(&o.outcome)).count();
    println!(
        "g2: counter {counters:?}, acked {}, indeterminate {}, failed {}",
        count(|o| matches!(o, Outcome::Ok(_))),
        count(|o| matches!(o, Outcome::Unknown(_))),
        count(|o| matches!(o, Outcome::Fail(_)))
    );
    report("g2", g2_gate(&ops, "g2:c", &counters, &crash));
    assert_converged(cluster).await;
}

/// stress case: an uncontrolled SIGKILL under load; it does not prove either persistence cut,
/// the g2_failpoint tests do
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g2_crash_stress() {
    let mut cluster = start(ClusterOpts::default()).await;
    let load = G2Load::start(&cluster, G2_LIMIT).await;
    let at_us = load.rec.now_us();
    cluster.kill(1);
    g2_restart(&mut cluster, load, 1, at_us).await;
}

/// deterministic crash at a persistence cut: arm the failpoint on node 1, drive load
/// until the node logs that it fired and exits, restart it, then check the counter. the two wal
/// cuts sit at the sync of a batch holding a vote record: after its early outputs, so an
/// early Propose may already have reached the peers, and before the rest, among them the owner's
/// Accepted vote; a batch of learned records only does not count as a hit
async fn g2_failpoint(name: &str) {
    crash_at(name, 1, ClusterOpts::default()).await;
}

async fn crash_at(name: &str, victim: usize, opts: ClusterOpts) {
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        ..opts
    })
    .await;
    let load = G2Load::start(&cluster, G2_LIMIT).await;
    wan::check_claims(&cluster).await;
    let at_us = load.rec.now_us();
    cluster
        .client(victim)
        .failpoint(name, 20)
        .await
        .unwrap_or_else(|e| panic!("arm failpoint {name}: {e}"));
    let fired = format!("failpoint {name} fired");
    cluster
        .wait_log(victim, &fired, READY_TIMEOUT)
        .await
        .unwrap_or_else(|e| panic!("{e:#}"));
    let status = cluster
        .wait_exit(victim, READY_TIMEOUT)
        .await
        .expect("node exits after the failpoint");
    assert!(!status.success(), "node {victim} exited cleanly: {status}");
    g2_restart(&mut cluster, load, victim, at_us).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g2_failpoint_after_wal_before_send() {
    g2_failpoint("after-wal-before-send").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g2_failpoint_after_exec_before_reply() {
    g2_failpoint("after-exec-before-reply").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g2_failpoint_after_propose_persist() {
    g2_failpoint("after-propose-persist").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g5_latency() {
    g5("always", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker, openssl and the node binary"]
async fn g5_latency_tls() {
    g5("always", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g5_latency_without_fsync() {
    g5("never", false).await;
}

async fn assert_peer_tls(cluster: &Cluster) {
    for i in 0..NODES {
        let (_, metrics) = cluster.admin(i, "/metrics").await.unwrap();
        assert!(
            metrics.contains("valkeyraft_tls_certificate_expiry_timestamp_seconds{use=\"peer\"} ")
        );
    }
}

async fn g5(fsync: &'static str, peer_tls: bool) {
    const SAMPLES: usize = 100;
    let cluster = start(ClusterOpts {
        debug_faults: true,
        fsync,
        peer_tls,
        // it measures latency
        turn: Turn::Alone,
        ..ClusterOpts::default()
    })
    .await;
    // one-way delays: node0<->node1 10 ms (rtt 20), node0<->node2 40 ms (rtt 80), node1<->node2 none
    if let Ok(load) = Command::new("uptime").output() {
        println!(
            "g5 peer_tls={peer_tls} {}",
            String::from_utf8_lossy(&load.stdout)
        );
    }
    if peer_tls {
        assert_peer_tls(&cluster).await;
    }
    let mut client = cluster.client(0);
    let mut command = redis::cmd("SET");
    command.arg("throughput").arg("value");
    assert_eq!(client.query(&command).await.unwrap(), Value::Okay);
    let start = Instant::now();
    for _ in 0..512 {
        assert_eq!(client.query(&command).await.unwrap(), Value::Okay);
    }
    println!(
        "sequential quorum SET/s={:.1}",
        512.0 / start.elapsed().as_secs_f64()
    );
    let rtt = g5_delays(&cluster).await;
    let report = latency::sample(&cluster.addrs(), &Mode::ALL, SAMPLES, Some(rtt))
        .await
        .expect("latency sampler");
    println!("g5 fsync={fsync}\n{report}");
    for node in 0..NODES {
        let info = cluster.client(node).info().await.expect("RING INFO");
        assert_eq!(info.0["wal_fsync"], fsync);
        println!(
            "g5 fsync={fsync} node={node} chosen={} commit_us_p50={} commit_us_p99={} wal_syncs={} replied_writes={} write_syncs={} held_syncs={}",
            info.0["chosen_total"],
            info.0["commit_latency_us_p50"],
            info.0["commit_latency_us_p99"],
            info.0["wal_syncs_total"],
            info.0["replied_writes_total"],
            info.0["replied_write_syncs_total"],
            info.0["replied_write_held_syncs_total"],
        );
    }
    g5_check(&report, rtt);
}

async fn g5_delays(cluster: &Cluster) -> Duration {
    for (from, to, ms) in [(0, 1, 10), (1, 0, 10), (0, 2, 40), (2, 0, 40)] {
        cluster
            .client(from)
            .delay(to, ms)
            .await
            .expect("RING DEBUG DELAY");
    }
    sleep(Duration::from_secs(1)).await;
    Duration::from_millis(80)
}

fn g5_check(report: &latency::Report, rtt: Duration) {
    let p50 = |mode, cmd| report.get(mode, 0, cmd).expect("sample").p50;
    // conservative bounds at node 0: quorum waits at least one round trip to its nearest peer,
    // full waits for node 2's applied report, a blind async SET waits for neither
    let nearest = Duration::from_millis(20);
    assert!(
        p50(Mode::Quorum, "SET") >= nearest * 9 / 10,
        "quorum SET at node 0 faster than one rtt"
    );
    assert!(
        p50(Mode::Full, "SET") >= rtt * 9 / 10,
        "full SET at node 0 faster than the slowest rtt"
    );
    assert!(
        p50(Mode::Async, "SET") * 2 < p50(Mode::Quorum, "SET"),
        "async blind SET is not clearly faster than quorum"
    );
}

/// the largest gap between successful writes on `nodes` within [from, to]
fn max_gap(ops: &[Op], nodes: &[usize], from: u64, to: u64) -> Duration {
    let mut times: Vec<u64> = ops
        .iter()
        .filter(|o| nodes.contains(&o.node) && matches!(o.outcome, Outcome::Ok(_)))
        .map(|o| o.complete_us)
        .filter(|&t| t > from && t <= to)
        .collect();
    times.sort_unstable();
    let points: Vec<u64> = std::iter::once(from)
        .chain(times)
        .chain(std::iter::once(to))
        .collect();
    Duration::from_micros(points.windows(2).map(|w| w[1] - w[0]).max().unwrap_or(0))
}

/// the writes of G6 on `node` that were invoked in `span`
fn g6_writes(ops: &[Op], node: usize, span: Range<u64>) -> check::Verdict {
    let what = format!("RPUSH on node {node} in {span:?} us");
    let keep = |o: &Op| o.node == node && span.contains(&o.invoke_us);
    check::require(ops, &what, keep, MIN_OK_NODE)
}

/// the end of the load of G6. no fault follows its last wait, so that wait is for samples alone and
/// the complete history judges what node 1 has, as in G4: a write begun before the limit ends after it
async fn g6_end(
    rec: &Recorder,
    limit: Instant,
    resumed: u64,
    stop: &AtomicBool,
    tasks: Vec<JoinHandle<()>>,
) -> Vec<Op> {
    let enough = |ops: &[Op]| g6_writes(ops, 1, resumed..u64::MAX);
    let _ = reach(|| rec.ops(), limit, enough).await;
    stop.store(true, Ordering::Relaxed);
    history(rec, tasks).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g6_failover() {
    failover(2, ClusterOpts::default()).await;
}

async fn failover(victim: usize, opts: ClusterOpts) {
    let slack = Duration::from_millis(1500);
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        ..opts
    })
    .await;
    let suspect = Duration::from_millis(cluster.opts.suspect_ms);
    let lease = Duration::from_millis(cluster.opts.lease_ms);
    let rec = Arc::new(Recorder::default());
    let limit = Instant::now() + G6_LIMIT;
    let stop = Arc::new(AtomicBool::new(false));
    // one quorum and one full client per node, all appending to one list
    let mut tasks = drivers(&cluster, &rec, 1, 0, Mode::Quorum, limit, |id| {
        until_stopped(&stop, workload::rpush("g6:l", id))
    });
    tasks.extend(drivers(&cluster, &rec, 1, 100, Mode::Full, limit, |id| {
        until_stopped(&stop, workload::rpush("g6:l", id))
    }));
    // a wait before a fault has to reach its counts, because the next fault needs them
    let writes_again = async |node, from| {
        let enough = |ops: &[Op]| g6_writes(ops, node, from..u64::MAX);
        report("progress", reach(|| rec.ops(), limit, enough).await);
    };

    for node in 0..NODES {
        writes_again(node, 0).await;
    }
    wan::check_claims(&cluster).await;
    let killed = rec.now_us();
    cluster.kill(victim);
    // twice the gap that is allowed: a stall in the middle of the outage shows too
    sleep(2 * (suspect + slack)).await;
    let view = cluster.client(0).info().await.expect("RING INFO").view();
    assert!(
        !view.contains(&victim),
        "node {victim} still in node 0's view {view:?}"
    );
    let restarted = rec.now_us();
    cluster.restart(victim).await.expect("restart the victim");
    // PING answers before the node takes writes (A15): what it refused until then is no part of
    // its share
    cluster.settled([victim]).await.expect("settled");
    let back = rec.now_us();
    writes_again(victim, back).await;
    let paused = rec.now_us();
    cluster.pause(1).expect("SIGSTOP node 1");
    sleep(suspect * 3).await;
    cluster.resume(1).expect("SIGCONT node 1");
    let resumed = rec.now_us();
    let ops = g6_end(&rec, limit, resumed, &stop, tasks).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");

    // the shares of failures of the waits above, each for the time until the next fault
    let spans = [
        (0, 0..killed),
        (1, 0..killed),
        (2, 0..killed),
        (victim, back..paused),
        (1, resumed..u64::MAX),
    ];
    let shares = spans.map(|(node, span)| {
        let here = ops
            .iter()
            .filter(|o| o.node == node && span.contains(&o.invoke_us));
        let ok = here.clone().filter(|o| matches!(o.outcome, Outcome::Ok(_)));
        let (ok, all) = (ok.count(), here.count());
        println!("g6 node {node}, writes in {span:?} us: {ok} of {all} succeeded");
        g6_writes(&ops, node, span)
    });
    report("g6 writes", check::all(shares));
    let survivors: Vec<_> = (0..NODES).filter(|&n| n != victim).collect();
    let gap = max_gap(&ops, &survivors, killed, restarted);
    println!(
        "g6: {} ops, longest survivor write gap after the kill {gap:?}",
        ops.len()
    );
    assert!(
        gap <= suspect + slack,
        "writes on survivors stalled for {gap:?}"
    );
    let lists: Vec<Vec<String>> =
        finals(&cluster, redis::cmd("LRANGE").arg("g6:l").arg(0).arg(-1)).await;
    for (mode, clients) in [(Mode::Quorum, 0..NODES), (Mode::Full, 100..100 + NODES)] {
        let acked: Vec<_> = ops
            .iter()
            .filter(|op| clients.contains(&op.client) && matches!(op.outcome, Outcome::Ok(_)))
            .collect();
        let during = acked
            .iter()
            .filter(|op| op.invoke_us > killed && op.complete_us < restarted)
            .count();
        assert!(during > 0, "no {mode} write completed during the outage");
        println!(
            "g6 {mode}: acked={} during_outage={during} recovered_list={}",
            acked.len(),
            lists[0].len()
        );
    }
    report("list", check::list(&ops, "g6:l", &lists));
    assert_converged(&cluster).await;

    // node 0 cut off from both peers loses its lease and refuses writes; the majority goes on
    let mut c0 = cluster.client(0);
    c0.isolate(1).await.expect("isolate 1");
    c0.isolate(2).await.expect("isolate 2");
    let isolated = Instant::now();
    while c0.info().await.expect("RING INFO").num("fenced") != Some(1) {
        let since = isolated.elapsed();
        assert!(since < lease + slack, "node 0 not fenced after {since:?}");
        sleep(Duration::from_millis(50)).await;
    }
    let set = |k: &str| {
        let mut cmd = redis::cmd("SET");
        cmd.arg(k).arg("v");
        cmd
    };
    match cluster.client(0).query(&set("g6:iso")).await {
        Err(CallError::Unknown(m)) if m.contains("CLUSTERDOWN") => {}
        other => panic!("isolated node 0 answered a write with {other:?}"),
    }
    match cluster
        .client(0)
        .query(redis::cmd("GET").arg("g6:iso"))
        .await
    {
        Err(CallError::Unknown(m)) if m.contains("CLUSTERDOWN") => {}
        other => panic!("isolated node 0 answered a read with {other:?}"),
    }
    cluster
        .client(1)
        .query(&set("g6:majority"))
        .await
        .expect("majority write");
    c0.heal(None).await.expect("heal");
    let deadline = Instant::now() + READY_TIMEOUT;
    while let Err(e) = cluster.client(0).query(&set("g6:healed")).await {
        assert!(
            Instant::now() < deadline,
            "node 0 still refuses writes after heal: {e}"
        );
        sleep(Duration::from_millis(200)).await;
    }
    assert_converged(&cluster).await;
    let mut c0 = cluster.client(0);
    c0.sync().await.expect("RING SYNC");
    let majority: Option<String> = c0
        .query_as(redis::cmd("GET").arg("g6:majority"))
        .await
        .unwrap();
    assert_eq!(
        majority.as_deref(),
        Some("v"),
        "majority write missing on healed node 0"
    );
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
        Value::SimpleString(s) => Some(s.clone()),
        _ => None,
    }
}

fn valkey_cli_command(cluster: &Cluster, node: usize) -> std::process::Command {
    valkey_cli_command_on(cluster, node, None)
}

fn valkey_cli_command_on(
    cluster: &Cluster,
    node: usize,
    ca: Option<&std::path::Path>,
) -> std::process::Command {
    let lane = cluster.lane();
    let port = if ca.is_some() {
        lane.client_tls_port(node)
    } else {
        lane.client_port(node)
    };
    let mut cmd = std::process::Command::new("docker");
    if cfg!(target_os = "linux") || ca.is_some() {
        cmd.args(["run", "--rm", "-i"]);
        // the bridge gateway cannot reach a listener on the runner's loopback interface
        let host = if cfg!(target_os = "linux") {
            cmd.args(["--network", "host"]);
            "127.0.0.1"
        } else {
            "host.docker.internal"
        };
        if let Some(ca) = ca {
            cmd.arg("--volume").arg(format!(
                "{}:/fixture-ca.pem:ro",
                ca.canonicalize().unwrap().display()
            ));
        }
        cmd.args([
            "--platform",
            PROFILE_OPTS[1],
            "--entrypoint",
            "valkey-cli",
            IMAGE,
            "-h",
            host,
        ]);
    } else {
        cmd.args([
            "exec",
            "-i",
            cluster.backend_container(0),
            "valkey-cli",
            "-h",
            "host.docker.internal",
        ]);
    }
    cmd.args(["-p", &port.to_string()]);
    if ca.is_some() {
        cmd.args(["--tls", "--cacert", "/fixture-ca.pem", "--sni"])
            .arg(format!("node-{node}.stand.valkeyraft.internal"));
    }
    cmd
}

fn valkey_cli(cluster: &Cluster, node: usize, args: &[&str]) -> String {
    let out = valkey_cli_command(cluster, node)
        .args(args)
        .output()
        .expect("valkey-cli");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn g7_clients() {
    let cluster = start(ClusterOpts::default()).await;
    let mut c = cluster.client(0);
    assert_eq!(
        c.query_as::<String>(&redis::cmd("PING")).await.unwrap(),
        "PONG"
    );
    c.query(redis::cmd("SET").arg("g7:k").arg("v"))
        .await
        .unwrap();
    assert_eq!(
        c.query_as::<String>(redis::cmd("GET").arg("g7:k"))
            .await
            .unwrap(),
        "v"
    );

    // RING MODE is per connection, the default comes from the node config
    let mut full = cluster.client(1).with_mode(Mode::Full);
    assert_eq!(
        full.query_as::<String>(redis::cmd("RING").arg("MODE"))
            .await
            .unwrap(),
        "full"
    );
    let mut plain = cluster.client(1);
    assert_eq!(
        plain
            .query_as::<String>(redis::cmd("RING").arg("MODE"))
            .await
            .unwrap(),
        "quorum"
    );

    // RESP3: HELLO looks like a standalone server, HGETALL is a map
    let mut r3 = cluster.client(1).with_resp3();
    r3.query(redis::cmd("HSET").arg("g7:h").arg("f").arg("v"))
        .await
        .unwrap();
    let Value::Map(hello) = r3.query(redis::cmd("HELLO").arg(3)).await.unwrap() else {
        panic!("HELLO 3 is not a map");
    };
    let field = |name: &str| {
        hello
            .iter()
            .find(|(k, _)| text(k).as_deref() == Some(name))
            .map(|(_, v)| v)
    };
    for (key, expected) in [
        ("mode", "standalone"),
        ("role", "master"),
        ("server", "redis"),
        ("version", "7.2.4"),
    ] {
        assert_eq!(
            field(key).and_then(text).as_deref(),
            Some(expected),
            "HELLO {key}"
        );
    }
    assert_eq!(field("proto"), Some(&Value::Int(3)));
    assert!(matches!(field("id"), Some(Value::Int(id)) if *id > 0));
    assert!(matches!(field("modules"), Some(Value::Array(modules)) if modules.is_empty()));
    assert_eq!(
        r3.query(
            redis::cmd("CLIENT")
                .arg("SETINFO")
                .arg("LIB-NAME")
                .arg("u8")
        )
        .await
        .unwrap(),
        Value::Okay
    );
    assert!(matches!(
        r3.query(redis::cmd("SELECT").arg(16)).await,
        Err(CallError::Failed(_))
    ));
    assert!(matches!(
        r3.query(&redis::cmd("UNSUPPORTED_U8")).await,
        Err(CallError::Failed(_))
    ));
    match r3.query(redis::cmd("HGETALL").arg("g7:h")).await.unwrap() {
        Value::Map(m) => {
            let pairs: Vec<_> = m.iter().map(|(k, v)| (text(k), text(v))).collect();
            assert_eq!(pairs, [(Some("f".to_string()), Some("v".to_string()))]);
        }
        other => panic!("HGETALL over RESP3 replied {other:?}"),
    }

    // MULTI/EXEC
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("SET")
        .arg("g7:t")
        .arg(1)
        .cmd("INCR")
        .arg("g7:t");
    let (ok, n): (String, i64) =
        redis::from_redis_value(c.query_pipe(&pipe).await.unwrap()).unwrap();
    assert_eq!((ok.as_str(), n), ("OK", 2));

    assert_eq!(valkey_cli(&cluster, 2, &["PING"]), "PONG");
    assert_eq!(valkey_cli(&cluster, 2, &["SET", "g7:cli", "x"]), "OK");
    assert_eq!(valkey_cli(&cluster, 0, &["GET", "g7:k"]), "v");
    // not a tty: raw output, a map entry per line (checked against valkey-server 9.2.2)
    assert_eq!(valkey_cli(&cluster, 1, &["-3", "HGETALL", "g7:h"]), "f v");
}

/// server-free check of the backend containers and the convergence tool
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_convergence_tool() {
    let backends = Backends::start().await.expect("backends");
    let flagged = async |i| {
        let mut con = backends.client(i);
        let flag = redis::cmd("CLIENT").arg("IMPORT-SOURCE").arg("ON").clone();
        con.query(&flag).await.unwrap();
        con
    };
    let past = 1_000_000_000_000i64;
    for i in 0..NODES {
        let mut con = flagged(i).await;
        let mut pipe = redis::pipe();
        pipe.cmd("SET")
            .arg("a")
            .arg(1)
            .cmd("SELECT")
            .arg(3)
            .cmd("HSET")
            .arg("h")
            .arg("f")
            .arg("v")
            .cmd("SET")
            .arg("expired")
            .arg("v")
            .arg("PXAT")
            .arg(past)
            .cmd("SELECT")
            .arg(16)
            .cmd("SET")
            .arg(converge::MARKER)
            .arg("7 1000");
        con.query_pipe(&pipe).await.unwrap();
    }
    let conv = converge::compare(&backends.addrs()).await.unwrap();
    println!("{conv}");
    assert!(conv.equal());
    assert_eq!(conv.0[0].keys, 3, "a logically expired key is still swept");

    let mut con = flagged(2).await;
    con.query(redis::cmd("SELECT").arg(3)).await.unwrap();
    let mut expire = redis::cmd("PEXPIREAT");
    con.query(expire.arg("expired").arg(past + 1))
        .await
        .unwrap();
    let conv = converge::compare(&backends.addrs()).await.unwrap();
    println!("{conv}");
    assert!(!conv.equal());
    // DEBUG DIGEST does not see this difference (observed on 9.2.2); the sweep does
    assert_eq!(conv.0[0].digest, conv.0[2].digest);
    assert_ne!(conv.0[0].sweep, conv.0[2].sweep);
}

/// a container this test created to occupy a name; removed on drop, or by the will
struct Occupant {
    id: String,
    _will: LastWill,
}

impl Occupant {
    /// the will holds the lock of whatever the name belongs to
    fn create(will: Result<LastWill>, name: &str, options: &[&str]) -> Occupant {
        let mut will = will.expect("a last will");
        let args = [&["--name", name], options, &[IMAGE]].concat();
        let id = will.create(&args).unwrap_or_else(|e| {
            panic!("cannot occupy {name} (is a leftover there? docker rm -f it): {e:#}")
        });
        Occupant { id, _will: will }
    }

    fn start(&self) {
        cluster::docker(&["start", &self.id]).expect("docker start");
    }
}

impl Drop for Occupant {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.id])
            .output();
    }
}

fn container_id(name: &str) -> Option<String> {
    let out = Command::new("docker")
        .args(["inspect", "-f", "{{.Id}}", name])
        .output()
        .expect("docker inspect");
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// a container already holding name `occupied` makes the start fail, survives it, and the
/// containers this run did create are gone
async fn occupied_name_survives(occupied: usize) {
    let lock = cluster::acquire(Turn::Any).await.expect("run lock");
    let name = lock.lane().container_name(occupied);
    let occupant = Occupant::create(lock.will(), &name, &[]);
    let opts = ClusterOpts {
        private_backends: &[0, 1, 2],
        ..ClusterOpts::default()
    };
    let Err(err) = Backends::start_under(&lock, &opts).await else {
        panic!("start succeeded although {name} was occupied");
    };
    let msg = format!("{err:#}");
    assert!(
        msg.contains(&name) && msg.contains("docker rm -f"),
        "unhelpful error: {msg}"
    );
    assert_eq!(
        container_id(&name).as_deref(),
        Some(occupant.id.as_str()),
        "the occupying container must survive the failed start"
    );
    for i in (0..NODES).filter(|&i| i != occupied) {
        assert_eq!(
            container_id(&lock.lane().container_name(i)),
            None,
            "container {i} of the failed run was left behind"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_occupied_first_name_survives() {
    occupied_name_survives(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_partial_start_cleans_only_its_own() {
    occupied_name_survives(2).await;
}

/// docker creates the container before it finds the port taken
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_a_native_that_cannot_start_is_removed() {
    let lock = cluster::acquire(Turn::Any).await.expect("run lock");
    let lane = lock.lane();
    let port = format!("127.0.0.1:{}:6379", lane.native_port());
    let holder = Occupant::create(lock.will(), &lane.container_name(0), &["-p", &port]);
    holder.start();
    let failed = tokio::spawn(auth::Native::start(lock.clone())).await;
    assert!(failed.is_err(), "started although its port was taken");
    assert_eq!(container_id(&lane.native_name()), None);
    drop(holder);
    drop(auth::Native::start(lock.clone()).await);
    assert_eq!(container_id(&lane.native_name()), None);
}

/// the address for a load in the node files (decisions C10): a listener on feed_listen is reached from
/// the container of the backend, a kept one and a private one, at feed_advertise
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn harness_a_backend_reaches_the_feed_address() {
    let cluster = start(ClusterOpts {
        private_backends: &[0],
        ..ClusterOpts::default()
    })
    .await;
    for node in [0, 1] {
        let file = cluster.dir().join(format!("node{node}.toml"));
        let file: toml::Table = std::fs::read_to_string(file)
            .expect("node file")
            .parse()
            .expect("toml");
        let listen = file["feed_listen"].as_str().expect("feed_listen");
        let advertise = file["feed_advertise"].as_str().expect("feed_advertise");
        let listener = TcpListener::bind(listen).await.expect("feed_listen");
        let port = listener.local_addr().expect("address").port().to_string();
        let container = cluster.backend_container(node).to_string();
        let host = advertise.to_string();
        let dial = tokio::task::spawn_blocking(move || {
            cluster::docker(&[
                "exec",
                &container,
                "timeout",
                "10",
                "valkey-cli",
                "-h",
                &host,
                "-p",
                &port,
                "PING",
            ])
        });
        let answer = async {
            let (mut stream, _) = listener.accept().await?;
            let mut request = [0; b"*1\r\n$4\r\nPING\r\n".len()];
            stream.read_exact(&mut request).await?;
            stream.write_all(b"+PONG\r\n").await?;
            anyhow::Ok(request)
        };
        let request = timeout(Duration::from_secs(20), answer)
            .await
            .unwrap_or_else(|_| {
                panic!("backend {node} did not reach {advertise} at a listener on {listen}")
            })
            .expect("the connection of the backend");
        assert_eq!(&request, b"*1\r\n$4\r\nPING\r\n");
        let reply = dial.await.expect("docker task").expect("valkey-cli");
        assert_eq!(reply.trim(), "PONG");
    }
}

/// what a killed run leaves: in a lane before it is used, and for a scenario that runs alone what
/// still runs in any lane
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "e2e: needs docker, VR_E2E=1 (docs/E2E.md)"]
async fn harness_leftovers_are_found() {
    // nobody else has a lane meanwhile
    let lock = cluster::acquire(Turn::Alone).await.expect("run lock");
    let in_lane = || cluster::leftovers(Some(lock.lane())).expect("leftovers");
    let on_host = || cluster::leftovers(None).expect("leftovers");

    let name = lock.lane().native_name();
    let created = Occupant::create(lock.will(), &name, &[]);
    assert!(in_lane().contains(&name), "{}", in_lane());
    assert_eq!(on_host(), "", "a container that does not run");
    drop(created);

    // lane 9, the last one there can be
    let running = Occupant::create(lock.will(), "vr-e2e-9-valkey-2", &[]);
    running.start();
    assert!(on_host().contains("vr-e2e-9-valkey-2"), "{}", on_host());
    assert_eq!(in_lane(), "", "another lane");
    drop(running);
    let node = std::net::TcpListener::bind("127.0.0.1:17192").unwrap();
    assert!(on_host().contains("port 17192 "), "{}", on_host());
    assert_eq!(in_lane(), "", "another lane");
    drop(node);
    assert_eq!(on_host(), "");
}

fn mk(node: usize, call: Call, t0: u64, outcome: Outcome) -> Op {
    Op {
        client: node,
        node,
        call,
        invoke_us: t0,
        complete_us: t0 + 5,
        outcome,
    }
}

fn refuse(ops: &[Op]) -> Vec<Op> {
    ops.iter()
        .map(|o| Op {
            outcome: Outcome::Fail("LOADING".into()),
            ..o.clone()
        })
        .collect()
}

/// a sequential, correct history: counter and list pushes round-robin over the nodes, and
/// 10 register keys with alternating SET and GET
fn healthy_g4() -> (Vec<Op>, Vec<i64>, Vec<Vec<String>>) {
    let mut ops = Vec::new();
    for i in 0..180usize {
        let (node, t) = (i % NODES, 10 * i as u64);
        let call = Call::Incr { key: "g4:c".into() };
        ops.push(mk(node, call, t, Outcome::Ok(Ret::Int(i as i64 + 1))));
        let call = Call::Rpush {
            key: "g4:l".into(),
            elem: format!("e{i}"),
        };
        ops.push(mk(
            node,
            call,
            t + 2000,
            Outcome::Ok(Ret::Int(i as i64 + 1)),
        ));
    }
    for i in 0..60usize {
        let key = format!("r{}", i % 10);
        let (node, t) = (i % NODES, 10_000 + 40 * i as u64);
        let value = format!("v{i}");
        let set = Call::Set {
            key: key.clone(),
            value: value.clone(),
        };
        ops.push(mk(node, set, t, Outcome::Ok(Ret::Ok)));
        let get = Call::Get { key };
        ops.push(mk(node, get, t + 10, Outcome::Ok(Ret::Bulk(Some(value)))));
    }
    let list = (0..180).map(|i| format!("e{i}")).collect();
    (ops, vec![180; NODES], vec![list; NODES])
}

fn gate_g4(ops: &[Op], counters: &[i64], lists: &[Vec<String>]) -> check::Verdict {
    g4_gate(
        ops,
        counters,
        lists,
        &check::register(ops, check::DEFAULT_BUDGET),
    )
}

#[test]
fn g4_gate_accepts_healthy_history() {
    let (ops, counters, lists) = healthy_g4();
    assert_eq!(gate_g4(&ops, &counters, &lists), Ok(()));
}

#[test]
fn g4_gate_rejects_all_refused_history() {
    let (ops, _, _) = healthy_g4();
    let refused = refuse(&ops);
    // the final state of an untouched cluster: counter absent (read as 0), list empty
    let errs = gate_g4(&refused, &[0; NODES], &vec![vec![]; NODES]).unwrap_err();
    for what in ["INCR g4:c", "RPUSH g4:l", "register SET", "register GET"] {
        assert!(
            errs.iter()
                .any(|e| e.starts_with(what) && e.contains("0 of")),
            "{what} not flagged: {errs:?}"
        );
    }
    assert!(
        errs.iter().any(|e| e.contains("no acknowledged INCR")),
        "{errs:?}"
    );
    assert!(
        errs.iter().any(|e| e.contains("no acknowledged RPUSH")),
        "{errs:?}"
    );
    assert!(
        errs.iter().any(|e| e.contains("no successful operation")),
        "{errs:?}"
    );
}

#[test]
fn g4_gate_rejects_a_silent_node() {
    let (mut ops, counters, lists) = healthy_g4();
    for o in ops.iter_mut().filter(|o| o.node == 2) {
        o.outcome = Outcome::Fail("CLUSTERDOWN".into());
    }
    let errs = gate_g4(&ops, &counters, &lists).unwrap_err();
    assert!(errs.iter().any(|e| e.contains("on node 2")), "{errs:?}");
}

/// the healthy history without all but 49 of its register SETs: one short of the sample
fn short_of_sets() -> Vec<Op> {
    let (mut ops, _, _) = healthy_g4();
    let mut sets = 0;
    ops.retain(|o| {
        sets += usize::from(matches!(o.call, Call::Set { .. }));
        !matches!(o.call, Call::Set { .. }) || sets <= 49
    });
    ops
}

/// the verdict of `reach` on `ops` at the limit of their load
async fn at_limit(ops: &[Op], enough: impl Fn(&[Op]) -> check::Verdict) -> check::Verdict {
    reach(|| ops.to_vec(), Instant::now(), enough).await
}

#[tokio::test]
async fn g4_a_group_goes_on_for_samples_and_not_for_the_share_of_failures() {
    let short = short_of_sets();
    assert_eq!(at_limit(&short, g4_incr).await, Ok(()));
    assert_eq!(at_limit(&short, g4_rpush).await, Ok(()));
    let errs = at_limit(&short, g4_register).await.unwrap_err();
    assert!(errs[0].starts_with("register SET: 49 of 49"), "{errs:?}");

    // enough successes among more refusals: the load can stop, and the gate refuses the history
    let (mut ops, counters, lists) = healthy_g4();
    let refused = refuse(&ops);
    ops.extend(refused.iter().chain(&refused).cloned());
    assert_eq!(at_limit(&ops, g4_register).await, Ok(()));
    let errs = gate_g4(&ops, &counters, &lists).unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.starts_with("register SET: 60 of 180")),
        "{errs:?}"
    );
}

#[tokio::test]
async fn g2_a_load_ends_with_its_samples_and_the_gate_judges_the_shares() {
    let crash = Crash {
        at_us: 1000,
        restarted_us: 2000,
        serving_us: 2000,
        node: 1,
    };
    let incr = |node, t, outcome| mk(node, Call::Incr { key: "g2:c".into() }, t, outcome);
    let ok = |r| Outcome::Ok(Ret::Int(r));
    let mut ops: Vec<Op> = (0..60)
        .map(|i| incr(i % NODES, 10 * i as u64, ok(i as i64 + 1)))
        .collect();
    // after the restart 10 of 25 succeed on node 1, and 50 of 110 in all
    let mut last = 60;
    for i in 0..110 {
        let node = if i < 25 { 1 } else { 2 * (i % 2) };
        let outcome = if i < 10 || (25..65).contains(&i) {
            last += 1;
            ok(last)
        } else {
            Outcome::Fail("LOADING".into())
        };
        ops.push(incr(node, 2000 + 10 * i as u64, outcome));
    }
    let after = |ops: &[Op]| g2_after(ops, "g2:c", &crash);
    assert_eq!(at_limit(&ops, after).await, Ok(()));
    let errs = g2_gate(&ops, "g2:c", &[110; NODES], &crash).unwrap_err();
    assert_eq!(errs.len(), 2, "{errs:?}");
    assert!(errs[0].starts_with("INCR after the restart: 50 of 110"));
    assert!(errs[1].contains("on the restarted node after the restart: 10 of 25"));
}

#[tokio::test]
async fn g2_the_survivors_are_judged_from_the_restart_and_the_restarted_node_from_serving() {
    let crash = Crash {
        at_us: 1000,
        restarted_us: 2000,
        serving_us: 3000,
        node: 1,
    };
    let incr = |node, t, outcome| mk(node, Call::Incr { key: "g2:c".into() }, t, outcome);
    let good = |i: usize, node, t| incr(node, t, Outcome::Ok(Ret::Int(i as i64 + 1)));
    let refused = |node, t| incr(node, t, Outcome::Fail("LOADING".into()));
    let mut ops: Vec<Op> = (0..60).map(|i| good(i, i % NODES, 10 * i as u64)).collect();
    // until the restarted node serves, the survivors fail 60 times and that node 5 times
    ops.extend((0..60).map(|i| refused(2 * (i % 2), 2000 + 10 * i as u64)));
    ops.extend((0..5).map(|i| refused(1, 2000 + 10 * i)));
    // then 50 succeed, 10 of them on the restarted node
    let node = |i| if i < 10 { 1 } else { 2 * (i % 2) };
    ops.extend((0..50).map(|i| good(60 + i, node(i), 3000 + 10 * i as u64)));
    let after = |ops: &[Op]| g2_after(ops, "g2:c", &crash);
    assert_eq!(at_limit(&ops, after).await, Ok(()));
    let errs = g2_gate(&ops, "g2:c", &[110; NODES], &crash).unwrap_err();
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(
        errs[0].starts_with("INCR after the restart: 50 of 110"),
        "{errs:?}"
    );
}

/// a history that lacks its last call in each try of this time lost it, whatever the host does
const SEEN: Duration = Duration::from_secs(50);

/// a node that answers the handshake of the client and `quick` calls of `command` at once, and the next
/// one only at `late`
async fn slow_node(command: &'static str, quick: usize, late: Instant) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut conn, _) = listener.accept().await.unwrap();
        let mut request = [0; 1024];
        let mut calls = 0;
        while let Ok(n @ 1..) = conn.read(&mut request).await {
            let request = String::from_utf8_lossy(&request[..n]);
            let reply = if request.contains(command) {
                calls += 1;
                if calls > quick {
                    tokio::time::sleep_until(late.into()).await;
                }
                format!(":{calls}\r\n")
            } else {
                "+OK\r\n".repeat(request.matches('*').count())
            };
            conn.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    node
}

#[tokio::test]
async fn g6_leaves_a_tenth_write_that_ends_after_the_limit_to_the_complete_history() {
    let began = Instant::now();
    let ops = loop {
        let limit = Instant::now() + Duration::from_secs(3);
        let node = slow_node("RPUSH", 9, limit + Duration::from_millis(500)).await;
        let rec = Arc::new(Recorder::default());
        let client = Client::new(1, node);
        let call = workload::rpush("g6:l", 0);
        let task = tokio::spawn(workload::drive(rec.clone(), 0, client, limit, call));
        let ops = g6_end(&rec, limit, 0, &AtomicBool::new(false), vec![task]).await;
        // on a busy host the tenth one can miss its begin before the limit, and then it is no such write
        if ops.len() >= 10 || began.elapsed() > SEEN {
            break ops;
        }
    };
    assert_eq!(ops.len(), 10, "{ops:?}");
    let again = |ops: &[Op]| g6_writes(ops, 1, 0..u64::MAX);
    assert_eq!(again(&ops), Ok(()));
    // what was there at the limit: a wait before a fault fails on it
    assert!(at_limit(&ops[..9], again).await.is_err());
}

#[tokio::test]
async fn the_history_of_a_load_holds_a_call_that_ends_after_its_limit() {
    let began = Instant::now();
    let ops = loop {
        let limit = Instant::now() + Duration::from_secs(1);
        let node = slow_node("INCR", 0, limit + Duration::from_millis(100)).await;
        let rec = Arc::new(Recorder::default());
        let client = Client::new(0, node);
        let call = workload::incr("g2:c");
        let task = tokio::spawn(workload::drive(rec.clone(), 0, client, limit, call));
        let ops = history(&rec, vec![task]).await;
        // as above: a call that did not begin before the limit
        if !ops.is_empty() || began.elapsed() > SEEN {
            break ops;
        }
    };
    assert_eq!(ops.len(), 1, "{ops:?}");
    assert_eq!(ops[0].outcome, Outcome::Ok(Ret::Int(1)));
}

#[test]
fn g2_gate_needs_progress_around_the_crash() {
    let incr = |node: usize, t: u64, r: i64| {
        let call = Call::Incr { key: "g2:c".into() };
        mk(node, call, t, Outcome::Ok(Ret::Int(r)))
    };
    let crash = Crash {
        at_us: 1000,
        restarted_us: 2000,
        serving_us: 2000,
        node: 1,
    };
    let before = |from: i64| (0..60).map(move |i| incr(i as usize % 3, 10 * i as u64, from + i));
    let after = |from: i64, nodes: usize| {
        (0..60).map(move |i| incr(i as usize % nodes, 2000 + 10 * i as u64, from + i))
    };
    let healthy: Vec<Op> = before(1).chain(after(61, 3)).collect();
    assert_eq!(g2_gate(&healthy, "g2:c", &[120; NODES], &crash), Ok(()));

    let none = refuse(&healthy);
    let errs = g2_gate(&none, "g2:c", &[0; NODES], &crash).unwrap_err();
    for what in [
        "INCR before the crash",
        "INCR after the restart",
        "INCR on the restarted node after the restart",
        "no acknowledged INCR",
    ] {
        assert!(errs.iter().any(|e| e.contains(what)), "{what}: {errs:?}");
    }

    // writes resume on the survivors only: the restarted node never serves one
    let survivors_only: Vec<Op> = before(1).chain(after(61, 1)).collect();
    let errs = g2_gate(&survivors_only, "g2:c", &[120; NODES], &crash).unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.contains("on the restarted node after the restart")),
        "{errs:?}"
    );

    // no successful write before the crash
    let late: Vec<Op> = after(1, 3).collect();
    let errs = g2_gate(&late, "g2:c", &[60; NODES], &crash).unwrap_err();
    assert!(
        errs.iter().any(|e| e.contains("before the crash")),
        "{errs:?}"
    );
}

#[path = "e2e/recovery.rs"]
mod recovery;

#[path = "e2e/pathhash.rs"]
mod pathhash;

#[path = "e2e/persist.rs"]
mod persist;

#[path = "e2e/loading.rs"]
mod loading;

#[path = "e2e/lost_log.rs"]
mod lost_log;

#[path = "e2e/auth.rs"]
mod auth;

#[path = "e2e/acl_rules.rs"]
mod acl_rules;

#[path = "e2e/revocation.rs"]
mod revocation;

#[path = "e2e/subscribers.rs"]
mod subscribers;
