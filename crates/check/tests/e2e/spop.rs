//! SPOP on a three-node cluster: every node pops the same members, whatever its own backend offered
//! for them (decisions section 4)

use std::{
    collections::BTreeSet,
    path::Path,
    time::{Duration, SystemTime},
};

use redis::{Value, cmd, pipe};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use valkeyraft_check::client::{CallError, Client};
use valkeyraft_check::cluster::READY_TIMEOUT;
use valkeyraft_check::converge;

use super::pubsub::{F, Raw};
use super::{Cluster, ClusterOpts, Mode, NODES, QUIESCE, assert_converged, start};

const CLIENTS: usize = 45;

async fn fill(client: &mut Client, key: &str, members: usize) {
    fill_with(client, key, members, |i| format!("{key}:{i}")).await;
}

async fn fill_with(
    client: &mut Client,
    key: &str,
    members: usize,
    member: impl Fn(usize) -> String,
) {
    for first in (0..members).step_by(1000) {
        let mut sadd = cmd("SADD");
        sadd.arg(key);
        for i in first..members.min(first + 1000) {
            sadd.arg(member(i));
        }
        client.query(&sadd).await.expect("SADD");
    }
}

/// how often each backend has run a command
async fn calls(cluster: &Cluster, name: &str) -> Vec<u64> {
    let name = format!("cmdstat_{name}:calls=");
    let mut out = Vec::new();
    for addr in cluster.backend_addrs() {
        let mut backend = converge::connect(&addr).await.unwrap();
        let mut info = cmd("INFO");
        info.arg("commandstats");
        let info: String = info.query_async(&mut backend).await.unwrap();
        let line = info.lines().find_map(|line| line.strip_prefix(&name));
        out.push(line.map_or(0, |line| line.split(',').next().unwrap().parse().unwrap()));
    }
    out
}

fn bytes_in(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap());
    let size = |entry: std::fs::DirEntry| match entry.metadata().unwrap() {
        found if found.is_dir() => bytes_in(&entry.path()),
        found => found.len(),
    };
    entries.map(size).sum()
}

/// what one client was given, and how many members it may have been given by replies it never got
#[derive(Default)]
struct Popped {
    members: Vec<String>,
    unanswered: usize,
    unknowns: Vec<String>,
}

#[derive(Clone, Copy)]
struct PopOrigin {
    node: usize,
    mode: Mode,
    form: usize,
}

impl Popped {
    fn take(&mut self, reply: Value) {
        match reply {
            Value::Nil => {}
            Value::BulkString(member) => self.members.push(String::from_utf8(member).unwrap()),
            Value::Array(members) | Value::Set(members) => {
                members.into_iter().for_each(|member| self.take(member));
            }
            other => panic!("SPOP: {other:?}"),
        }
    }

    /// one pop after the other until the set of `size` members is empty. how long that takes is up to the
    /// disk of a shared host, so one limit is on the time without a member, and the other on the members,
    /// which a node that takes none out of the set can give for ever
    async fn drain(&mut self, key: &str, size: usize, from: &mut impl Pops, origin: PopOrigin) {
        let first = self.members.len();
        let mut popped = Instant::now();
        loop {
            assert!(
                popped.elapsed() < READY_TIMEOUT,
                "{key} is not empty and gives no member"
            );
            let started = Instant::now();
            let (wanted, reply) = from.pop(key).await;
            let before = self.members.len();
            match reply {
                Ok(reply) => self.take(reply),
                Err(CallError::Failed(_)) => {
                    sleep(Duration::from_millis(20)).await;
                    continue;
                }
                Err(CallError::Unknown(reason)) => {
                    self.unanswered += wanted;
                    let elapsed = started.elapsed();
                    let wall_time = SystemTime::now();
                    let PopOrigin { node, mode, form } = origin;
                    self.unknowns.push(format!(
                        "node {node}, mode {mode}, form {form}: {reason} (elapsed {elapsed:?}, wall time {wall_time:?})"
                    ));
                    sleep(Duration::from_millis(20)).await;
                    continue;
                }
            }
            if self.members.len() == before {
                return;
            }
            let given = self.members.len() - first;
            assert!(
                given <= size,
                "{key} had {size} members and gave one client {given}"
            );
            popped = Instant::now();
        }
    }
}

/// what a client pops from: how many members it asks for, and the reply
trait Pops {
    fn pop(&mut self, key: &str) -> impl Future<Output = (usize, Result<Value, CallError>)> + Send;
}

/// a client of the cluster that pops in one of four forms
impl Pops for (Client, usize) {
    async fn pop(&mut self, key: &str) -> (usize, Result<Value, CallError>) {
        let (client, form) = self;
        match *form {
            0 | 1 => (1, client.query(cmd("SPOP").arg(key)).await),
            2 => (7, client.query(cmd("SPOP").arg(key).arg(7)).await),
            _ => {
                let mut txn = pipe();
                txn.atomic().cmd("SPOP").arg(key);
                txn.cmd("SPOP").arg(key).arg(3);
                (4, client.query_pipe(&txn).await)
            }
        }
    }
}

/// a node that gives the same member again and again. it ends the loop itself if the client does not
struct Same(usize);

impl Pops for Same {
    async fn pop(&mut self, _: &str) -> (usize, Result<Value, CallError>) {
        self.0 += 1;
        assert!(self.0 <= 4, "a pop after the client had too many members");
        (1, Ok(Value::BulkString(b"m".to_vec())))
    }
}

/// clients of every node and mode that empty the sets of `size` members one after the other
fn drain_all(cluster: &Cluster, keys: &[String], size: usize) -> Vec<JoinHandle<Popped>> {
    let client = |id: usize| {
        let origin = PopOrigin {
            node: id % NODES,
            mode: Mode::ALL[id / NODES % Mode::ALL.len()],
            form: id % 4,
        };
        let mut from = (
            cluster.client(origin.node).with_mode(origin.mode),
            origin.form,
        );
        let keys = keys.to_vec();
        tokio::spawn(async move {
            let mut popped = Popped::default();
            for key in keys {
                popped.drain(&key, size, &mut from, origin).await;
            }
            popped
        })
    };
    (0..CLIENTS).map(client).collect()
}

/// waits until `left` tells no more than `enough` members. the limit is on the time in which it falls no
/// further, and without a client there is nothing to wait for
async fn popped_down_to(
    enough: usize,
    clients: &[JoinHandle<Popped>],
    limit: Duration,
    mut left: impl AsyncFnMut() -> usize,
) {
    let (mut least, mut fell) = (usize::MAX, Instant::now());
    loop {
        // before the question, because the last client can pop the last members after it
        let ended = clients.iter().all(JoinHandle::is_finished);
        let now = left().await;
        if now <= enough {
            return;
        }
        assert!(!ended, "each client has ended and {now} members are left");
        if now < least {
            (least, fell) = (now, Instant::now());
        }
        assert!(
            fell.elapsed() < limit,
            "{now} members are left and nobody pops them"
        );
        sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
#[should_panic(expected = "same had 3 members and gave one client 4")]
async fn a_client_stops_at_more_members_than_the_set_had() {
    let origin = PopOrigin {
        node: 0,
        mode: Mode::Quorum,
        form: 0,
    };
    Popped::default()
        .drain("same", 3, &mut Same(0), origin)
        .await;
}

#[tokio::test]
async fn unanswered_pop_reports_its_reason() {
    struct OneUnknown(bool);

    impl Pops for OneUnknown {
        async fn pop(&mut self, _: &str) -> (usize, Result<Value, CallError>) {
            if std::mem::replace(&mut self.0, false) {
                (4, Err(CallError::Unknown("fake reply loss".into())))
            } else {
                (4, Ok(Value::Nil))
            }
        }
    }

    let mut popped = Popped::default();
    let origin = PopOrigin {
        node: 2,
        mode: Mode::Full,
        form: 3,
    };
    popped.drain("set", 4, &mut OneUnknown(true), origin).await;
    assert_eq!(popped.unanswered, 4);
    assert_eq!(popped.unknowns.len(), 1);
    let panic =
        std::panic::catch_unwind(|| assert_no_unanswered(popped.unanswered, &popped.unknowns))
            .expect_err("unanswered pop must fail the zero check");
    let message = panic.downcast_ref::<String>().unwrap();
    assert!(message.contains("4 unanswered members, Unknown calls: 1"));
    assert!(message.contains("node 2, mode full, form 3: fake reply loss (elapsed"));
    assert!(message.contains(", wall time "));
}

#[tokio::test]
#[should_panic(expected = "10 members are left and nobody pops them")]
async fn the_wait_for_pops_has_a_limit() {
    let idle = [tokio::spawn(std::future::pending())];
    let wait = popped_down_to(9, &idle, Duration::from_millis(50), async || 10);
    timeout(READY_TIMEOUT, wait)
        .await
        .expect("the wait has no limit of its own");
}

#[tokio::test]
#[should_panic(expected = "each client has ended and 10 members are left")]
async fn the_wait_for_pops_ends_with_the_clients() {
    let mut ended = tokio::spawn(async { Popped::default() });
    (&mut ended).await.unwrap();
    popped_down_to(9, &[ended], READY_TIMEOUT, async || 10).await;
}

/// each of `total` members was given to one client, but for those in replies that got lost
async fn assert_given_once(
    cluster: &Cluster,
    clients: Vec<JoinHandle<Popped>>,
    total: usize,
) -> (usize, Vec<String>) {
    let (mut given, mut once, mut unanswered) = (0, BTreeSet::new(), 0);
    let mut unknowns = Vec::new();
    for client in clients {
        let popped = client.await.expect("client");
        given += popped.members.len();
        once.extend(popped.members);
        unanswered += popped.unanswered;
        unknowns.extend(popped.unknowns);
    }
    assert_eq!(once.len(), given, "a member was given out twice");
    assert!(
        once.len() <= total && total - once.len() <= unanswered,
        "lost {}",
        total - given
    );
    assert_converged(cluster).await;
    for (i, addr) in cluster.backend_addrs().iter().enumerate() {
        let mut backend = converge::connect(addr).await.unwrap();
        let keys: i64 = cmd("DBSIZE").query_async(&mut backend).await.unwrap();
        assert_eq!(keys, 0, "node {i}");
    }
    println!(
        "sp1: hints by node {:?}, pages of whole sets {:?}",
        calls(cluster, "srandmember").await,
        calls(cluster, "sscan").await
    );
    println!("sp1: Unknown calls: {}", unknowns.len());
    (unanswered, unknowns)
}

fn assert_no_unanswered(unanswered: usize, unknowns: &[String]) {
    assert_eq!(
        unanswered,
        0,
        "{unanswered} unanswered members, Unknown calls: {}\n{}",
        unknowns.len(),
        unknowns.join("\n")
    );
}

/// a set large enough for a table, popped at every node until it is empty
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_every_member_is_popped_once() {
    const MEMBERS: usize = 20_000;
    let cluster = start(ClusterOpts::default()).await;
    fill(&mut cluster.client(0), "large", MEMBERS).await;
    let clients = drain_all(&cluster, &["large".to_string()], MEMBERS);
    let (unanswered, unknowns) = assert_given_once(&cluster, clients, MEMBERS).await;
    assert_no_unanswered(unanswered, &unknowns);
}

/// more clients than members: nearly every candidate is gone when its entry has its turn
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_clients_contend_for_small_sets() {
    const MEMBERS: usize = 20;
    let cluster = start(ClusterOpts::default()).await;
    let keys: Vec<_> = (0..60).map(|i| format!("small:{i}")).collect();
    for key in &keys {
        fill(&mut cluster.client(1), key, MEMBERS).await;
    }
    let clients = drain_all(&cluster, &keys, MEMBERS);
    let (unanswered, unknowns) = assert_given_once(&cluster, clients, keys.len() * MEMBERS).await;
    assert_no_unanswered(unanswered, &unknowns);
}

/// a node dies and comes back with an empty backend while every node pops: it replays the entries with
/// the candidates of other nodes, and only replies that its own clients never got are in doubt
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_a_node_restarts_while_a_set_is_popped() {
    const MEMBERS: usize = 60_000;
    const RESTARTED: usize = 2;
    let mut cluster = start(ClusterOpts::default()).await;
    fill(&mut cluster.client(0), "large", MEMBERS).await;
    let clients = drain_all(&cluster, &["large".to_string()], MEMBERS);
    let popping = |cluster: &Cluster| {
        let mut client = cluster.client(0);
        async move {
            client
                .query_as::<usize>(cmd("SCARD").arg("large"))
                .await
                .unwrap()
        }
    };
    let left = async || popping(&cluster).await;
    popped_down_to(MEMBERS * 9 / 10, &clients, READY_TIMEOUT, left).await;
    cluster.kill(RESTARTED);
    let left = popping(&cluster).await;
    assert!(left > 0, "the node died too late");
    cluster
        .restart_backend(RESTARTED)
        .await
        .expect("empty backend");
    cluster.restart(RESTARTED).await.expect("restart");
    assert_given_once(&cluster, clients, MEMBERS).await;
}

/// a transaction that has to abort asks for 10000 members and pops none: no node logs them. one whose
/// watch holds pops them without a pass over the set
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_an_aborted_pop_logs_no_members() {
    const MEMBERS: usize = 12_000;
    const REQUESTS: u64 = 20;
    let cluster = start(ClusterOpts::default()).await;
    let mut client = cluster.client(0);
    let mut other = cluster.client(1);
    fill_with(&mut client, "set", MEMBERS, |i| format!("{i:075}")).await;
    let mut pop = pipe();
    pop.atomic().cmd("SPOP").arg("set").arg(10_000);
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let before = bytes_in(cluster.dir());
    for i in 0..REQUESTS {
        client.query(cmd("WATCH").arg("w")).await.expect("WATCH");
        other.query(cmd("SET").arg("w").arg(i)).await.expect("SET");
        client.sync().await.expect("RING SYNC");
        assert_eq!(client.query_pipe(&pop).await.expect("EXEC"), Value::Nil);
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let each = (bytes_in(cluster.dir()) - before) / REQUESTS;
    println!("sp1: an aborted SPOP of 10000 members adds {each} bytes to three nodes");
    assert!(each < 50_000, "{each} bytes for each request");

    client.query(cmd("WATCH").arg("w")).await.expect("WATCH");
    let Value::Array(reply) = client.query_pipe(&pop).await.expect("EXEC") else {
        panic!("the watch holds");
    };
    assert!(matches!(&reply[..], [Value::Array(popped)] if popped.len() == 10_000));
    let left: usize = client.query_as(cmd("SCARD").arg("set")).await.unwrap();
    assert_eq!(left, MEMBERS - 10_000);
    assert_converged(&cluster).await;
    assert_eq!(calls(&cluster, "sscan").await, [0; NODES]);
}

/// members of 10 kB: 92 to 104 of them fit into the bound of an entry, but not with their spares
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_spares_cost_no_pass_over_large_members() {
    const MEMBERS: usize = 1000;
    let cluster = start(ClusterOpts::default()).await;
    let mut client = cluster.client(0);
    fill_with(&mut client, "set", MEMBERS, |i| format!("{i:010000}")).await;
    let mut left = MEMBERS;
    // the last count does not fit either way, so it shows that a pass is seen
    for (count, pass) in [(90, false), (92, false), (104, false), (110, true)] {
        let before = calls(&cluster, "sscan").await;
        let popped: Vec<String> = client
            .query_as(cmd("SPOP").arg("set").arg(count))
            .await
            .unwrap();
        assert_eq!(popped.len(), count);
        left -= count;
        cluster.quiesce(QUIESCE).await.expect("quiesce");
        let after = calls(&cluster, "sscan").await;
        for node in 0..NODES {
            assert_eq!(
                after[node] > before[node],
                pass,
                "SPOP {count}, node {node}"
            );
        }
    }
    let size: usize = client.query_as(cmd("SCARD").arg("set")).await.unwrap();
    assert_eq!(size, left);
    assert_converged(&cluster).await;
}

/// many pops in one EXEC: while the members that they need fit into the entry together, no node reads a
/// whole set for them, whatever the spares would take. one whose members do not fit costs its own pass
/// and no other
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_the_pops_of_one_exec_cost_each_other_no_pass() {
    let cluster = start(ClusterOpts::default()).await;
    let mut client = cluster.client(0).with_timeout(READY_TIMEOUT * 5);
    fill(&mut client, "short", 40_000).await;
    fill_with(&mut client, "plain", 30_000, |i| format!("{i:0200}")).await;
    fill_with(&mut client, "large", 1000, |i| format!("{i:010000}")).await;
    type Pops = &'static [(usize, &'static str, usize)];
    // so many pops from a set with a count, and the pages of sets that a node may read for all of them
    let cases: [(Pops, u64); 6] = [
        (&[(1200, "plain", 1)], 0),
        (&[(2000, "plain", 1)], 0),
        (&[(90, "large", 1)], 0),
        (&[(60, "large", 1), (1000, "plain", 1)], 0),
        (&[(2, "short", 9000)], 0),
        // 5 MB: one pass over a set that one page or two hold
        (&[(1, "large", 500), (200, "plain", 1)], 3),
    ];
    for (pops, most) in cases {
        let mut exec = pipe();
        exec.atomic();
        let mut wanted = 0;
        for &(times, key, count) in pops {
            for _ in 0..times {
                exec.cmd("SPOP").arg(key).arg(count);
            }
            wanted += times * count;
        }
        let before = calls(&cluster, "sscan").await;
        let start = Instant::now();
        let mut popped = Popped::default();
        popped.take(client.query_pipe(&exec).await.expect("EXEC"));
        let took = start.elapsed();
        let once: BTreeSet<_> = popped.members.iter().collect();
        assert_eq!((popped.members.len(), once.len()), (wanted, wanted));
        cluster.quiesce(READY_TIMEOUT).await.expect("quiesce");
        let after = calls(&cluster, "sscan").await;
        let pages: Vec<_> = (0..NODES).map(|n| after[n] - before[n]).collect();
        println!("sp1: {pops:?} in one EXEC: {took:?}, pages of whole sets {pages:?}");
        assert!(pages.iter().all(|n| *n <= most), "{pops:?}: {pages:?}");
    }
    assert_converged(&cluster).await;
}

/// the canaries in a text, by their numbers
fn canaries(text: &str) -> BTreeSet<usize> {
    let number = |rest: &str| {
        let digits = rest.find(|c: char| !c.is_ascii_digit());
        rest[..digits.unwrap_or(rest.len())].parse().unwrap()
    };
    text.split("canary-").skip(1).map(number).collect()
}

/// a command log on every backend that takes every command, and the MONITOR feed of every node
async fn log_everything(cluster: &Cluster) -> Vec<Raw> {
    let ok = || F::Simple("OK".into());
    let mut feeds = Vec::new();
    for (node, addr) in cluster.backend_addrs().iter().enumerate() {
        let mut backend = Raw::open(addr, false).await;
        for (name, value) in [
            ("commandlog-execution-slower-than", "0"),
            ("commandlog-slow-execution-max-len", "100000"),
        ] {
            let set = backend.call(&["CONFIG", "SET", name, value]).await;
            assert_eq!(set, ok());
        }
        // a slow SADD of the members
        assert_eq!(backend.call(&["SLOWLOG", "RESET"]).await, ok());
        let mut feed = Raw::connect(cluster, node, false).await;
        assert_eq!(feed.call(&["MONITOR"]).await, ok());
        feeds.push(feed);
    }
    feeds
}

/// the lines of a feed up to a command that `client` of the same node sends now
async fn rest_of_feed(feed: &mut Raw, client: &mut Raw) -> Vec<String> {
    client.call(&["ECHO", "end of feed"]).await;
    let mut lines = Vec::new();
    // a feed can go on for ever without this line
    let read = async {
        while !lines
            .last()
            .is_some_and(|line: &String| line.contains("end of feed"))
        {
            lines.push(feed.frame().await.text().to_string());
        }
    };
    timeout(READY_TIMEOUT, read).await.expect("end of feed");
    lines
}

/// what others see of the pops of each node. MONITOR has a line for each, on every node, and no member.
/// a command log that takes every command has the SREM calls of the helper, so the members that were
/// popped, and none that the origin offered in vain
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_what_monitor_and_the_command_logs_show_of_a_pop() {
    const POPS: usize = 30;
    let cluster = start(ClusterOpts::default()).await;
    let mut client = cluster.client(0);
    fill_with(&mut client, "set", 400, |i| format!("canary-{i}")).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let mut feeds = log_everything(&cluster).await;

    let mut popped = Popped::default();
    for i in 0..POPS {
        let mut client = cluster.client(i % NODES);
        popped.take(client.query(cmd("SPOP").arg("set")).await.unwrap());
        popped.take(client.query(cmd("SPOP").arg("set").arg(2)).await.unwrap());
        let mut add = cmd("XADD");
        add.arg("stream").arg("*").arg("f").arg("v");
        client.query(&add).await.unwrap();
    }
    let popped = canaries(&popped.members.join(" "));
    assert_eq!(popped.len(), POPS * 3);
    cluster.quiesce(QUIESCE).await.expect("quiesce");

    for (node, feed) in feeds.iter_mut().enumerate() {
        let mut client = Raw::connect(&cluster, node, false).await;
        let lines = rest_of_feed(feed, &mut client).await;
        let count = |part: &str| lines.iter().filter(|line| line.contains(part)).count();
        // a third of the pops came through this node
        assert_eq!(count("\"SPOP\" \"set\""), POPS * 2 / NODES, "node {node}");
        assert_eq!(count("\"XADD\" \"stream\""), POPS / NODES, "node {node}");
        let remote = NODES - 1;
        assert_eq!(
            count("\"--vrspop2"),
            POPS * 2 / NODES * remote,
            "node {node}"
        );
        assert_eq!(
            count("\"1\" \"stream\""),
            POPS / NODES * remote,
            "node {node}"
        );
        assert_eq!(canaries(&lines.join(" ")), BTreeSet::new(), "node {node}");

        for log in [
            &["SLOWLOG", "GET", "-1"][..],
            &["COMMANDLOG", "GET", "-1", "slow"],
        ] {
            let text = format!("{:?}", client.call(log).await);
            assert!(text.contains("--vrspop2"), "node {node}");
            // the pops of the other nodes, whose replies nobody reads here
            assert!(text.contains("__vr:apply-evidence"), "node {node}");
            assert_eq!(canaries(&text), popped, "{log:?} on node {node}");
        }
    }
}

/// pops of clients and scripts that pop the same set in one entry, in both orders and through every node.
/// a script gets no candidates, the budget and the watches of the entry hold for both, and a node that
/// replays the log onto an empty backend has the same data
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn sp1_scripts_and_clients_pop_one_set() {
    const MEMBERS: usize = 400;
    const ROUNDS: usize = 4;
    const BODY: &str = "return redis.call('SPOP', KEYS[1], 2)";
    let mut cluster = start(ClusterOpts::default()).await;
    let mut client = cluster.client(0);
    fill_with(&mut client, "set", MEMBERS, |i| format!("canary-{i}")).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let mut feeds = log_everything(&cluster).await;
    let eval = |name| cmd(name).arg(BODY).arg(1).arg("set").clone();
    let pop = cmd("SPOP").arg("set").arg(2).clone();
    let both = |script_first: bool| {
        let mut exec = pipe();
        exec.atomic();
        let elements = [pop.clone(), eval("EVAL")];
        for at in [usize::from(script_first), usize::from(!script_first)] {
            exec.add_command(elements[at].clone());
        }
        exec
    };

    let mut popped = Popped::default();
    let drawn = calls(&cluster, "srandmember").await;
    for i in 0..ROUNDS * NODES {
        let mut client = cluster.client(i % NODES);
        popped.take(client.query(&eval("EVAL")).await.unwrap());
        for script_first in [false, true] {
            popped.take(client.query_pipe(&both(script_first)).await.expect("EXEC"));
        }
    }
    let after = calls(&cluster, "srandmember").await;
    let draws: Vec<_> = (0..NODES).map(|node| after[node] - drawn[node]).collect();
    assert_eq!(draws, [ROUNDS as u64 * 2; NODES], "one for each EXEC");

    // a script that may not write
    let refused = "Write commands are not allowed from read-only scripts";
    let mut raw = Raw::connect(&cluster, 0, false).await;
    let read = ["EVAL_RO", BODY, "1", "set"];
    assert!(raw.call(&read).await.text().contains(refused));
    for (command, reply) in [(&["MULTI"][..], "OK"), (&read, "QUEUED")] {
        assert_eq!(raw.call(command).await.text(), reply);
    }
    let answered = raw.call(&["EXEC"]).await;
    let F::Array(Some(items)) = &answered else {
        panic!("{answered:?}");
    };
    assert!(items[0].text().contains(refused), "{answered:?}");

    // a script of another node breaks a watch, and the entry with both aborts without candidates. then
    // the same entry runs
    let drawn = calls(&cluster, "srandmember").await[0];
    client.query(cmd("WATCH").arg("set")).await.expect("WATCH");
    let reply = cluster.client(1).query(&eval("EVAL")).await;
    popped.take(reply.unwrap());
    client.sync().await.expect("RING SYNC");
    let reply = client.query_pipe(&both(true)).await.expect("EXEC");
    assert_eq!(reply, Value::Nil);
    assert_eq!(calls(&cluster, "srandmember").await[0], drawn);
    client.query(cmd("WATCH").arg("set")).await.expect("WATCH");
    popped.take(client.query_pipe(&both(true)).await.expect("EXEC"));
    assert_eq!(calls(&cluster, "srandmember").await[0], drawn + 1);

    let given = canaries(&popped.members.join(" "));
    let times = ROUNDS * NODES * 5 + 3;
    assert_eq!((popped.members.len(), given.len()), (times * 2, times * 2));
    let left: usize = client.query_as(cmd("SCARD").arg("set")).await.unwrap();
    assert_eq!(left, MEMBERS - given.len());
    assert_converged(&cluster).await;

    for (node, feed) in feeds.iter_mut().enumerate() {
        let mut client = Raw::connect(&cluster, node, false).await;
        let lines = rest_of_feed(feed, &mut client).await;
        let text = lines.join(" ");
        assert_eq!(canaries(&text), BTreeSet::new(), "node {node}");
        for private in ["valkeyraft:guard", "__vr:"] {
            assert!(!text.contains(private), "{private} on node {node}");
        }
        // what the other nodes ran: two pops and three scripts a round, and those around the watch
        let shown = |part| text.matches(part).count();
        let remote = (NODES - 1) * ROUNDS;
        assert_eq!(shown("\"--vrspop2"), 2 * remote + usize::from(node != 0));
        assert_eq!(
            shown("\"EVALSHA\""),
            3 * remote + usize::from(node != 0) + usize::from(node != 1)
        );

        let text = format!("{:?}", client.call(&["SLOWLOG", "GET", "-1"]).await);
        assert_eq!(canaries(&text), given, "node {node}");
        // the log cuts an argument at 128 bytes, and the function of a body stands far behind them
        let wrappers: Vec<_> = text.split("--[[valkeyraft:guard]]").skip(1).collect();
        assert!(!wrappers.is_empty(), "node {node}");
        for wrapper in wrappers {
            let (start, _) = wrapper.split_once(" more bytes)").expect("a cut wrapper");
            assert!(start.len() < 130, "node {node}: {start}");
        }
    }

    let victim = NODES - 1;
    cluster.kill(victim);
    cluster
        .restart_backend(victim)
        .await
        .expect("empty backend");
    cluster.restart(victim).await.expect("restart");
    cluster.settled([victim]).await.expect("settled");
    assert_converged(&cluster).await;
}
