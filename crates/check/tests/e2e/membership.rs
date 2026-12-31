//! membership scenarios

use std::{
    fs,
    io::{BufRead, BufReader},
    net::TcpListener,
    process::{Command, Stdio},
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
use valkeyraft_check::{
    check,
    client::{CallError, Client, Mode},
    cluster::{self, Cluster, ClusterOpts},
    converge,
    history::{Call, Op, Outcome, Recorder, Ret},
    workload,
};

use super::{
    MIN_OK_NODE, QUIESCE,
    admin::{start_node, wait_word},
    assert_peer_tls, container_id, history, report,
    rollout::{number, status},
    start, until_stopped,
};

const SIZE: usize = 5;

async fn five(private_backends: &'static [usize]) -> Cluster {
    start(ClusterOpts {
        size: SIZE,
        private_backends,
        ..ClusterOpts::default()
    })
    .await
}

/// a SET on each node of `nodes`, and a GET of it on each other one after RING SYNC there
pub(super) async fn set_and_read(cluster: &Cluster, nodes: &[usize], tag: &str) {
    for &from in nodes {
        let mut set = redis::cmd("SET");
        set.arg(format!("m5:{tag}:{from}")).arg(from);
        let reply = cluster.client(from).query(&set).await;
        assert_eq!(reply, Ok(Value::Okay), "SET on node {from}, {tag}");
    }
    read(cluster, nodes, nodes, tag).await;
}

/// what the nodes `writers` wrote under `tag` is on each node of `readers`
async fn read(cluster: &Cluster, readers: &[usize], writers: &[usize], tag: &str) {
    for &to in readers {
        let mut client = cluster.client(to);
        client.sync().await.expect("RING SYNC");
        for &from in writers.iter().filter(|&&from| from != to) {
            let mut get = redis::cmd("GET");
            get.arg(format!("m5:{tag}:{from}"));
            let value: usize = client.query_as(&get).await.expect("GET");
            assert_eq!(value, from, "GET on node {to}, {tag}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_seed_discovery_recovers_a_link_with_peer_tls() {
    let mut cluster = start(ClusterOpts {
        peer_tls: true,
        ..ClusterOpts::default()
    })
    .await;
    // reserve a port with no peer behind it. the overrides also cover addresses from the wal.
    let stale = TcpListener::bind("127.0.0.1:0").expect("reserve a stale address");
    let addr = stale.local_addr().unwrap().to_string();
    let seed = format!("127.0.0.1:{}", cluster.lane().peer_port(1));
    for node in 0..3 {
        cluster.kill(node);
        let path = cluster.dir().join(format!("node{node}.toml"));
        let mut config: toml::Table = fs::read_to_string(&path).unwrap().parse().unwrap();
        let unreachable: &[usize] = if node == 0 { &[1, 2] } else { &[0] };
        let overrides: toml::Table = unreachable
            .iter()
            .map(|id| (id.to_string(), addr.clone().into()))
            .collect();
        config.insert("peer_addrs".into(), overrides.into());
        if node == 0 {
            config.insert(
                "seeds".into(),
                vec![toml::Value::String(seed.clone())].into(),
            );
        }
        fs::write(path, toml::to_string(&config).unwrap()).unwrap();
    }
    // nodes 1 and 2 can restart as a quorum. neither can dial node 0.
    cluster.start_node(1).expect("start node 1");
    cluster.start_node(2).expect("start node 2");
    for node in [1, 2] {
        cluster
            .wait_ready(node, cluster::READY_TIMEOUT)
            .await
            .unwrap();
    }
    let boot = cluster.log_len(0);
    cluster.start_node(0).expect("start node 0");
    cluster
        .wait_log_since(0, boot, "event=\"peer_up\" peer=1", cluster::READY_TIMEOUT)
        .await
        .expect("link to the seed");
    cluster.wait_ready(0, cluster::READY_TIMEOUT).await.unwrap();
    assert_peer_tls(&cluster).await;
    cluster.settled([0, 1]).await.expect("settled");
    set_and_read(&cluster, &[0, 1], "seed-discovery").await;
}

/// DEBUG DIGEST and the rest of the comparison, over a backend of every node
async fn assert_all_converged(cluster: &Cluster) {
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let conv = converge::compare(&cluster.backend_addrs())
        .await
        .expect("convergence tool");
    println!("{conv}");
    assert_eq!(conv.0.len(), SIZE, "a backend was not compared");
    assert!(conv.equal(), "backends diverged:\n{conv}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_static_five() {
    let mut cluster = five(&[]).await;
    assert_eq!(cluster.places(), SIZE);
    assert!((0..SIZE).all(|place| cluster.id(place) == place));
    set_and_read(&cluster, &[0, 1, 2, 3, 4], "all").await;
    assert_all_converged(&cluster).await;

    cluster.kill(4);
    set_and_read(&cluster, &[0, 1, 2, 3], "one-gone").await;
    // settled asks every node that it is given, the dead one too
    let dead = cluster.settled(0..SIZE).await;
    assert!(dead.is_err(), "settled beside a dead node");
    cluster.kill(3);
    set_and_read(&cluster, &[0, 1, 2], "two-gone").await;

    cluster.restart(3).await.expect("restart node 3");
    cluster.restart(4).await.expect("restart node 4");
    cluster.settled(0..SIZE).await.expect("settle");
    read(&cluster, &[3, 4], &[0, 1, 2, 3], "one-gone").await;
    read(&cluster, &[3, 4], &[0, 1, 2], "two-gone").await;
    set_and_read(&cluster, &[0, 1, 2, 3, 4], "back").await;
    assert_all_converged(&cluster).await;

    // a node that nobody has added gets nothing and disturbs nobody
    let stranger = cluster.add_place().await.expect("a place");
    assert_eq!(stranger, SIZE);
    start_node(&mut cluster, stranger).await;
    wait_word(&cluster, stranger, "not_added").await;
    set_and_read(&cluster, &[0, 1, 2, 3, 4], "stranger").await;
    serves_nobody(&cluster, stranger, "m5:stranger:0").await;
    let keys = cluster.backend(stranger).query(&redis::cmd("DBSIZE")).await;
    assert_eq!(keys, Ok(Value::Int(0)));
}

/// a read and a write at a node that is no voter
pub(super) async fn serves_nobody(cluster: &Cluster, node: usize, key: &str) {
    let mut client = cluster.client(node);
    let (mut get, mut set) = (redis::cmd("GET"), redis::cmd("SET"));
    for command in [get.arg(key), set.arg(key).arg("stolen")] {
        let answer = client.query(command).await;
        let loading =
            matches!(&answer, Err(CallError::Failed(text)) if text.starts_with("LOADING"));
        assert!(loading, "{answer:?}");
    }
}

/// a cluster of three gets a fourth node by RING ADD. it takes the whole log, also behind a restart of its own, and
/// serves nobody, because the table names it a learner
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_learner() {
    const VOTERS: [usize; 3] = [0, 1, 2];
    let mut cluster = start(ClusterOpts::default()).await;
    set_and_read(&cluster, &VOTERS, "early").await;
    let learner = add_learner(&mut cluster, 1).await;
    wait_word(&cluster, learner, "learner").await;
    for (round, tag) in ["added", "back"].into_iter().enumerate() {
        set_and_read(&cluster, &VOTERS, tag).await;
        follows(&cluster, &[0, 1, 2, learner]).await;
        serves_nobody(&cluster, learner, "m5:early:0").await;
        if round == 0 {
            // the voters do not miss it
            cluster.kill(learner);
            set_and_read(&cluster, &VOTERS, "alone").await;
            start_node(&mut cluster, learner).await;
            wait_word(&cluster, learner, "learner").await;
        }
    }
    let info = cluster.client(0).info().await.expect("RING INFO");
    assert_eq!(info.0["voters"], "0,1,2");
}

/// this node adds the next id to the table. a process that has waited for it runs there
pub(super) async fn add(cluster: &Cluster, by: usize, id: usize) {
    let address = format!("127.0.0.1:{}", cluster.lane().peer_port(id));
    let mut add = redis::cmd("RING");
    add.arg("ADD").arg(id).arg(address);
    let added = cluster.client(by).query(&add).await;
    let done = matches!(&added, Ok(Value::SimpleString(text)) if text.starts_with("OK epoch "));
    assert!(done, "{added:?}");
}

/// a new process that nobody has added yet
pub(super) async fn comes(cluster: &mut Cluster) -> usize {
    let new = cluster.add_place().await.expect("a place");
    assert_eq!(cluster.id(new), new);
    start_node(cluster, new).await;
    wait_word(cluster, new, "not_added").await;
    new
}

/// a new process that has a place in the table now
pub(super) async fn add_learner(cluster: &mut Cluster, by: usize) -> usize {
    let learner = comes(cluster).await;
    add(cluster, by, learner).await;
    learner
}

/// what a client hears to RING and these words
pub(super) async fn ring(cluster: &Cluster, node: usize, words: &str) -> String {
    let mut command = redis::cmd("RING");
    command.arg(words.split(' ').collect::<Vec<_>>());
    let mut client = cluster.client(node).with_timeout(cluster::READY_TIMEOUT);
    let asked = Instant::now();
    let answer = match client.query(&command).await {
        Ok(Value::SimpleString(text)) => text,
        other => format!("{other:?}"),
    };
    println!("{:?} RING {words} on {node}: {answer}", asked.elapsed());
    answer
}

/// orders a change until it is in effect. an arbiter that lags is waited for, as the answer asks
pub(super) async fn changes(cluster: &Cluster, by: usize, words: &str) {
    let answer = until_ok(cluster, by, words).await;
    let lags = answer.split_once("arbiter ").map(|(_, lags)| lags);
    let lags = lags.and_then(|lags| lags.split_once(" has not reached epoch "));
    // a node that has left shows no members any more
    if let Some((arbiter, epoch)) = lags.filter(|_| words != format!("REMOVE {by}")) {
        let epoch = format!(" epoch={} ", epoch.split('.').next().unwrap());
        until_member(cluster, by, arbiter.parse().unwrap(), &[&epoch]).await;
    }
}

/// repeats the order up to its first +OK, with a warning or without, and gives that answer. a new learner has no link
/// yet, and under load it can be too far behind. and for a moment after a kill or a cut another voter still hears the
/// node that is to be removed
pub(super) async fn until_ok(cluster: &Cluster, by: usize, words: &str) -> String {
    let asked = Instant::now();
    loop {
        let answer = ring(cluster, by, words).await;
        if answer.starts_with("OK epoch ") {
            return answer;
        }
        let not_yet = [
            "slots behind",
            "is not connected",
            " hears it: ",
            "repeat the command",
        ];
        let not_yet = not_yet.iter().any(|words| answer.contains(words));
        let again = not_yet && asked.elapsed() < QUIESCE;
        assert!(again, "{answer}\n{}", cluster.log_tail(by));
        sleep(Duration::from_millis(100)).await;
    }
}

/// waits until the line of this member in RING MEMBERS has all of these words
pub(super) async fn until_member(cluster: &Cluster, by: usize, id: usize, words: &[&str]) {
    let (asked, start) = (Instant::now(), format!("id={id} "));
    loop {
        let lines = members(cluster, by).await;
        let line = lines.iter().find(|line| line.starts_with(&start));
        if line.is_some_and(|line| words.iter().all(|word| line.contains(word))) {
            return;
        }
        assert!(asked.elapsed() < QUIESCE, "{words:?} not in {lines:#?}");
        sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn members(cluster: &Cluster, by: usize) -> Vec<String> {
    cluster
        .client(by)
        .query_as(redis::cmd("RING").arg("MEMBERS"))
        .await
        .expect("RING MEMBERS")
}

const COUNTERS: [(Mode, &str); 2] = [(Mode::Quorum, "members:q"), (Mode::Full, "members:f")];

/// on each node one client for each write mode: counters, and in the mode async a new key with each write, because
/// only a reply that is known before the write runs can come early
pub(super) struct Load {
    pub(super) rec: Arc<Recorder>,
    /// with the clients in the mode async
    early: bool,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Load {
    pub(super) fn on(cluster: &Cluster, nodes: &[usize]) -> Load {
        Load::of(cluster, nodes, true)
    }

    /// without the mode async: a kill of any node can lose its early replies
    pub(super) fn ordered(cluster: &Cluster, nodes: &[usize]) -> Load {
        Load::of(cluster, nodes, false)
    }

    fn of(cluster: &Cluster, nodes: &[usize], early: bool) -> Load {
        let mut load = Load {
            rec: Arc::default(),
            early,
            stop: Arc::default(),
            tasks: Vec::new(),
        };
        nodes.iter().for_each(|&node| load.also_on(cluster, node));
        load
    }

    pub(super) fn also_on(&mut self, cluster: &Cluster, node: usize) {
        let until = Instant::now() + 2 * cluster::READY_TIMEOUT;
        let mut drive = |mode, next: Box<dyn FnMut(u64) -> Option<Call> + Send>| {
            let client = cluster.client(node).with_mode(mode);
            let (rec, next) = (self.rec.clone(), until_stopped(&self.stop, next));
            let driver = workload::drive(rec, self.tasks.len(), client, until, next);
            self.tasks.push(tokio::spawn(driver));
        };
        for (mode, key) in COUNTERS {
            drive(mode, Box::new(workload::incr(key)));
        }
        if !self.early {
            return;
        }
        let next = move |n: u64| {
            let key = format!("members:a:{node}:{n}");
            let value = n.to_string();
            Some(Call::Set { key, value })
        };
        drive(Mode::Async, Box::new(next));
    }

    /// gives a learner its vote, and it serves clients of this load too
    pub(super) async fn goes_on_with(&mut self, cluster: &mut Cluster, by: usize, learner: usize) {
        changes(cluster, by, &format!("PROMOTE {learner}")).await;
        let ready = cluster.wait_ready(learner, cluster::READY_TIMEOUT).await;
        ready.expect("a voter serves");
        self.also_on(cluster, learner);
    }

    /// how many increments of this counter have an answer, and what it has to be for all of them
    pub(super) fn answered(&self, key: &str) -> (usize, i64) {
        needed(&self.rec.ops(), key)
    }

    /// waits until each of these nodes has answered enough writes of each mode that begin after this
    pub(super) async fn goes_on(&self, nodes: &[usize]) {
        let (asked, from) = (Instant::now(), self.rec.now_us());
        loop {
            let mut ops = self.rec.ops();
            ops.retain(|op| op.invoke_us >= from && matches!(op.outcome, Outcome::Ok(_)));
            let done = |node, key: &str| {
                let of = |op: &&Op| op.node == node && key_of(op).starts_with(key);
                ops.iter().filter(of).count() >= MIN_OK_NODE
            };
            let keys = ["members:q", "members:f", "members:a"];
            let keys = &keys[..if self.early { 3 } else { 2 }];
            if nodes
                .iter()
                .all(|&node| keys.iter().all(|key| done(node, key)))
            {
                return;
            }
            assert!(
                asked.elapsed() < QUIESCE,
                "no progress on each of {nodes:?}"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// ends the load and judges it by what these nodes hold: the counters, and the same data on each. how many
    /// writes with an early +OK of the node `gone` are lost. of each other node none is
    pub(super) async fn ends(
        self,
        cluster: &Cluster,
        nodes: &[usize],
        gone: Option<usize>,
    ) -> usize {
        self.stop.store(true, Ordering::Relaxed);
        let ops = history(&self.rec, self.tasks).await;
        let mut counts = COUNTERS.map(|_| Vec::new());
        let written =
            |op: &&Op| matches!((&op.call, &op.outcome), (Call::Set { .. }, Outcome::Ok(_)));
        let (left, stayed): (Vec<_>, Vec<_>) = ops
            .iter()
            .filter(written)
            .partition(|op| Some(op.node) == gone);
        let mut lost = 0;
        for &node in nodes {
            let mut client = cluster.client(node);
            client.sync().await.expect("RING SYNC");
            for ((_, key), counts) in COUNTERS.iter().zip(&mut counts) {
                let count: i64 = client.query_as(redis::cmd("GET").arg(key)).await.unwrap();
                counts.push(count);
            }
            assert_eq!(
                missing(&mut client, &stayed).await,
                0,
                "lost, by node {node}"
            );
            lost = missing(&mut client, &left).await;
        }
        for ((_, key), counts) in COUNTERS.iter().zip(&counts) {
            report(key, check::counter(&ops, key, counts));
        }
        follows(cluster, nodes).await;
        println!("{} writes, {lost} of {} are lost", ops.len(), left.len());
        lost
    }
}

/// how many increments of this counter have an answer, and the highest answer: a counter below it lacks one of them, also
/// when an increment without an answer makes up the count
fn needed(ops: &[Op], key: &str) -> (usize, i64) {
    let answers = ops.iter().filter(|op| key_of(op) == key);
    let answers = answers.filter_map(|op| match op.outcome {
        Outcome::Ok(Ret::Int(count)) => Some(count),
        _ => None,
    });
    let highest = answers.clone().max();
    (answers.count(), highest.unwrap_or(0))
}

#[test]
fn a_counter_needs_its_highest_answer_and_not_the_count() {
    let op = |outcome| Op {
        client: 0,
        node: 0,
        call: Call::Incr { key: "k".into() },
        invoke_us: 0,
        complete_us: 0,
        outcome,
    };
    let ops = [
        Outcome::Ok(Ret::Int(1)),
        Outcome::Unknown("timed out".into()),
        Outcome::Ok(Ret::Int(3)),
    ];
    // two answers, and a counter at 2 does not have the second one
    assert_eq!(needed(&ops.map(op), "k"), (2, 3));
}

fn key_of(op: &Op) -> &str {
    let (Call::Incr { key } | Call::Set { key, .. } | Call::Get { key } | Call::Rpush { key, .. }) =
        &op.call;
    key
}

/// how many keys of these writes the node of the client does not have
async fn missing(client: &mut Client, writes: &[&Op]) -> usize {
    let mut there = 0;
    for part in writes.chunks(1000) {
        let keys: Vec<_> = part.iter().map(|op| key_of(op)).collect();
        let count: usize = client
            .query_as(redis::cmd("EXISTS").arg(keys))
            .await
            .unwrap();
        there += count;
    }
    writes.len() - there
}

/// the end of a node that saw its own removal: nobody needs it any more, it lost no write, and a stop ends it
async fn is_over(cluster: &mut Cluster, node: usize) {
    wait_word(cluster, node, "removed").await;
    let asked = Instant::now();
    loop {
        let shown = status(cluster, node).await;
        if shown.contains("\"safe_to_stop\":true") {
            assert!(
                shown.contains("\"lost_writes\":0,\"open_writes\":0,"),
                "{shown}"
            );
            break;
        }
        assert!(asked.elapsed() < QUIESCE, "never safe to stop: {shown}");
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(stops(cluster, node).await, Some(0));
}

/// the exit code of a planned stop of a node that serves nobody
pub(super) async fn stops(cluster: &mut Cluster, node: usize) -> Option<i32> {
    cluster.terminate(node).expect("stop");
    let end = cluster.wait_exit(node, QUIESCE).await.expect("its end");
    end.code()
}

/// 3 to 4 to 3 nodes under load, as the runbook says: the node leaves by its own order. it loses no write with an
/// answer, not even an early one, and each client that waits there hears the end
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_four_nodes_and_back_to_three_under_load() {
    let mut cluster = start(ClusterOpts::default()).await;
    let mut load = Load::on(&cluster, &[0, 1, 2]);
    load.goes_on(&[0, 1, 2]).await;
    let new = add_learner(&mut cluster, 1).await;
    load.goes_on_with(&mut cluster, 1, new).await;
    load.goes_on(&[0, 1, 2, 3]).await;

    let waits = ["BLPOP nothing 0", "WAIT 9 0"].map(|line| {
        let mut client = cluster.client(2).with_timeout(cluster::READY_TIMEOUT);
        tokio::spawn(async move {
            let mut words = line.split(' ');
            let mut command = redis::cmd(words.next().unwrap());
            client.query(command.arg(words.collect::<Vec<_>>())).await
        })
    });
    let mut listener = TcpStream::connect(cluster.addr(2)).await.unwrap();
    listener.write_all(b"SUBSCRIBE c\r\n").await.unwrap();
    listener.read_u8().await.unwrap();
    changes(&cluster, 2, "REMOVE 2").await;
    for wait in waits {
        let end = timeout(QUIESCE, wait).await.expect("an end").unwrap();
        let refused = matches!(&end, Err(CallError::Unknown(text)) if text.contains("this node"));
        assert!(refused, "{end:?}");
    }
    let closed = timeout(QUIESCE, listener.read_to_end(&mut Vec::new())).await;
    let _ = closed.expect("a subscriber of a removed node stays open");
    load.goes_on(&[0, 1, 3]).await;
    until_member(&cluster, 0, 2, &["state=retired "]).await;
    is_over(&mut cluster, 2).await;
    load.goes_on(&[0, 1, 3]).await;
    assert_eq!(load.ends(&cluster, &[0, 1, 3], Some(2)).await, 0);
}

/// {0,1,2} to {0,1,3} in the order of the runbook, over TLS. node 2 is dead
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_a_dead_node_is_replaced_with_peer_tls() {
    let mut cluster = start(ClusterOpts {
        peer_tls: true,
        ..ClusterOpts::default()
    })
    .await;
    let mut load = Load::on(&cluster, &[0, 1, 2]);
    load.goes_on(&[0, 1, 2]).await;
    cluster.kill(2);
    let new = add_learner(&mut cluster, 0).await;
    // else node 0 still asks it to leave
    until_member(&cluster, 0, 2, &["view=0"]).await;
    changes(&cluster, 0, "REMOVE 2").await;
    load.goes_on_with(&mut cluster, 0, new).await;
    load.goes_on(&[0, 1, 3]).await;
    let info = cluster.client(new).info().await.expect("RING INFO");
    assert_eq!(info.0["voters"], "0,1,3");
    load.ends(&cluster, &[0, 1, 3], Some(2)).await;
}

/// the links of node 2 are cut in the middle of its replacement, and another node removes it. what only node 2 had with
/// an early +OK is lost, no other write is, and node 2 counts them when a refusal tells it of its removal. it never sees
/// the end of its ring, so another node says when it can stop
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_a_node_that_is_cut_off_is_removed_from_outside() {
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        ..ClusterOpts::default()
    })
    .await;
    let mut load = Load::on(&cluster, &[0, 1, 2]);
    let new = add_learner(&mut cluster, 1).await;
    load.goes_on(&[0, 1, 2]).await;
    let mut cut = cluster.client(2);
    for peer in [0, 1, new] {
        cut.isolate(peer).await.expect("isolate");
    }
    // behind the cut, so nobody else ever has it. the open write of the load can have come through
    let mut early = cluster.client(2).with_mode(Mode::Async);
    let mut alone = redis::cmd("SET");
    alone.arg("members:alone").arg(1);
    assert_eq!(early.query(&alone).await, Ok(Value::Okay));
    // else node 0 asks it to leave, and hears nothing
    until_member(&cluster, 0, 2, &["view=0"]).await;
    changes(&cluster, 0, "REMOVE 2").await;
    load.goes_on_with(&mut cluster, 0, new).await;
    load.goes_on(&[0, 1, 3]).await;
    cut.heal(None).await.expect("heal");
    wait_word(&cluster, 2, "removed").await;
    let lost = load.ends(&cluster, &[0, 1, 3], Some(2)).await;
    let alone = redis::cmd("EXISTS").arg("members:alone").to_owned();
    assert_eq!(cluster.client(0).query(&alone).await, Ok(Value::Int(0)));
    let lost = lost + 1;
    let shown = status(&cluster, 2).await;
    let known = number(&shown, "lost_writes") as usize;
    let open = number(&shown, "open_writes") as usize;
    assert!(known <= lost && lost <= known + open, "{lost} in {shown}");
    until_member(&cluster, 0, 2, &["state=retired "]).await;
    // code 0 would say that no answered write is lost
    assert_eq!(stops(&mut cluster, 2).await, Some(3));
}

/// a learner that is cut off holds up nobody, and it goes on behind the cut. one that has the whole log hears of its
/// removal and says when it can stop
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_a_learner_is_cut_off_under_load_and_removed() {
    const VOTERS: [usize; 3] = [0, 1, 2];
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        ..ClusterOpts::default()
    })
    .await;
    let load = Load::on(&cluster, &VOTERS);
    let learner = add_learner(&mut cluster, 1).await;
    until_member(&cluster, 1, learner, &["state=learner", "view=1"]).await;
    for voter in VOTERS {
        let isolated = cluster.client(voter).isolate(learner).await;
        isolated.expect("isolate");
    }
    until_member(&cluster, 1, learner, &["view=0"]).await;
    load.goes_on(&VOTERS).await;
    for voter in VOTERS {
        let healed = cluster.client(voter).heal(Some(learner)).await;
        healed.expect("heal");
    }
    until_member(&cluster, 1, learner, &["view=1"]).await;
    load.goes_on(&VOTERS).await;
    load.ends(&cluster, &VOTERS, None).await;
    follows(&cluster, &[0, 1, 2, learner]).await;
    changes(&cluster, 1, "REMOVE 3").await;
    is_over(&mut cluster, learner).await;
    set_and_read(&cluster, &VOTERS, "without").await;
}

/// the restored pair keeps one learner while the other gets a vote
pub(super) async fn grow_restored_pair(cluster: &mut Cluster) {
    let pair = [0, 2];
    set_and_read(cluster, &pair, "pair").await;
    let spare = add_learner(cluster, 0).await;
    let third = add_learner(cluster, 0).await;
    assert_eq!((spare, third), (3, 4));
    for node in [spare, third] {
        wait_word(cluster, node, "learner").await;
        until_member(cluster, 0, node, &["state=learner ", "lag=0 "]).await;
        serves_nobody(cluster, node, "m5:pair:0").await;
    }
    follows(cluster, &[0, 2, spare, third]).await;
    changes(cluster, 0, "PROMOTE 4").await;
    cluster
        .wait_ready(third, cluster::READY_TIMEOUT)
        .await
        .unwrap();
    let voters = [0, 2, third];
    cluster.settled(voters).await.unwrap();
    read(cluster, &[third], &pair, "pair").await;
    set_and_read(cluster, &voters, "third").await;
    serves_nobody(cluster, spare, "m5:third:4").await;

    let label = format!("peer=\"{spare}\"");
    let applied = "peer_applied_3";
    let heard = "peer_heard_by_3";
    for voter in voters {
        until_member(cluster, voter, spare, &["state=learner ", "view=1 "]).await;
        let info = cluster.client(voter).info().await.unwrap().0;
        assert_eq!(info["voters"], "0,2,4");
        assert!(info.contains_key(applied) && info.contains_key(heard));
        let (code, metrics) = cluster.admin(voter, "/metrics").await.unwrap();
        assert_eq!(code, 200);
        for key in ["peer_queue_bytes", "peer_sent_bytes_total"] {
            assert!(
                metrics.contains(&format!("valkeyraft_{key}{{{label}}} ")),
                "{metrics}"
            );
        }
    }
    changes(cluster, third, "REMOVE 3").await;
    is_over(cluster, spare).await;
    set_and_read(cluster, &voters, "without").await;
    for voter in voters {
        // the link can still carry the last word of the removal
        let deadline = Instant::now() + QUIESCE;
        loop {
            let info = cluster.client(voter).info().await.unwrap().0;
            assert_eq!(info["voters"], "0,2,4");
            assert_eq!(info["owners"], "0,2,4");
            assert_eq!(info["next_node_id"], "5");
            assert_eq!(info["pending_ring"], "none");
            let (code, metrics) = cluster.admin(voter, "/metrics").await.unwrap();
            assert_eq!(code, 200);
            assert!(
                metrics
                    .lines()
                    .any(|line| line == "valkeyraft_cluster_nodes 3")
            );
            assert!(
                metrics
                    .lines()
                    .any(|line| line == "valkeyraft_quorum_size 2")
            );
            let stale: Vec<_> = metrics
                .lines()
                .filter(|line| line.contains(&label))
                .collect();
            let listed = info.contains_key(applied)
                || info.contains_key(heard)
                || info["view"].split(',').any(|id| id == "3")
                || info.iter().any(|(key, value)| {
                    key.starts_with("peer_heard_by_") && value.split(',').any(|id| id == "3")
                });
            if !listed && stale.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {voter}: {info:?} {stale:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
        assert!(
            !members(cluster, voter)
                .await
                .iter()
                .any(|line| line.starts_with("id=3 "))
        );
    }
}

/// changes the file of a node, which reads it at its next start
pub(super) fn edit_file(cluster: &Cluster, node: usize, change: impl FnOnce(&mut toml::Table)) {
    let path = cluster.dir().join(format!("node{node}.toml"));
    let mut config: toml::Table = fs::read_to_string(&path).unwrap().parse().unwrap();
    change(&mut config);
    fs::write(path, toml::to_string(&config).unwrap()).unwrap();
}

/// whether a node calls this address within a second or two
async fn is_called(listener: &tokio::net::TcpListener) -> bool {
    let call = timeout(Duration::from_secs(2), listener.accept()).await;
    call.is_ok()
}

/// RING ADDR beside `peer_addrs`, as the runbook says: the entry in a file goes before the address of the table until
/// it is taken out and the node starts again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_an_address_changes_beside_peer_addrs() {
    use tokio::net::TcpListener;
    let mut cluster = start(ClusterOpts::default()).await;
    let old = format!("127.0.0.1:{}", cluster.lane().peer_port(2));
    // the port of a later place, which nobody takes here
    let new = format!("127.0.0.1:{}", cluster.lane().peer_port(3));
    let free = TcpListener::bind(&new).await.unwrap();
    for node in [0, 1] {
        edit_file(&cluster, node, |file| {
            let entry = toml::Table::from_iter([("2".into(), old.clone().into())]);
            file.insert("peer_addrs".into(), entry.into());
        });
        cluster.restart(node).await.expect("ready");
    }
    cluster.settled([0]).await.expect("settled");
    changes(&cluster, 0, &format!("ADDR 2 {new}")).await;
    cluster.kill(2);
    for node in [0, 1] {
        until_member(&cluster, node, 2, &[&format!("addr={new} "), "view=0"]).await;
    }
    let listener = TcpListener::bind(&old).await.unwrap();
    assert!(is_called(&listener).await && !is_called(&free).await);
    drop((listener, free));

    for node in [0, 1] {
        edit_file(&cluster, node, |file| drop(file.remove("peer_addrs")));
    }
    edit_file(&cluster, 2, |file| {
        file.insert("peer_addr".into(), new.clone().into());
    });
    for node in [2, 0, 1] {
        cluster.restart(node).await.expect("ready");
    }
    let asked = Instant::now();
    for node in [0, 1, 2] {
        while status(&cluster, node)
            .await
            .matches("\"link_up\":true")
            .count()
            < 2
        {
            assert!(asked.elapsed() < QUIESCE, "node {node} has not both links");
            sleep(Duration::from_millis(50)).await;
        }
    }
    cluster.settled(0..3).await.expect("settled");
    set_and_read(&cluster, &[0, 1, 2], "moved").await;
    cluster.kill(2);
    let there = TcpListener::bind(&new).await.unwrap();
    let listener = TcpListener::bind(&old).await.unwrap();
    assert!(is_called(&there).await && !is_called(&listener).await);
}

/// a node with `allow_insecure` for its peers takes an open address into the table of all. another one then refuses
/// its next start, until its own file names an address on loopback
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_an_open_address_in_the_table_ends_a_start() {
    let mut cluster = start(ClusterOpts::default()).await;
    let port = cluster.lane().peer_port(1);
    let order = format!("ADDR 1 localhost:{port}");
    let refused = ring(&cluster, 0, &order).await;
    assert!(refused.contains("ERR RING ADDR: "), "{refused}");
    edit_file(&cluster, 0, |file| {
        let parts = ["backend", "peers"].map(toml::Value::from);
        file.insert("allow_insecure".into(), parts.to_vec().into());
    });
    cluster.restart(0).await.expect("ready");
    cluster.settled([0]).await.expect("settled");
    changes(&cluster, 0, &order).await;
    until_member(&cluster, 2, 1, &["addr=localhost:"]).await;
    cluster.kill(2);
    let from = cluster.log_len(2);
    cluster.start_node(2).expect("start");
    let end = cluster.wait_exit(2, QUIESCE).await.expect("its end");
    assert_eq!(end.code(), Some(1));
    let log = &cluster.log(2)[from..];
    let why = "the table of members has an address of node 1 that is not on loopback";
    assert!(log.contains(why), "{log}");
    edit_file(&cluster, 2, |file| {
        let here = format!("127.0.0.1:{port}");
        let entry = toml::Table::from_iter([("1".into(), here.into())]);
        file.insert("peer_addrs".into(), entry.into());
    });
    cluster.restart(2).await.expect("ready");
    cluster.settled(0..3).await.expect("settled");
    set_and_read(&cluster, &[0, 1, 2], "open").await;
}

/// waits until the backends of these nodes hold the same. the learner is the last one
pub(super) async fn follows(cluster: &Cluster, nodes: &[usize]) {
    let addrs: Vec<_> = nodes
        .iter()
        .map(|&node| cluster.backend_addr(node))
        .collect();
    let learner = nodes[nodes.len() - 1];
    let asked = Instant::now();
    loop {
        let conv = converge::compare(&addrs).await.expect("convergence tool");
        if conv.equal() {
            return;
        }
        let late = asked.elapsed() > cluster::READY_TIMEOUT;
        assert!(
            !late,
            "the learner stays behind:\n{conv}\n{}",
            cluster.log_tail(learner)
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// three first starts of five nodes, one after another: the order, and the pause before each but the
/// first, in ms
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn m_first_start_of_five() {
    const STARTS: [([usize; SIZE], [u64; SIZE - 1]); 3] = [
        ([4, 3, 2, 1, 0], [0, 2000, 0, 300]),
        ([2, 4, 0, 3, 1], [1200, 0, 300, 0]),
        ([1, 0, 3, 4, 2], [0, 0, 2000, 100]),
    ];
    let mut cluster = five(&[]).await;
    for (order, pauses) in STARTS {
        println!("first start in the order {order:?} with pauses of {pauses:?} ms");
        for node in 0..SIZE {
            cluster.kill(node);
        }
        // without a wal on any node and with empty backends the next start is a first one again
        for node in 0..SIZE {
            cluster.wipe_wal(node).expect("wipe");
            let emptied = cluster.restart_backend(node).await;
            emptied.expect("an empty backend");
        }
        for (n, node) in order.into_iter().enumerate() {
            if let Some(before) = n.checked_sub(1) {
                sleep(Duration::from_millis(pauses[before])).await;
            }
            cluster.start_node(node).expect("start");
        }
        for node in 0..SIZE {
            let ready = cluster.wait_ready(node, cluster::READY_TIMEOUT).await;
            ready.expect("ready");
        }
        cluster.settled(0..SIZE).await.expect("settle");
        set_and_read(&cluster, &[0, 1, 2, 3, 4], "first").await;
        assert_all_converged(&cluster).await;
    }
}

/// a scenario of five that fails ends its nodes and removes its containers, also those of the places
/// above 2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn harness_a_red_cluster_of_five_leaves_nothing() {
    for size in [2, 8] {
        let opts = ClusterOpts {
            size,
            ..ClusterOpts::default()
        };
        let Err(error) = Cluster::start(opts).await else {
            panic!("a cluster of {size} started");
        };
        assert!(error.to_string().contains("runs 3 to 7"), "{error:#}");
    }
    let cluster = five(&[4]).await;
    let (lock, dir) = (cluster.run_lock(), cluster.dir().to_owned());
    let red = tokio::spawn(async move {
        let _cluster = cluster;
        panic!("a red scenario, on purpose");
    });
    let red: Result<(), _> = red.await;
    assert!(red.expect_err("a red scenario").is_panic());
    let left = cluster::leftovers(Some(lock.lane())).expect("leftovers");
    assert_eq!(left, "");
    // kept, as of every red scenario
    assert!(dir.join("node4.log").is_file());
    std::fs::remove_dir_all(dir).expect("remove the kept directory");
}

/// set for the process that the next scenario kills
const HOLD: &str = "VR_E2E_HOLD_FIVE";

/// a killed run of five leaves no container either: its last will removes those of every place
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn harness_a_killed_cluster_of_five_leaves_no_container() {
    if std::env::var_os(HOLD).is_some() {
        let cluster = five(&[3, 4]).await;
        for place in [3, 4] {
            let id = container_id(&cluster.lane().container_name(place)).expect("a container");
            println!("held {id}");
        }
        println!("dir {}", cluster.dir().display());
        // the kill comes now. without one the cluster ends as any other
        sleep(cluster::READY_TIMEOUT).await;
        return;
    }
    let name = "membership::harness_a_killed_cluster_of_five_leaves_no_container";
    let mut held = Command::new(std::env::current_exe().expect("this test binary"))
        .args(["--ignored", "--exact", name, "--nocapture"])
        .env(HOLD, "1")
        .stdout(Stdio::piped())
        .spawn()
        .expect("the run to kill");
    let mut ids = Vec::new();
    let mut lines = BufReader::new(held.stdout.take().expect("its stdout")).lines();
    let dir = loop {
        let line = lines.next().expect("it ended early").expect("a line");
        if let Some(id) = line.strip_prefix("held ") {
            ids.push(id.to_owned());
        } else if let Some(dir) = line.strip_prefix("dir ") {
            break dir.to_owned();
        }
    };
    held.kill().expect("kill");
    held.wait().expect("the end of the killed run");
    let asked = Instant::now();
    while ids.iter().any(|id| container_id(id).is_some()) {
        assert!(asked.elapsed() < cluster::READY_TIMEOUT, "left: {ids:?}");
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(ids.len(), 2);
    std::fs::remove_dir_all(dir).expect("remove its directory");
}
