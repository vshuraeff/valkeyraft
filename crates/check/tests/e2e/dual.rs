//! two masters and an arbiter as processes. what holds is shown by the answers to clients and by the logs of stopped
//! nodes. what a node says of itself is only waited for

use std::{
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

use redis::Value;
use tokio::{net::TcpStream, task::JoinSet, time::sleep};
use valkeyraft_check::{
    client::{CallError, Mode},
    cluster::{Cluster, ClusterOpts, READY_TIMEOUT, Turn},
    history::Outcome,
    latency,
};

use super::{
    QUIESCE,
    admin::{metric, start_node, wait_word},
    lifecycle::{backup, newest, take},
    max_gap,
    membership::{
        Load, add_learner, changes, edit_file, ring, set_and_read, stops, until_member, until_ok,
    },
    rollout::{binary, field, number, status, wal_info},
    start,
};

const A: usize = 0;
const B: usize = 1;
/// the arbiter. the harness cuts a link at the master that is one end of it
const T: usize = 2;
const MASTERS: [usize; 2] = [A, B];
/// beside other scenarios a write can come this much later than the rules say
const SLACK: Duration = Duration::from_secs(2);
const FULL: &str = "the arbiter log is full: no new write is taken";
const MIB: usize = 1 << 20;

async fn dual(arbiter_settings: &'static str) -> Cluster {
    start(ClusterOpts {
        arbiter: Some(T),
        arbiter_settings,
        debug_faults: true,
        ..ClusterOpts::default()
    })
    .await
}

/// SIGKILL of nodes that have run until now
fn down(cluster: &mut Cluster, nodes: &[usize]) {
    cluster.all_alive().expect("before the kill");
    nodes.iter().for_each(|&node| cluster.kill(node));
}

async fn up(cluster: &mut Cluster, nodes: &[usize]) {
    for &node in nodes {
        cluster.start_node(node).expect("start");
    }
    for &node in nodes {
        cluster
            .wait_ready(node, READY_TIMEOUT)
            .await
            .expect("ready");
    }
}

/// a number that the log of a stopped node gives to `wal-info`
fn on_disk(cluster: &Cluster, node: usize, name: &str) -> u64 {
    let text = wal_info(&cluster.dir().join(format!("node{node}")));
    let mut lines = text.lines();
    let value = lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(": "));
    let value = value.unwrap_or_else(|| panic!("{name} in {text}"));
    value.parse().expect("a number")
}

/// waits until the arbiter has cut its log above this slot, and says where the log begins
async fn arbiter_begins_above(cluster: &Cluster, slot: u64) -> u64 {
    let asked = Instant::now();
    loop {
        let shown = status(cluster, T).await;
        let first = number(&shown, "first_slot");
        if first > slot {
            return first;
        }
        assert!(asked.elapsed() < QUIESCE, "no cut above {slot}: {shown}");
        sleep(Duration::from_millis(50)).await;
    }
}

/// this master takes base files until its log begins above the slot
async fn master_begins_above(cluster: &Cluster, node: usize, slot: u64) -> u64 {
    let asked = Instant::now();
    let mut client = cluster.client(node);
    loop {
        let taken = take(&mut client).await;
        let info = client.info().await.expect("RING INFO");
        let first = info.num("log_first_slot").expect("log_first_slot") as u64;
        if first > slot {
            return first;
        }
        assert!(asked.elapsed() < QUIESCE, "{first} after {taken:?}");
        sleep(Duration::from_millis(50)).await;
    }
}

/// a client hears that this master has no quorum, to a read and to a write, when the lease is over
async fn refuses(cluster: &Cluster, node: usize) {
    let asked = Instant::now();
    let bound = Duration::from_millis(cluster.opts.lease_ms) + SLACK;
    let (mut get, mut set) = (redis::cmd("GET"), redis::cmd("SET"));
    let commands = [get.arg("dual:probe"), set.arg("dual:probe").arg(node)];
    loop {
        let mut client = cluster.client(node);
        let mut refused = 0;
        let mut heard = Vec::new();
        for command in &commands {
            let answer = client.query(command).await;
            let none = |text: &String| text.contains("has no quorum");
            refused += usize::from(matches!(&answer, Err(CallError::Unknown(text)) if none(text)));
            heard.push(answer);
        }
        if refused == commands.len() {
            println!("node {node} refuses after {:?}", asked.elapsed());
            return;
        }
        assert!(asked.elapsed() < bound, "node {node} answers {heard:?}");
        sleep(Duration::from_millis(50)).await;
    }
}

/// with this node frozen the masters `alone` have nobody. so the links that are cut are cut
async fn needs(cluster: &Cluster, frozen: usize, alone: &[usize]) {
    cluster.pause(frozen).expect("SIGSTOP");
    for &node in alone {
        refuses(cluster, node).await;
    }
    cluster.resume(frozen).expect("SIGCONT");
}

/// no master of the load goes without an answered write for longer than a lost node takes
fn no_gap(cluster: &Cluster, load: &Load, from: u64) {
    let (ops, to) = (load.rec.ops(), load.rec.now_us());
    let bound = Duration::from_millis(cluster.opts.suspect_ms) + SLACK;
    for node in MASTERS {
        let gap = max_gap(&ops, &[node], from, to);
        println!("node {node}: longest time without an answered write {gap:?}");
        assert!(gap <= bound, "node {node} took no write for {gap:?}");
    }
}

/// a planned stop of these nodes. no process has ended before it, and the offline tool takes each log
async fn stop(cluster: &mut Cluster, nodes: &[usize]) {
    cluster.all_alive().expect("until the end");
    for &node in nodes {
        assert_eq!(stops(cluster, node).await, Some(0), "node {node}");
        let text = wal_info(&cluster.dir().join(format!("node{node}")));
        let first = match node {
            0..=T => "first members: 0, 1, 2 (arbiter)",
            _ => "first members: none, this node joined a running cluster",
        };
        for line in [first, "can_open: yes"] {
            assert!(text.lines().any(|said| said == line), "{line}: {text}");
        }
    }
}

/// a planned stop without a majority. nobody decides the open writes of this node, and then it ends with 3
async fn stops_alone(cluster: &mut Cluster, node: usize) {
    cluster.all_alive().expect("before the stop");
    let code = stops(cluster, node).await;
    println!("node {node} ends with {code:?}");
    assert!(matches!(code, Some(0 | 3)), "node {node}: {code:?}");
}

/// the end of a scenario: both masters have each answered write of the load and hold the same
async fn over(mut cluster: Cluster, load: Load) {
    // a node that has just started is ready before it can write
    load.goes_on(&MASTERS).await;
    load.ends(&cluster, &MASTERS, None).await;
    stop(&mut cluster, &[A, B, T]).await;
}

/// a new arbiter that has a place in the table now
async fn add_arbiter(cluster: &mut Cluster, by: usize) -> usize {
    let new = cluster.add_arbiter_place().await.expect("a place");
    start_node(cluster, new).await;
    wait_word(cluster, new, "not_added").await;
    let port = cluster.lane().peer_port(new);
    changes(cluster, by, &format!("ADD {new} 127.0.0.1:{port} ARBITER")).await;
    new
}

/// whether `backup-verify` takes the file, and what it says. with a log, whether that has no write the file lacks
fn verifies(file: &Path, log: Option<&Path>) -> (bool, String) {
    let mut verify = Command::new(binary());
    verify.arg("backup-verify").arg(file);
    if let Some(log) = log {
        verify.arg("--wal").arg(log);
    }
    let said = verify.output().expect("backup-verify");
    let text = String::from_utf8_lossy(&said.stdout).into_owned();
    (said.status.success(), text)
}

/// node 0 is stopped, and no other log is of use. the steps of the runbook: `recover-one` first without and then with
/// the word that accepts the loss. it serves alone, gets a master and an arbiter with new ids, and the arbiter carries
/// the writes of the new master
async fn begins_again(mut cluster: Cluster, mut load: Load) {
    let (good, text) = verifies(&newest(&cluster), None);
    assert!(good && text.contains("import: yes"), "{text}");
    for accept in [false, true] {
        let mut command = Command::new(binary());
        command.args(["recover-one", "--config"]);
        command.arg(cluster.dir().join(format!("node{A}.toml")));
        command.args(["--recovery-id", "dual"]);
        if accept {
            command.arg("--accept-loss");
        }
        let said = command.output().expect("recover-one");
        println!("{}", String::from_utf8_lossy(&said.stdout));
        assert_eq!(said.status.success(), accept, "{said:?}");
    }
    up(&mut cluster, &[A]).await;
    load.goes_on(&[A]).await;
    let master = add_learner(&mut cluster, A).await;
    load.goes_on_with(&mut cluster, A, master).await;
    let arbiter = add_arbiter(&mut cluster, A).await;
    changes(&cluster, A, &format!("PROMOTE {arbiter}")).await;
    down(&mut cluster, &[A]);
    load.goes_on(&[master]).await;
    up(&mut cluster, &[A]).await;
    load.goes_on(&[A, master]).await;
    load.ends(&cluster, &[A, master], None).await;
    stop(&mut cluster, &[A, master, arbiter]).await;
}

/// the arbiter is away for a change of the ring, and the masters cut their logs above its end. then node 1 is lost and
/// the arbiter comes back
async fn missed_ring(one_starts_again: bool) -> (Cluster, Load) {
    let mut cluster = dual("").await;
    let mut load = Load::ordered(&cluster, &MASTERS);
    let third = add_learner(&mut cluster, A).await;
    load.goes_on_with(&mut cluster, A, third).await;
    down(&mut cluster, &[T]);
    let ended = on_disk(&cluster, T, "cursor");
    changes(&cluster, third, &format!("REMOVE {third}")).await;
    // too early: without the arbiter it stays `retiring`, and its log alone would show the arbiter the change
    down(&mut cluster, &[third]);
    for node in MASTERS {
        master_begins_above(&cluster, node, ended).await;
    }
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    if one_starts_again {
        down(&mut cluster, &[A]);
        start_node(&mut cluster, A).await;
    }
    start_node(&mut cluster, T).await;
    (cluster, load)
}

/// for how many seconds the arbiter has needed slots that the others have cut off. `null` is no number
fn behind_base(shown: &str) -> f64 {
    let waits = field(shown, "behind_base_s").parse();
    waits.unwrap_or_else(|_| panic!("it does not wait: {shown}"))
}

/// the same when the master that is left has started again, so nobody knows how far the disk of the lost one is. it
/// serves nobody and takes no order
async fn missed_ring_closed() -> (Cluster, Load) {
    let (cluster, load) = missed_ring(true).await;
    // longer than a revocation, a lease and the pause between two questions for a base
    sleep(Duration::from_secs(8)).await;
    let closed = load.rec.now_us();
    let (mut get, mut set) = (redis::cmd("GET"), redis::cmd("SET"));
    for command in [get.arg("members:q"), set.arg("dual:probe").arg(A)] {
        // by its text: a connection that nobody takes is a failure too
        let answer = cluster.client(A).query(command).await;
        let refused =
            matches!(&answer, Err(CallError::Failed(text)) if text.starts_with("LOADING "));
        assert!(
            refused,
            "one of two voters that know the ring answers {answer:?}"
        );
    }
    let answer = ring(&cluster, A, &format!("REMOVE {B}")).await;
    assert!(answer.starts_with("Err(Failed(\"LOADING "), "{answer}");
    // what an operator can read: nobody shows its members to a new client now. an arbiter that knows the ring and
    // lacks slots says log_cut and votes
    let shown = status(&cluster, T).await;
    assert!(shown.contains("\"reason\":\"no_quorum\""), "{shown}");
    println!("the arbiter waits for {} s", behind_base(&shown));
    // the clients of the load go on asking, and none of them is served
    sleep(SLACK).await;
    let mut ops = load.rec.ops();
    ops.retain(|op| op.invoke_us >= closed);
    assert!(ops.iter().any(|op| op.node == A), "nobody asked");
    let written = ops.iter().find(|op| matches!(op.outcome, Outcome::Ok(_)));
    assert!(written.is_none(), "{written:?}");
    (cluster, load)
}

/// the arbiter stops and starts again with a log that begins above slot 0. then its vote carries the writes of one
/// master. at the end the logs of both masters have no write outside a backup of one of them
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_arbiter_restarts_above_slot_0() {
    let mut cluster = dual("").await;
    let port = cluster.lane().client_port(T);
    let connected = TcpStream::connect(("127.0.0.1", port)).await;
    assert!(connected.is_err(), "an arbiter listens for clients");
    let backups = cluster.dir().join("backups");
    std::fs::create_dir(&backups).unwrap();
    edit_file(&cluster, A, |file| {
        let dir = backups.display().to_string();
        file.insert("backup_dir".into(), dir.into());
        file.insert("backup_reserve_mb".into(), 0.into());
    });
    cluster.restart(A).await.expect("ready");

    let load = Load::ordered(&cluster, &MASTERS);
    let cut = arbiter_begins_above(&cluster, 0).await;
    stop(&mut cluster, &[T]).await;
    assert!(on_disk(&cluster, T, "base") >= cut);
    load.goes_on(&MASTERS).await;
    up(&mut cluster, &[T]).await;
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    load.goes_on(&[A]).await;
    up(&mut cluster, &[B]).await;
    load.goes_on(&MASTERS).await;

    load.ends(&cluster, &MASTERS, None).await;
    let saved = backup(&mut cluster.client(A), "dual").await;
    let file = backups.join(&saved.expect("a backup")["name"]);
    stop(&mut cluster, &[A, B, T]).await;
    for node in MASTERS {
        let log = cluster.dir().join(format!("node{node}"));
        let (none, text) = verifies(&file, Some(&log));
        assert!(
            none && text.contains("wal_writes: 0\n"),
            "node {node}: {text}"
        );
    }
}

/// the link between the masters is cut. both take writes, and each gets those of the other one through the arbiter
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_cut_masters() {
    let cluster = dual("").await;
    let load = Load::on(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    let cut = load.rec.now_us();
    cluster.client(A).isolate(B).await.expect("isolate");
    // long enough that a master which only fetches what the other one writes would fall behind
    for round in 0..8 {
        sleep(Duration::from_secs(1)).await;
        set_and_read(&cluster, &MASTERS, &format!("cut:{round}")).await;
    }
    load.goes_on(&MASTERS).await;
    no_gap(&cluster, &load, cut);
    needs(&cluster, T, &MASTERS).await;
    load.goes_on(&MASTERS).await;
    cluster.client(A).heal(None).await.expect("heal");
    over(cluster, load).await;
}

/// the link between a master and the arbiter is cut. no client notices, and the arbiter goes on to cut its log
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_cut_arbiter() {
    let mut cluster = dual("").await;
    let load = Load::on(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    let before = arbiter_begins_above(&cluster, 0).await;
    let cut = load.rec.now_us();
    cluster.client(A).isolate(T).await.expect("isolate");
    sleep(Duration::from_secs(3)).await;
    set_and_read(&cluster, &MASTERS, "cut").await;
    load.goes_on(&MASTERS).await;
    // the word of the disk of A comes through B
    let shown = number(&status(&cluster, T).await, "first_slot").max(before);
    let later = arbiter_begins_above(&cluster, shown).await;
    no_gap(&cluster, &load, cut);
    needs(&cluster, B, &[A]).await;
    load.goes_on(&MASTERS).await;
    cluster.client(A).heal(None).await.expect("heal");
    load.goes_on(&MASTERS).await;
    load.ends(&cluster, &MASTERS, None).await;
    stop(&mut cluster, &[A, B, T]).await;
    assert!(on_disk(&cluster, T, "base") >= later);
}

/// each two of the three are killed in turn. the one that is left answers nobody, and nothing is missing after it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_two_down() {
    let mut cluster = dual("").await;
    let load = Load::ordered(&cluster, &MASTERS);
    for left in [A, B, T] {
        load.goes_on(&MASTERS).await;
        let gone: Vec<_> = [A, B, T].into_iter().filter(|&n| n != left).collect();
        down(&mut cluster, &gone);
        if left != T {
            refuses(&cluster, left).await;
        }
        up(&mut cluster, &gone).await;
    }
    over(cluster, load).await;
}

/// while the masters do not hear each other, a write in the mode full is answered without the other one. a read there
/// has it after RING SYNC
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_full_apart() {
    const ROUNDS: usize = 40;
    let cluster = dual("").await;
    let load = Load::on(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    cluster.client(A).isolate(B).await.expect("isolate");
    let mut late = 0;
    for round in 0..ROUNDS {
        let (from, to) = [(A, B), (B, A)][round % 2];
        let mut set = redis::cmd("SET");
        set.arg("dual:apart").arg(round);
        let mut writer = cluster.client(from).with_mode(Mode::Full);
        assert_eq!(writer.query(&set).await, Ok(Value::Okay), "{round}");
        let mut reader = cluster.client(to);
        let mut get = redis::cmd("GET");
        get.arg("dual:apart");
        let at_once: Option<usize> = reader.query_as(&get).await.expect("GET");
        late += usize::from(at_once != Some(round));
        reader.sync().await.expect("RING SYNC");
        let synced: Option<usize> = reader.query_as(&get).await.expect("GET");
        assert_eq!(synced, Some(round), "after RING SYNC on node {to}");
    }
    println!("{late} of {ROUNDS} reads without RING SYNC missed a write in the mode full");
    needs(&cluster, T, &MASTERS).await;
    load.goes_on(&MASTERS).await;
    cluster.client(A).heal(None).await.expect("heal");
    over(cluster, load).await;
}

/// one master is lost, and the other one writes until the log of the arbiter is full. how many large values were
/// answered. the next one was refused
async fn fills() -> (Cluster, Load, usize) {
    let mut cluster = dual("arbiter_backlog_max_mb = 64\n").await;
    let load = Load::ordered(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    load.goes_on(&[A]).await;
    let mut client = cluster.client(A);
    let mut large = 0;
    let refused = loop {
        let mut set = redis::cmd("SET");
        set.arg(format!("dual:large:{large}")).arg(vec![b'x'; MIB]);
        let answer = client.query(&set).await;
        if answer != Ok(Value::Okay) {
            break answer;
        }
        large += 1;
        assert!(large < 100, "{large} MiB and no limit");
    };
    println!("{large} values of 1 MiB, then {refused:?}");
    assert!(is_full(&refused) && large > 40, "{large}: {refused:?}");
    (cluster, load, large)
}

fn is_full(answer: &Result<Value, CallError>) -> bool {
    matches!(answer, Err(CallError::Unknown(text)) if text.contains(FULL))
}

/// a master is away until the log of the arbiter is full. then the other one takes no write and answers reads, and
/// what it refused is nowhere. with the master back both take writes again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_backlog() {
    let (mut cluster, load, large) = fills().await;
    let mut client = cluster.client(A);
    let mut exec = redis::pipe();
    exec.atomic().cmd("GET").arg("dual:large:0");
    assert!(is_full(&client.query_pipe(&exec).await));
    assert!(is_full(&client.query(redis::cmd("RING").arg("SYNC")).await));
    let mut length = redis::cmd("STRLEN");
    let length: usize = client
        .query_as(length.arg("dual:large:0"))
        .await
        .expect("a read");
    assert_eq!(length, MIB);

    up(&mut cluster, &[B]).await;
    load.goes_on(&MASTERS).await;
    for node in MASTERS {
        let mut client = cluster.client(node);
        client.sync().await.expect("RING SYNC");
        let mut there = redis::cmd("EXISTS");
        there.arg(
            (0..large)
                .map(|n| format!("dual:large:{n}"))
                .collect::<Vec<_>>(),
        );
        let there: usize = client.query_as(&there).await.expect("EXISTS");
        assert_eq!(there, large, "answered writes on node {node}");
        let mut taken = redis::cmd("EXISTS");
        taken.arg(format!("dual:large:{large}"));
        assert_eq!(client.query(&taken).await, Ok(Value::Int(0)));
    }
    over(cluster, load).await;
}

/// the lost master does not come back. its removal is taken while the log is full, and ends that
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_backlog_ends_with_a_removal() {
    let (mut cluster, load, _) = fills().await;
    changes(&cluster, A, &format!("REMOVE {B}")).await;
    load.goes_on(&[A]).await;
    load.ends(&cluster, &[A], None).await;
    stop(&mut cluster, &[A, T]).await;
}

/// one master stops, the other one goes on and cuts its log, and then its disk is lost and the arbiter is killed too. the
/// disk of the arbiter alone has the log between them, and the first master gets each answered write from it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_two_holders() {
    let mut cluster = dual("").await;
    let load = Load::ordered(&cluster, &MASTERS);
    let cut = arbiter_begins_above(&cluster, 0).await;
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    let behind = on_disk(&cluster, B, "cursor");
    load.goes_on(&[A]).await;
    master_begins_above(&cluster, A, behind).await;
    load.goes_on(&[A]).await;
    down(&mut cluster, &[A, T]);
    assert!(on_disk(&cluster, A, "base") > behind);
    assert!(on_disk(&cluster, T, "base") >= cut);
    // what the runbook asks before a master goes on alone: the arbiter has writes above the file of the master
    let log = cluster.dir().join(format!("node{T}"));
    let (none, text) = verifies(&newest(&cluster), Some(&log));
    let held = text.lines().find(|line| line.starts_with("wal_writes: "));
    let held = held.unwrap_or_else(|| panic!("{text}"));
    println!(
        "{held}, and the cursor of the master is {}",
        on_disk(&cluster, A, "cursor")
    );
    assert!(
        !none && held.contains(" first ") && held.contains(" last "),
        "{text}"
    );
    cluster.wipe_wal(A).expect("wipe");
    up(&mut cluster, &[B, T]).await;
    load.goes_on(&[B]).await;
    load.ends(&cluster, &[B], None).await;
    stop(&mut cluster, &[B, T]).await;
}

/// the arbiter is down while each of the masters cuts its log above that of the arbiter. where the one ends, and the
/// lowest begin of the others
async fn away(cluster: &mut Cluster, load: &Load, masters: &[usize]) -> (u64, u64) {
    load.goes_on(masters).await;
    down(cluster, &[T]);
    let ended = on_disk(cluster, T, "cursor");
    let mut begins = u64::MAX;
    for &node in masters {
        begins = begins.min(master_begins_above(cluster, node, ended).await);
    }
    load.goes_on(masters).await;
    (ended, begins)
}

/// all masters stop, and only those of `back` start again, beside the arbiter: nobody can say what the disks of the
/// others hold. the arbiter says that it is not ready while it lacks slots, and votes
async fn waits(cluster: &mut Cluster, load: &Load, masters: &[usize], back: &[usize], ended: u64) {
    down(cluster, masters);
    cluster.start_node(T).expect("start");
    up(cluster, back).await;
    load.goes_on(back).await;
    wait_word(cluster, T, "log_cut").await;
    let shown = status(cluster, T).await;
    let first = number(&shown, "first_slot");
    assert!(
        first <= ended,
        "it jumped to {first} without a word of the lost ones"
    );
    behind_base(&shown);
}

/// the arbiter is away while both masters cut their logs above its own. first both are there when it comes back, and it
/// jumps. then one of them is down too, and nobody knows how far its disk is: the arbiter votes for new writes, and it
/// gets over the gap when that master is back
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_arbiter_away() {
    let mut cluster = dual("").await;
    let load = Load::ordered(&cluster, &MASTERS);
    let mut gaps = Vec::new();
    for one_is_lost in [false, true] {
        let (ended, begins) = away(&mut cluster, &load, &MASTERS).await;
        let back = Instant::now();
        if one_is_lost {
            waits(&mut cluster, &load, &MASTERS, &[A], ended).await;
            up(&mut cluster, &[B]).await;
        } else {
            up(&mut cluster, &[T]).await;
        }
        arbiter_begins_above(&cluster, begins - 1).await;
        println!(
            "one is lost: {one_is_lost}. over the gap after {:?}",
            back.elapsed()
        );
        // each master in turn has nobody but the arbiter
        for node in MASTERS {
            load.goes_on(&MASTERS).await;
            down(&mut cluster, &[node]);
            load.goes_on(&[A + B - node]).await;
            up(&mut cluster, &[node]).await;
        }
        gaps.push((ended, begins));
    }
    println!("the end of the log of the arbiter, and the begin of that of the masters: {gaps:?}");
    load.goes_on(&MASTERS).await;
    load.ends(&cluster, &MASTERS, None).await;
    stop(&mut cluster, &[A, B, T]).await;
    assert!(on_disk(&cluster, T, "base") >= gaps[1].1);
}

/// the arbiter waits as in `d_arbiter_away`, and the lost master never comes back. its removal ends the wait, and a new
/// master takes its place
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_a_removal_ends_the_wait() {
    let mut cluster = dual("").await;
    let mut load = Load::ordered(&cluster, &MASTERS);
    let (ended, begins) = away(&mut cluster, &load, &MASTERS).await;
    waits(&mut cluster, &load, &MASTERS, &[A], ended).await;
    cluster.wipe_wal(B).expect("wipe");
    changes(&cluster, A, &format!("REMOVE {B}")).await;
    arbiter_begins_above(&cluster, begins - 1).await;
    wait_word(&cluster, T, "ready").await;
    assert!(status(&cluster, T).await.contains("\"behind_base_s\":null"));
    let new = add_learner(&mut cluster, A).await;
    load.goes_on_with(&mut cluster, A, new).await;
    down(&mut cluster, &[A]);
    load.goes_on(&[new]).await;
    up(&mut cluster, &[A]).await;
    load.goes_on(&[A, new]).await;
    load.ends(&cluster, &[A, new], None).await;
    stop(&mut cluster, &[A, new, T]).await;
}

/// four masters and an arbiter that waits, and two masters are lost. writes go on, and each removal is refused, because
/// the ring after it still names the other lost one. when one is back with its log, the other one can go
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_two_lost_masters() {
    let mut cluster = dual("").await;
    let mut load = Load::ordered(&cluster, &MASTERS);
    let mut masters = MASTERS.to_vec();
    for _ in 0..2 {
        let new = add_learner(&mut cluster, A).await;
        load.goes_on_with(&mut cluster, A, new).await;
        masters.push(new);
    }
    let (one, other) = (masters[2], masters[3]);
    let (ended, begins) = away(&mut cluster, &load, &masters).await;
    waits(&mut cluster, &load, &masters, &MASTERS, ended).await;
    for lost in [one, other] {
        let answer = ring(&cluster, A, &format!("REMOVE {lost}")).await;
        assert!(answer.contains("voters would be alive"), "{answer}");
        assert!(!answer.contains("can pass now"), "{answer}");
    }
    load.goes_on(&MASTERS).await;
    up(&mut cluster, &[one]).await;
    changes(&cluster, A, &format!("REMOVE {other}")).await;
    arbiter_begins_above(&cluster, begins - 1).await;
    load.goes_on(&masters[..3]).await;
    load.ends(&cluster, &masters[..3], None).await;
    stop(&mut cluster, &[A, B, one, T]).await;
}

/// the arbiter stands on the host of one master. without the other host this one goes on. without this host the other
/// one stops, and it has each write that was answered in the mode full
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_arbiter_beside() {
    let mut cluster = dual("").await;
    let load = Load::ordered(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    load.goes_on(&[A]).await;
    up(&mut cluster, &[B]).await;
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[A, T]);
    refuses(&cluster, B).await;
    for key in ["members:f", "members:q"] {
        let (answered, highest) = load.answered(key);
        let get = redis::cmd("GET").arg(key).to_owned();
        let there: i64 = cluster.backend(B).query_as(&get).await.expect("GET");
        println!(
            "{key}: {answered} answered up to {highest}, {there} in the backend of the other host"
        );
        assert!(
            key != "members:f" || there >= highest && there >= answered as i64,
            "lost with the host"
        );
    }
    up(&mut cluster, &[A, T]).await;
    over(cluster, load).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_promote_cover() {
    promote_cover(None).await;
}

/// the link of the old master to the arbiter is slow too. so it alone knows how the last slots before the new ring
/// ended, until one of the others has them on its disk. the +OK has to wait for that, which takes one way of a link
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_promote_cover_over_slow_links() {
    promote_cover(Some(800)).await;
}

/// a master is lost for good, and a new one takes its place, but not before the removal of the lost one. it is down for
/// a time, and the arbiter cuts its log above the end of that of the new one: only the old master has the slots between,
/// and its link to the new one is slow. at the +OK of the promotion the new master and the old one are killed, and the
/// disk of the old one is lost too. `to_arbiter` is the delay in ms of the link to the arbiter
async fn promote_cover(to_arbiter: Option<u64>) {
    let mut cluster = dual("").await;
    let mut load = Load::ordered(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    load.goes_on(&[A]).await;
    let new = add_learner(&mut cluster, A).await;
    let first = format!("remove it first with RING REMOVE {B}");
    let asked = Instant::now();
    loop {
        let answer = ring(&cluster, A, &format!("PROMOTE {new}")).await;
        if answer.contains(&first) {
            break;
        }
        let again = !answer.starts_with("OK ") && asked.elapsed() < QUIESCE;
        assert!(again, "beside a lost master: {answer}");
        sleep(Duration::from_millis(100)).await;
    }
    changes(&cluster, A, &format!("REMOVE {B}")).await;
    // until then the arbiter keeps its log for the lost one
    until_member(&cluster, A, B, &["state=retired "]).await;
    let asked = Instant::now();
    loop {
        let [ahead, there] = [status(&cluster, A).await, status(&cluster, new).await]
            .map(|shown| number(&shown, "first_open_slot"));
        if ahead < there + 512 {
            break;
        }
        assert!(asked.elapsed() < QUIESCE, "it stays at {there} of {ahead}");
        sleep(Duration::from_millis(50)).await;
    }
    down(&mut cluster, &[new]);
    let ended = on_disk(&cluster, new, "cursor");
    let cut = arbiter_begins_above(&cluster, ended).await;
    cluster.client(A).delay(new, 500).await.expect("delay");
    if let Some(ms) = to_arbiter {
        cluster.client(A).delay(T, ms).await.expect("delay");
    }
    start_node(&mut cluster, new).await;
    until_ok(&cluster, A, &format!("PROMOTE {new}")).await;
    down(&mut cluster, &[new, A]);
    let reaches = on_disk(&cluster, new, "cursor");
    println!(
        "the new one stood at {ended}, the arbiter begins at {cut}, and at the +OK the new one has all below {reaches}"
    );
    assert!(
        reaches >= cut,
        "nobody has the slots from {reaches} to {cut}"
    );
    let text = wal_info(&cluster.dir().join(format!("node{new}")));
    assert!(
        text.contains("\njoined: fence "),
        "it gives no vote: {text}"
    );
    cluster.wipe_wal(A).expect("wipe");
    up(&mut cluster, &[new]).await;
    load.also_on(&cluster, new);
    load.goes_on(&[new]).await;
    changes(&cluster, new, &format!("REMOVE {A}")).await;
    let last = add_learner(&mut cluster, new).await;
    load.goes_on_with(&mut cluster, new, last).await;
    load.goes_on(&[new, last]).await;
    load.ends(&cluster, &[new, last], None).await;
    stop(&mut cluster, &[new, last, T]).await;
}

/// the arbiter is lost for good. no client notices, and a new one takes its place. then its vote carries one master
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_the_arbiter_is_lost() {
    let mut cluster = dual("").await;
    let load = Load::ordered(&cluster, &MASTERS);
    load.goes_on(&MASTERS).await;
    let lost = load.rec.now_us();
    down(&mut cluster, &[T]);
    cluster.wipe_wal(T).expect("wipe");
    load.goes_on(&MASTERS).await;
    changes(&cluster, A, &format!("REMOVE {T}")).await;
    let new = add_arbiter(&mut cluster, B).await;
    changes(&cluster, A, &format!("PROMOTE {new}")).await;
    load.goes_on(&MASTERS).await;
    no_gap(&cluster, &load, lost);
    down(&mut cluster, &[B]);
    load.goes_on(&[A]).await;
    up(&mut cluster, &[B]).await;
    load.goes_on(&MASTERS).await;
    load.ends(&cluster, &MASTERS, None).await;
    stop(&mut cluster, &[A, B, new]).await;
}

/// a master and the arbiter are lost for good. the other master refuses, is recovered offline and goes on
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_a_master_and_the_arbiter_are_lost() {
    let mut cluster = dual("").await;
    // what the lost master answered with the vote of the arbiter alone can be lost, so all writes come through the other
    let load = Load::ordered(&cluster, &[A]);
    load.goes_on(&[A]).await;
    take(&mut cluster.client(A)).await.expect("a base file");
    down(&mut cluster, &[B, T]);
    refuses(&cluster, A).await;
    stops_alone(&mut cluster, A).await;
    begins_again(cluster, load).await;
}

/// two masters and an arbiter become three masters, and back, under load. the new arbiter comes when no log begins at
/// slot 0 any more. at the end the masters hear each other through it alone
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_to_three_and_back() {
    let mut cluster = dual("").await;
    let mut load = Load::on(&cluster, &MASTERS);
    let third = add_learner(&mut cluster, A).await;
    load.goes_on_with(&mut cluster, A, third).await;
    changes(&cluster, A, &format!("REMOVE {T}")).await;
    until_member(&cluster, A, T, &["state=retired "]).await;
    assert_eq!(stops(&mut cluster, T).await, Some(0));
    load.goes_on(&[A, B, third]).await;
    for node in [A, B, third] {
        master_begins_above(&cluster, node, 0).await;
    }
    let arbiter = add_arbiter(&mut cluster, A).await;
    changes(&cluster, A, &format!("PROMOTE {arbiter}")).await;
    changes(&cluster, third, &format!("REMOVE {third}")).await;
    until_member(&cluster, A, third, &["state=retired "]).await;
    assert_eq!(stops(&mut cluster, third).await, Some(0));
    cluster.client(A).isolate(B).await.expect("isolate");
    sleep(Duration::from_secs(2)).await;
    load.goes_on(&MASTERS).await;
    needs(&cluster, arbiter, &MASTERS).await;
    load.goes_on(&MASTERS).await;
    cluster.client(A).heal(None).await.expect("heal");
    assert_eq!(load.ends(&cluster, &MASTERS, Some(third)).await, 0);
    stop(&mut cluster, &[A, B, arbiter]).await;
}

/// the master that is left has heard how far the disk of the lost one was. so the arbiter gets over the gap, and the
/// two go on
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_missed_ring_the_master_left_knows_enough() {
    let (mut cluster, load) = missed_ring(false).await;
    load.goes_on(&[A]).await;
    up(&mut cluster, &[B]).await;
    over(cluster, load).await;
}

/// the lost master comes back with its log. the arbiter gets over the gap, and all serve
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_missed_ring_the_master_comes_back() {
    let (mut cluster, load) = missed_ring_closed().await;
    up(&mut cluster, &[B]).await;
    // the other one can still be loading, and then it shows no members
    let info = cluster.client(B).info().await.expect("RING INFO");
    let epoch = format!(" epoch={} ", info.0["epoch"]);
    until_member(&cluster, B, T, &[&epoch]).await;
    wait_word(&cluster, T, "ready").await;
    assert!(status(&cluster, T).await.contains("\"behind_base_s\":null"));
    load.goes_on(&MASTERS).await;
    down(&mut cluster, &[B]);
    load.goes_on(&[A]).await;
    up(&mut cluster, &[B]).await;
    over(cluster, load).await;
}

/// the log of the lost master is gone. the arbiter holds no write above the newest base file of the master that is
/// left, so that one has each answered write. it is recovered offline
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn d_missed_ring_the_master_is_recovered_alone() {
    let (mut cluster, load) = missed_ring_closed().await;
    cluster.wipe_wal(B).expect("wipe");
    for node in [A, T] {
        stops_alone(&mut cluster, node).await;
        let dir = cluster.dir().join(format!("node{node}"));
        let kept = cluster.dir().join(format!("kept{node}"));
        let copied = Command::new("cp").arg("-R").args([&dir, &kept]).status();
        assert!(copied.expect("cp").success());
        println!("{}", wal_info(&dir));
    }
    assert!(on_disk(&cluster, T, "cursor") < on_disk(&cluster, A, "cursor"));
    let log = cluster.dir().join(format!("node{T}"));
    let (none, text) = verifies(&newest(&cluster), Some(&log));
    assert!(none && text.contains("wal_writes: 0\n"), "{text}");
    begins_again(cluster, load).await;
}

/// no test: the time of a write on two masters and an arbiter, with the longer way to the arbiter, while a link is cut and
/// while a master is away, and what the log of the arbiter takes for one write then. the arbiter has no clients, so the
/// master delays the whole round trip
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn measure_latency() {
    const WRITERS: usize = 100;
    const WRITES: usize = 10_000;
    let mut cluster = start(ClusterOpts {
        arbiter: Some(T),
        debug_faults: true,
        fsync: "always",
        turn: Turn::Alone,
        ..ClusterOpts::default()
    })
    .await;
    if let Ok(load) = Command::new("uptime").output() {
        println!("{}", String::from_utf8_lossy(&load.stdout));
    }
    let far = Duration::from_millis(80);
    measured(&cluster, "no delay, both write", &MASTERS, None).await;
    for (from, to, ms) in [(A, B, 10), (B, A, 10), (A, T, 80), (B, T, 80)] {
        cluster.client(from).delay(to, ms).await.expect("delay");
    }
    sleep(Duration::from_secs(1)).await;
    measured(&cluster, "both write", &MASTERS, Some(far)).await;
    measured(&cluster, "one writes", &[A], Some(far)).await;
    cluster.client(A).isolate(B).await.expect("isolate");
    sleep(SLACK).await;
    measured(
        &cluster,
        "the masters apart, both write",
        &MASTERS,
        Some(far),
    )
    .await;
    measured(&cluster, "the masters apart, one writes", &[A], Some(far)).await;
    cluster.client(A).heal(None).await.expect("heal");
    sleep(SLACK).await;

    down(&mut cluster, &[B]);
    let (killed, mut slowest) = (Instant::now(), Duration::ZERO);
    let mut client = cluster.client(A);
    while killed.elapsed() < 2 * SLACK {
        let asked = Instant::now();
        let answer = client
            .query(redis::cmd("SET").arg("dual:kill").arg("v"))
            .await;
        assert_eq!(answer, Ok(Value::Okay));
        slowest = slowest.max(asked.elapsed());
    }
    println!("one master is killed: the slowest write of the other one took {slowest:?}");
    measured(&cluster, "one master away", &[A], Some(far)).await;
    for value in [100, 1000] {
        let from = arbiter_sizes(&cluster).await;
        // in each mode a connection waits until its last write is applied, so one alone writes once in a round trip
        let mut writers = JoinSet::new();
        for writer in 0..WRITERS {
            let mut client = cluster.client(A);
            writers.spawn(async move {
                for n in 0..WRITES / WRITERS {
                    let key = format!("dual:size:{value}:{writer}:{n}");
                    let mut set = redis::cmd("SET");
                    set.arg(key).arg(vec![b'x'; value]);
                    assert_eq!(client.query(&set).await, Ok(Value::Okay));
                }
            });
        }
        while let Some(written) = writers.join_next().await {
            written.expect("a writer");
        }
        // the arbiter counts its log at most once in a second
        sleep(SLACK).await;
        let to = arbiter_sizes(&cluster).await;
        println!("{WRITES} writes of {value} bytes on the arbiter:");
        for ((name, from), (_, to)) in from.into_iter().zip(to) {
            println!(
                "  {name} {from} to {to}, {:.1} for each",
                (to - from) / WRITES as f64
            );
        }
    }
    changes(&cluster, A, &format!("REMOVE {B}")).await;
    measured(&cluster, "one master is removed", &[A], Some(far)).await;
}

async fn measured(cluster: &Cluster, what: &str, nodes: &[usize], rtt: Option<Duration>) {
    let nodes: Vec<_> = nodes
        .iter()
        .map(|&node| (node, cluster.addr(node)))
        .collect();
    let report = latency::sample(&nodes, &Mode::ALL, 50, rtt).await;
    println!("{what}\n{}", report.expect("latency sampler"));
}

/// the bytes in memory and on the disk, and the first slot that is open
async fn arbiter_sizes(cluster: &Cluster) -> [(&'static str, f64); 3] {
    let mut sizes = [
        ("arbiter_retained_bytes", 0.0),
        ("wal_bytes", 0.0),
        ("cursor_slot", 0.0),
    ];
    for (name, value) in &mut sizes {
        *value = metric(cluster, T, name).await.expect(name);
    }
    sizes
}
