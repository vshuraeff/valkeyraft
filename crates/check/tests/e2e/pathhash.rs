//! decisions B7 end to end: path-hash writes from every node on shared keys leave equal backends
//! across expiry, MULTI and the crash of a node; they see an expired key as absent, abort a WATCH
//! on another node and obey ACL users.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use rand::{RngExt, SeedableRng, rngs::SmallRng};
use redis::{Cmd, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
    time::{sleep, timeout},
};
use valkeyraft_check::{
    check,
    client::{CallError, Client},
};

use super::{
    Cluster, ClusterOpts, MIN_OK_NODE, Mode, NODES, assert_converged, report, start, wait_evicted,
};

const WRITES: [&str; 4] = ["PHSET", "PHMSET", "PHDEL", "PHPATHDEL"];
const VICTIM: usize = 1;
/// the load before the crash and after the recovery lasts at least this long, more than the longest
/// deadline of a key, and longer until the counts are met
const LOAD: Duration = Duration::from_secs(2);
const LOAD_LIMIT: Duration = Duration::from_secs(60);
/// keys without a deadline, so that the final comparison has content; `t<n>` get deadlines
const PLAIN: [&str; 3] = ["p0", "p1", "p2"];

fn cmd(line: &str) -> Cmd {
    let mut words = line.split(' ');
    let mut cmd = redis::cmd(words.next().expect("a command name"));
    for word in words {
        cmd.arg(word);
    }
    cmd
}

async fn ask(client: &mut Client, line: &str) -> Value {
    client
        .query(&cmd(line))
        .await
        .unwrap_or_else(|e| panic!("{line}: {e}"))
}

async fn refused(client: &mut Client, line: &str) -> String {
    match client.query(&cmd(line)).await {
        Err(CallError::Failed(message)) => message,
        other => panic!("{line}: expected an error reply, got {other:?}"),
    }
}

fn random_write(rng: &mut SmallRng) -> (&'static str, String) {
    let key = format!(
        "{}{}",
        ["p", "t"][rng.random_range(0..2)],
        rng.random_range(0..3)
    );
    let mut path =
        || ["", "a", "a/b", "a/b/c", "ab", "d/0", "d/1", "d/2", "d/3"][rng.random_range(0..9)];
    let (p, q) = (path(), path());
    let (f, g) = (rng.random_range(0..5), rng.random_range(0..5));
    let v = rng.random_range(0..1000);
    match rng.random_range(0..20) {
        0..4 => (
            "PHSET",
            format!("PHSET {key} {p} FIELDS 2 f{f} {v} f{g} {v}"),
        ),
        4 => ("PHSET", format!("PHSET {key} {p} FNX FIELDS 1 f{f} {v}")),
        5 => ("PHSET", format!("PHSET {key} {p} FXX FIELDS 1 f{f} {v}")),
        6..10 => (
            "PHMSET",
            format!("PHMSET {key} {p} FIELDS 1 f{f} {v} {q} FIELDS 2 f{g} {v} x {v}"),
        ),
        10..13 => ("PHDEL", format!("PHDEL {key} {p} x f{f} f{g}")),
        13 | 14 => ("PHDEL", format!("PHDEL {key} {p}")),
        15 | 16 => ("PHPATHDEL", format!("PHPATHDEL {key} {p}")),
        17 => ("PHPATHDEL", format!("PHPATHDEL {key} d/ WITHSUBPATHS")),
        _ => (
            "PEXPIRE",
            format!("PEXPIRE t{} {}", v % 3, rng.random_range(20..1500)),
        ),
    }
}

/// one write that changed the stored value: when, on which node, which command
struct Effect {
    at: Instant,
    node: usize,
    name: &'static str,
}

/// writers on every node until it is stopped or its limit is reached, and what they changed so far
struct Load {
    effects: Mutex<Vec<Effect>>,
    stop: AtomicBool,
    /// no writer begins a call from here on, and no wait for the counts lasts longer
    limit: Instant,
}

impl Load {
    fn until(limit: Instant) -> Self {
        Self {
            effects: Mutex::default(),
            stop: AtomicBool::new(false),
            limit,
        }
    }

    /// whether a writer may begin a call. one that began before may end whenever it ends, and counts
    fn may_begin(&self) -> bool {
        !self.stop.load(Ordering::Relaxed) && Instant::now() < self.limit
    }

    /// whether every command has changed the data MIN_OK_NODE times, counting the effects that
    /// `counted` takes
    fn progress(&self, what: &str, counted: impl Fn(&Effect) -> bool) -> check::Verdict {
        let effects = self.effects.lock().unwrap();
        let counts = WRITES.map(|name| {
            let of_command = effects.iter().filter(|e| e.name == name);
            of_command.filter(|e| counted(e)).count()
        });
        if counts.iter().all(|&n| n >= MIN_OK_NODE) {
            println!("{what}: {WRITES:?} {counts:?}");
            return Ok(());
        }
        Err(vec![format!(
            "{what}: too little progress, {WRITES:?} {counts:?}"
        )])
    }

    /// waits for those counts, at most until the limit: the speed of the host decides how long that is,
    /// not whether the test passes
    async fn reach(
        &self,
        what: &str,
        writers: &[JoinHandle<()>],
        counted: impl Fn(&Effect) -> bool,
    ) -> check::Verdict {
        loop {
            // a writer ends by itself at the limit, and before it only with a panic. the look at the
            // writers comes first: in the other order a normal end between the two looks like a panic
            let ended = writers.iter().any(JoinHandle::is_finished);
            assert!(!ended || Instant::now() >= self.limit, "a writer failed");
            let verdict = self.progress(what, &counted);
            if verdict.is_ok() || Instant::now() >= self.limit {
                return verdict;
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// the end of the load, at least LOAD after the recovery. no writer begins a call after the limit, so a
    /// recovery with less than that before the limit has too little load, whatever the counts are.
    /// no fault follows the counts of the recovered node and of each node, so their waits are for samples
    /// alone: the writers are joined, and all that they changed is judged
    async fn end(&self, writers: Vec<JoinHandle<()>>, recovered: Instant) -> check::Verdict {
        let left = self.limit.saturating_duration_since(recovered);
        let whole = if left >= LOAD {
            Ok(())
        } else {
            Err(vec![format!(
                "recovered: {left:?} of load before the limit, not {LOAD:?}"
            )])
        };
        tokio::time::sleep_until((recovered + LOAD).into()).await;
        let mut parts = vec![("recovered".to_string(), VICTIM, Some(recovered))];
        parts.extend((0..NODES).map(|node| (format!("node {node}"), node, None)));
        let of = |node: usize, from: Option<Instant>| {
            move |e: &Effect| e.node == node && from.is_none_or(|from| e.at >= from)
        };
        for (what, node, from) in &parts {
            let _ = self.reach(what, &writers, of(*node, *from)).await;
        }
        self.stop.store(true, Ordering::Relaxed);
        for writer in writers {
            writer.await.expect("a writer");
        }
        let counts = parts
            .iter()
            .map(|(what, node, from)| self.progress(what, of(*node, *from)));
        check::all(std::iter::once(whole).chain(counts))
    }
}

/// `count` effects of every command on every node
fn made(count: usize, at: Instant) -> Vec<Effect> {
    let mut effects = Vec::new();
    for node in 0..NODES {
        for name in WRITES {
            effects.extend((0..count).map(|_| Effect { at, node, name }));
        }
    }
    effects
}

/// the counts are full in both cases
#[tokio::test]
async fn b7_the_load_after_a_recovery_has_its_whole_time() {
    for short in [Duration::ZERO, Duration::from_millis(1)] {
        let load = Load::until(Instant::now());
        let recovered = load.limit - LOAD + short;
        *load.effects.lock().unwrap() = made(MIN_OK_NODE, recovered);
        let verdict = load.end(Vec::new(), recovered).await;
        assert_eq!(verdict.is_ok(), short.is_zero(), "{verdict:?}");
    }
}

#[tokio::test]
async fn b7_the_last_counts_are_judged_when_the_writers_are_joined() {
    let recovered = Instant::now() - LOAD;
    // one effect is missing from one row: from "recovered", because the victim made it before it
    // recovered, or from a survivor, which did not make it at all
    for (short, row) in [(VICTIM, "recovered"), (0, "node 0")] {
        for late in [true, false] {
            let load = Arc::new(Load::until(Instant::now()));
            let mut effects = made(MIN_OK_NODE, recovered);
            let one = effects.iter().position(|e| e.node == short).unwrap();
            let name = effects[one].name;
            if short == VICTIM {
                effects[one].at = recovered - Duration::from_millis(1);
            } else {
                effects.remove(one);
            }
            *load.effects.lock().unwrap() = effects;
            // the missing effect is of a call that is in flight at the limit, or of none
            let writer = tokio::spawn({
                let load = load.clone();
                async move {
                    while !load.stop.load(Ordering::Relaxed) {
                        sleep(Duration::from_millis(1)).await;
                    }
                    if late {
                        load.effects.lock().unwrap().push(Effect {
                            at: recovered,
                            node: short,
                            name,
                        });
                    }
                }
            });
            let verdict = load.end(vec![writer], recovered).await;
            if late {
                assert_eq!(verdict, Ok(()), "{row}");
            } else {
                let errs = verdict.unwrap_err();
                assert_eq!(errs.len(), 1, "{errs:?}");
                assert!(errs[0].starts_with(row), "{errs:?}");
            }
        }
    }
}

/// a node that answers the handshake of a client at once and a call of writes only at `late`, as one
/// that changed the data. also how many such calls it got
async fn node_of_late_writes(late: Instant) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = listener.local_addr().unwrap().to_string();
    let calls = Arc::new(AtomicUsize::new(0));
    let got = calls.clone();
    tokio::spawn(async move {
        let (mut conn, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        while let Ok(n @ 1..) = conn.read(&mut request).await {
            let request = String::from_utf8_lossy(&request[..n]);
            let commands = request.matches('*').count();
            let reply = if request.contains("SETINFO") {
                "+OK\r\n".repeat(commands)
            } else {
                got.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep_until(late.into()).await;
                if request.contains("MULTI") {
                    let writes = commands - 2;
                    let queued = "+QUEUED\r\n".repeat(writes);
                    let done = ":1\r\n".repeat(writes);
                    format!("+OK\r\n{queued}*{writes}\r\n{done}")
                } else {
                    ":1\r\n".to_string()
                }
            };
            conn.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    (node, calls)
}

#[tokio::test]
async fn b7_a_writer_begins_no_call_after_the_limit() {
    let limit = Instant::now() + Duration::from_secs(1);
    let (node, calls) = node_of_late_writes(limit + Duration::from_millis(100)).await;
    let load = Arc::new(Load::until(limit));
    // one short of each command: a writer that went on would make up for it
    *load.effects.lock().unwrap() = made(MIN_OK_NODE - 1, Instant::now());
    let there = load.effects.lock().unwrap().len();
    let mut writer = tokio::spawn(write_randomly(Client::new(0, node), 0, load.clone()));
    // nobody stops it: it ends by itself, with the call that was in flight at the limit
    timeout(Duration::from_secs(10), &mut writer)
        .await
        .expect("the writer goes on after the limit")
        .expect("a writer");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(load.effects.lock().unwrap().len() > there, "it counts");
    // one call has at most three writes, so a command stays short
    let verdict = load.reach("node 0", &[writer], |e| e.node == 0).await;
    assert!(verdict.is_err(), "{verdict:?}");
}

#[tokio::test]
#[should_panic(expected = "a writer failed")]
async fn b7_a_writer_that_ends_before_the_limit_fails_the_wait() {
    let load = Load::until(Instant::now() + LOAD_LIMIT);
    let mut writer = tokio::spawn(async { panic!("a refused write") });
    assert!((&mut writer).await.is_err());
    let _ = load.reach("before the limit", &[writer], |_| true).await;
}

/// random path-hash writes, one in five calls a MULTI of three; every error reply is a failure of
/// the test, refusals of a node that is down or catching up apart
async fn write_randomly(mut client: Client, seed: u64, load: Arc<Load>) {
    let mut rng = SmallRng::seed_from_u64(seed);
    let node = client.node();
    while load.may_begin() {
        let multi = rng.random_ratio(1, 5);
        let writes: Vec<_> = (0..if multi { 3 } else { 1 })
            .map(|_| random_write(&mut rng))
            .collect();
        let reply = if multi {
            let mut pipe = redis::pipe();
            pipe.atomic();
            for (_, line) in &writes {
                pipe.add_command(cmd(line));
            }
            client.query_pipe(&pipe).await
        } else {
            client
                .query(&cmd(&writes[0].1))
                .await
                .map(|v| Value::Array(vec![v]))
        };
        match reply {
            Ok(Value::Array(replies)) => {
                assert_eq!(replies.len(), writes.len(), "{writes:?}: {replies:?}");
                for ((name, _), reply) in writes.iter().zip(replies) {
                    if matches!(reply, Value::Okay | Value::Int(1..)) {
                        load.effects.lock().unwrap().push(Effect {
                            at: Instant::now(),
                            node,
                            name,
                        });
                    }
                }
            }
            Ok(other) => panic!("{writes:?}: {other:?}"),
            Err(CallError::Failed(e)) if !e.starts_with("connect") && !e.starts_with("LOADING") => {
                panic!("node {node} refused {writes:?}: {e}")
            }
            Err(_) => sleep(Duration::from_millis(20)).await,
        }
    }
}

type Paths = BTreeMap<String, BTreeMap<String, String>>;

/// every path of `key` with its fields, as `client`'s node reads them
async fn content(client: &mut Client, key: &str) -> Paths {
    let mut scan = cmd("PHPATHSCAN");
    scan.arg(key).arg(0).arg("COUNT").arg(1000);
    let (cursor, paths): (String, Vec<String>) = client.query_as(&scan).await.expect("PHPATHSCAN");
    assert_eq!(cursor, "0");
    let mut out = Paths::new();
    for path in paths {
        let mut read = cmd("PHGETALL");
        read.arg(key).arg(&path);
        let fields = client.query_as(&read).await.expect("PHGETALL");
        out.insert(path, fields);
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b7_concurrent_writes_converge_across_a_crash() {
    let mut cluster = start(ClusterOpts::default()).await;
    let load = Arc::new(Load::until(Instant::now() + LOAD_LIMIT));
    let writers: Vec<_> = (0..2 * NODES)
        .map(|id| {
            let client = cluster.client(id % NODES).with_mode(Mode::ALL[id / 2]);
            tokio::spawn(write_randomly(client, id as u64, load.clone()))
        })
        .collect();
    // the run proves nothing unless every command changed the data on every node, before the
    // crash and on the recovered node after it
    sleep(LOAD).await;
    // a wait before a fault has to reach its counts, because the next one needs them
    let before = load.reach("before the crash", &writers, |_| true);
    report("progress", before.await);
    cluster.kill(VICTIM);
    cluster
        .restart_backend(VICTIM)
        .await
        .expect("restart nonpersistent backend");
    wait_evicted(&cluster, VICTIM).await;
    let evicted = Instant::now();
    let down = load.reach("while it was down", &writers, |e| e.at >= evicted);
    report("progress", down.await);
    cluster.restart(VICTIM).await.expect("replay with its WAL");
    let recovered = Instant::now();
    report("b7 progress", load.end(writers, recovered).await);

    assert_converged(&cluster).await;
    let mut contents = Vec::new();
    for node in 0..NODES {
        let mut client = cluster.client(node);
        let mut keys = Vec::new();
        for key in PLAIN {
            keys.push(content(&mut client, key).await);
        }
        contents.push(keys);
    }
    assert!(contents.iter().all(|c| c == &contents[0]), "{contents:?}");
    let values: BTreeSet<&String> = contents[0]
        .iter()
        .flat_map(|paths| paths.values().flat_map(BTreeMap::values))
        .collect();
    assert!(values.len() > 1, "nothing left to compare: {contents:?}");
}

/// a write that names a key past its deadline finds it absent on every node (the reap of the
/// declared key), and the key it creates has no deadline
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b7_writes_see_an_expired_key_as_absent() {
    let cluster = start(ClusterOpts {
        default_mode: Mode::Full,
        ..ClusterOpts::default()
    })
    .await;
    let mut first = cluster.client(0);
    let mut second = cluster.client(1);
    for key in ["e0", "e1", "e2", "e3"] {
        ask(&mut first, &format!("PHSET {key} p FIELDS 1 old 1")).await;
        assert_eq!(
            ask(&mut first, &format!("PEXPIRE {key} 300")).await,
            Value::Int(1)
        );
    }
    sleep(Duration::from_millis(600)).await;
    for (line, want) in [
        ("PHSET e0 p FNX FIELDS 1 old 2", Value::Okay),
        ("PHMSET e1 p FIELDS 1 new 2", Value::Okay),
        ("PHDEL e2 p old", Value::Int(0)),
        ("PHPATHDEL e3 p", Value::Int(0)),
    ] {
        assert_eq!(ask(&mut second, line).await, want, "{line}");
    }
    let mut third = cluster.client(2).with_resp3();
    assert_eq!(
        ask(&mut third, "PHSET e0 p FNX FIELDS 1 old 3").await,
        Value::Nil
    );
    for node in 0..NODES {
        let mut client = cluster.client(node);
        client.sync().await.expect("RING SYNC");
        for (key, want, deadline) in [
            ("e0", Some(("old", "2")), -1),
            ("e1", Some(("new", "2")), -1),
            ("e2", None, -2),
            ("e3", None, -2),
        ] {
            let want: Paths = want
                .map(|(f, v)| ("p".into(), [(f.into(), v.into())].into()))
                .into_iter()
                .collect();
            assert_eq!(
                content(&mut client, key).await,
                want,
                "{key} on node {node}"
            );
            assert_eq!(
                ask(&mut client, &format!("PEXPIRETIME {key}")).await,
                Value::Int(deadline),
                "{key} on node {node}"
            );
        }
    }
    assert_converged(&cluster).await;
    drop((first, second, third));
    b7_watch_is_aborted_by_a_write_on_another_node(&cluster).await;
}

async fn b7_watch_is_aborted_by_a_write_on_another_node(cluster: &Cluster) {
    let mut writer = cluster.client(0);
    let mut watcher = cluster.client(1);
    ask(
        &mut writer,
        "PHMSET w p FIELDS 1 f 0 q FIELDS 1 f 0 r FIELDS 1 f 0",
    )
    .await;
    for line in [
        "PHSET w p FIELDS 1 f 1",
        "PHMSET w p FIELDS 1 f 2",
        "PHDEL w q f",
        "PHPATHDEL w r",
        "PHSET other p FIELDS 1 f 1",
    ] {
        let aborts = line.split(' ').nth(1) == Some("w");
        assert_eq!(ask(&mut watcher, "WATCH w").await, Value::Okay);
        assert_ne!(ask(&mut writer, line).await, Value::Int(0), "{line}");
        ask(&mut watcher, "MULTI").await;
        ask(&mut watcher, "PHSET w p FIELDS 1 f watcher").await;
        let want = if aborts {
            Value::Nil
        } else {
            Value::Array(vec![Value::Okay])
        };
        assert_eq!(ask(&mut watcher, "EXEC").await, want, "{line}");
        let stored: Vec<String> = writer.query_as(&cmd("PHGET w p f")).await.expect("PHGET");
        assert_eq!(stored[0] == "watcher", !aborts, "{line}: {stored:?}");
    }
    assert_converged(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b7_acl_users_are_restricted() {
    let cluster = start(ClusterOpts::default()).await;
    let mut admin = cluster.client(0);
    for user in [
        "writer on >fixture-ph-writer ~ph:* +phset +phpathdel",
        "reader on >fixture-ph-reader %R~ph:* +@pathhash",
    ] {
        assert_eq!(
            ask(&mut admin, &format!("ACL SETUSER {user}")).await,
            Value::Okay
        );
    }
    let no_key = "NOPERM No permissions to access a key";
    for node in 1..NODES {
        cluster.client(node).sync().await.expect("RING SYNC");
        let user = |name: &str| {
            Client::new(node, cluster.addr(node)).with_auth(name, format!("fixture-ph-{name}"))
        };
        let mut writer = user("writer");
        let set = format!("PHSET ph:{node} p FIELDS 1 f v");
        assert_eq!(ask(&mut writer, &set).await, Value::Okay);
        assert_eq!(refused(&mut writer, "PHSET x p FIELDS 1 f v").await, no_key);
        assert_eq!(refused(&mut writer, "PHPATHDEL x p").await, no_key);
        for (line, name) in [
            ("PHMSET ph:1 p FIELDS 1 f v", "phmset"),
            ("PHDEL ph:1 p", "phdel"),
        ] {
            assert_eq!(
                refused(&mut writer, line).await,
                format!("NOPERM User writer has no permissions to run the '{name}' command")
            );
        }
        let mut reader = user("reader");
        for line in [
            "PHSET ph:1 p FIELDS 1 f v",
            "PHMSET ph:1 p FIELDS 1 f v",
            "PHDEL ph:1 p",
            "PHPATHDEL ph:1 p",
        ] {
            assert_eq!(refused(&mut reader, line).await, no_key, "{line}");
        }
        reader.sync().await.expect("RING SYNC");
        let stored: Vec<String> = reader
            .query_as(&cmd(&format!("PHGET ph:{node} p f")))
            .await
            .expect("PHGET");
        assert_eq!(stored, ["v"]);
    }
}
