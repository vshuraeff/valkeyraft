//! integration tests against a real valkey 9.2.2 container.
//! run: VR_VALKEY_TEST=1 cargo test -p valkeyraft-backend -- --ignored
//! ordinary tests lease kept backends; tests of container settings use private containers.

use std::{
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::{JoinHandle, JoinSet},
};
use valkeyraft_backend::{
    Applier, ApplyItem, ApplyOutcome, AuthCheck, Error, FlaggedReader, Mark, PROFILE_MATH, Pinned,
    ReadPool, ScriptRejection, Step, loading_process, published_marker,
};
use valkeyraft_proto::{
    APPLY_RECEIPTS_KEY, Boundary, Entry, EntryId, EntryKind, MARKER_KEY, Mode, Slot, Value,
};
use valkeyraft_resp::{encode, frame_len, parse_request, split_array};
use valkeyraft_testbed::{ENV_FILE, Kept, Private, profile};

/// the store's count of healthy batches, fed with what the applier reports
#[path = "../../server/src/store/batch.rs"]
#[allow(dead_code)]
mod batching;

mod feed;
mod reaps;
#[path = "script/codes.rs"]
mod script_codes;
#[path = "script/deadlines.rs"]
mod script_deadlines;
#[path = "script/fuzz.rs"]
mod script_fuzz;
mod socket;
mod spop;
mod take;

use socket::dial;

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn container_name() -> String {
    format!(
        "vr-test-backendfix-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// an applier that flushed its backend
async fn rebuilt(addr: &str) -> Applier {
    let (mut applier, _) = Applier::inspect(addr, true).await.unwrap();
    applier.rebuild_backend().await.unwrap();
    applier
}

struct Backend {
    _lease: Result<Kept, Private>,
    addr: String,
}

/// the run id of the process at the address
async fn process(addr: &str) -> String {
    Pinned::connect(addr).await.unwrap().run_id().to_string()
}

fn backend() -> Backend {
    if let Some((private, addr)) = socket::backend() {
        let _lease = Err(private);
        return Backend { _lease, addr };
    }
    let lease = valkeyraft_testbed::lease().expect("lease a backend");
    let addr = lease.addr();
    Backend {
        _lease: Ok(lease),
        addr,
    }
}

fn create_private(name: &str, import_mode: bool, options: &[&str]) -> Result<Private, String> {
    let flags = if import_mode {
        profile().map_err(|e| format!("{e:#}"))?.flags
    } else {
        [
            "--protected-mode",
            "no",
            "--save",
            "",
            "--appendonly",
            "no",
            "--maxmemory",
            "0",
        ]
        .map(String::from)
        .to_vec()
    };
    let mut docker = vec!["-p", "127.0.0.1::6379"];
    docker.extend(options);
    Private::create(name, &docker, &flags).map_err(|e| format!("{e:#}"))
}

fn start_private(import_mode: bool, options: &[&str]) -> Private {
    create_private(&container_name(), import_mode, options)
        .expect("docker create")
        .start_created()
        .expect("docker start")
}

/// docker creates the container before it finds the port taken
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
fn a_container_that_cannot_start_is_removed() {
    let holder = start_private(true, &["--env-file", ENV_FILE]);
    let taken = format!("{}:6379", holder.addr());
    let blocked = create_private(
        &container_name(),
        true,
        &["--env-file", ENV_FILE, "-p", &taken],
    )
    .expect("create a container with the same port");
    let id = blocked.id().to_owned();
    assert!(
        blocked.start_created().is_err(),
        "started although its port was taken"
    );
    let left = Command::new("docker")
        .args(["ps", "-aq", "--filter", &format!("id={id}")])
        .output()
        .expect("docker ps");
    assert!(left.status.success());
    assert_eq!(String::from_utf8_lossy(&left.stdout), "");
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
fn a_container_with_a_conflicting_name_is_left_running() {
    let name = container_name();
    let env = ["--env-file", ENV_FILE];
    let occupant = create_private(&name, true, &env)
        .expect("create the occupant")
        .start_created()
        .expect("start the occupant");

    let error = create_private(&name, true, &env)
        .err()
        .expect("created a second container with the same name");
    assert!(error.contains("already in use"), "{error}");
    let current = Command::new("docker")
        .args(["inspect", "--format", "{{.Id}} {{.State.Running}}", &name])
        .output()
        .expect("docker inspect");
    assert!(current.status.success());
    assert_eq!(
        String::from_utf8_lossy(&current.stdout).trim(),
        format!("{} true", occupant.id()),
    );
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn argv(a: &[&str]) -> Vec<Bytes> {
    a.iter()
        .map(|s| Bytes::copy_from_slice(s.as_bytes()))
        .collect()
}

fn entry(kind: EntryKind, seq: u64, ts_ms: u64, db: u8, keys: &[&str], cmds: &[&[&str]]) -> Value {
    Value::Entry(
        Entry {
            id: EntryId {
                origin: 0,
                incarnation: 1,
                seq,
            },
            ts_ms,
            seed: 0,
            db,
            kind,
            mode: Mode::Quorum,
            keys: keys
                .iter()
                .map(|k| Bytes::copy_from_slice(k.as_bytes()))
                .collect(),
            cmds: cmds.iter().map(|c| argv(c)).collect(),
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        }
        .into(),
    )
}

/// adds the boundaries proposal::prepare derives for a transaction: (backend command, its keys)
fn bounded(mut value: Value, boundaries: &[(u32, &[&str])]) -> Value {
    if let Value::Entry(e) = &mut value {
        e.boundaries = boundaries
            .iter()
            .map(|(at, keys)| Boundary {
                at: *at,
                keys: argv(keys),
            })
            .collect();
    }
    value
}

fn items(values: &[(Slot, Value, bool)]) -> Vec<ApplyItem<'_>> {
    values
        .iter()
        .map(|(slot, value, resp3)| ApplyItem {
            slot: *slot,
            value,
            reply_resp3: Some(*resp3),
            watch_aborted: false,
            mark: None,
        })
        .collect()
}

fn replies(out: &ApplyOutcome) -> Vec<String> {
    match out {
        ApplyOutcome::Applied { replies, .. } => replies
            .iter()
            .map(|r| String::from_utf8_lossy(r).into_owned())
            .collect(),
        ApplyOutcome::Skipped { slot } => panic!("slot {slot} skipped"),
        ApplyOutcome::ScriptRejected { slot, reason, .. } => {
            panic!("script at slot {slot} rejected: {reason:?}")
        }
    }
}

/// (slot, applied) per outcome
fn slots(out: &[ApplyOutcome]) -> Vec<(Slot, bool)> {
    out.iter()
        .map(|o| match o {
            ApplyOutcome::Applied { slot, .. } => (*slot, true),
            ApplyOutcome::Skipped { slot } => (*slot, false),
            ApplyOutcome::ScriptRejected { slot, reason, .. } => {
                panic!("script at slot {slot} rejected: {reason:?}")
            }
        })
        .collect()
}

fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn replyless_window_matches_captured_mixes_and_replay() {
    const N: u64 = 512;
    const CHUNK: usize = 64;
    let c = backend();
    let t0 = now_ms();
    let deadline = (t0 + 600_000).to_string();
    let mut control = dial(&c.addr).await.unwrap();
    let mut push = vec!["RPUSH", "l"];
    push.extend(std::iter::repeat_n("x", N as usize));
    let seed = entry(
        EntryKind::Txn,
        0,
        t0,
        0,
        &["l", "other"],
        &[&push, &["SET", "other", "x"]],
    );
    let names: Vec<_> = (0..N / 2).map(|i| format!("k{i}")).collect();
    let keys: Vec<_> = names.iter().map(String::as_str).collect();
    let preload: Vec<_> = ["MSET"]
        .into_iter()
        .chain(keys.iter().flat_map(|&key| [key, "x"]))
        .collect();
    let seed_db = entry(EntryKind::Cmd, 0, t0, 1, &keys, &[&preload]);
    let seed_set = entry(
        EntryKind::Cmd,
        0,
        t0,
        0,
        &["s"],
        &[&[
            "SADD", "s", "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o",
            "p",
        ]],
    );

    for mix in [
        "INCR",
        "LPOP",
        "GETDEL",
        "SPOP",
        "RPUSH/LPOP",
        "LPUSH/RPOP",
        "LPOP/receiver",
        "SET/GETDEL",
        "RPUSH/LPOP/two databases",
        "replay",
        "LMOVE",
        "LMOVE/receiver",
        "GETEX",
        "SET/conditional GET",
        "SET PX/GETDEL",
        "ZADD/ZPOPMIN",
        "HSET/LPOP",
        "INCR/LPOP",
        "DEL/LPOP",
        "SADD/LPOP",
        "SET/EXPIRE/GETDEL",
        "LPOP/GET/receiver",
        "LPOP/INCR/receiver",
        "LPOP/SETRANGE/receiver",
        "LMOVE/INCR",
        "LMOVE/LPOP",
        "ordinary mixed",
    ] {
        let mut rng = 22374u32;
        let values: Vec<_> = (1..=N)
            .map(|slot| {
                let even = slot.is_multiple_of(2);
                let key = keys[((slot - 1) / 2) as usize];
                let alternate_db = (((slot - 1) / 2) % 2) as u8;
                let (db, cmd): (u8, &[&str]) = match (mix, even) {
                    ("INCR", _) => (0, &["INCR", "counter"]),
                    ("LMOVE" | "LMOVE/receiver", _) => (0, &["LMOVE", "l", "l", "LEFT", "RIGHT"]),
                    ("GETDEL", _) => (1, &["GETDEL", key]),
                    ("SPOP", _) => (0, &["SPOP", "s"]),
                    ("LPUSH/RPOP", false) => (0, &["LPUSH", "l", "x"]),
                    ("LPUSH/RPOP", true) => (0, &["RPOP", "l"]),
                    ("GETEX", _) => (1, &["GETEX", key, "PERSIST"]),
                    ("SET/conditional GET", _) => (1, &["SET", key, "x", "NX", "GET"]),
                    ("RPUSH/LPOP" | "replay", false) => (0, &["RPUSH", "l", "x"]),
                    ("RPUSH/LPOP/two databases", false) => (alternate_db, &["RPUSH", "l", "x"]),
                    ("RPUSH/LPOP/two databases", true) => (alternate_db, &["LPOP", "l"]),
                    ("SET/GETDEL", false) => (0, &["SET", key, "x"]),
                    ("SET/GETDEL", true) => (1, &["GETDEL", key]),
                    ("SET PX/GETDEL", false) => (0, &["SET", key, "x", "PXAT", &deadline]),
                    ("SET PX/GETDEL", true) => (0, &["GETDEL", key]),
                    ("ZADD/ZPOPMIN", false) => (0, &["ZADD", "z", "1", "x"]),
                    ("ZADD/ZPOPMIN", true) => (0, &["ZPOPMIN", "z"]),
                    ("HSET/LPOP", false) => (0, &["HSET", "hash", "field", "x"]),
                    ("INCR/LPOP", false) => (0, &["INCR", "counter"]),
                    ("DEL/LPOP", false) => (0, &["DEL", "other"]),
                    ("SADD/LPOP", false) => (0, &["SADD", "set", "x"]),
                    ("SET/EXPIRE/GETDEL", _) => (
                        0,
                        match (slot - 1) % 3 {
                            0 => &["SET", "k", "x"][..],
                            1 => &["PEXPIREAT", "k", &deadline][..],
                            _ => &["GETDEL", "k"][..],
                        },
                    ),
                    ("LPOP/GET/receiver", true) => (0, &["GET", "other"]),
                    ("LPOP/INCR/receiver", true) => (0, &["INCR", "counter"]),
                    ("LPOP/SETRANGE/receiver", true) if slot.is_multiple_of(20) => {
                        (0, &["SETRANGE", "other", "5", "x"])
                    }
                    ("LMOVE/INCR" | "LMOVE/LPOP", false) => {
                        (0, &["LMOVE", "l", "l", "LEFT", "RIGHT"])
                    }
                    ("LMOVE/INCR", true) => (0, &["INCR", "counter"]),
                    ("ordinary mixed", _) => {
                        rng ^= rng << 13;
                        rng ^= rng >> 17;
                        rng ^= rng << 5;
                        (
                            0,
                            match rng % 19 {
                                0 => &["HSET", "hash", "field", "x"][..],
                                1 => &["SET", key, "x", "PXAT", &deadline][..],
                                2 => &["GETDEL", key][..],
                                3 => &["ZADD", "z", "1", "x"][..],
                                4 => &["RPUSH", "l", "x"][..],
                                5 => &["LPOP", "l"][..],
                                6 => &["LPUSH", "l", "x"][..],
                                7 => &["RPOP", "l"][..],
                                8 => &["ZPOPMIN", "z"][..],
                                9 => &["PEXPIREAT", key, &deadline][..],
                                10 => &["SADD", "s", "x"][..],
                                11 => &["DEL", "other"][..],
                                12 => &["HINCRBY", "counts", "field", "1"][..],
                                13 => &["HDEL", "hash", "field"][..],
                                14 => &["SREM", "s", "x"][..],
                                15 => &["LTRIM", "l", "0", "-1"][..],
                                16 => &["APPEND", "log", "x"][..],
                                17 => &["GET", "log"][..],
                                _ => &["INCR", "counter"][..],
                            },
                        )
                    }
                    _ => (0, &["LPOP", "l"]),
                };
                let mut value = entry(EntryKind::Cmd, slot, t0 + slot, db, &[cmd[1]], &[cmd]);
                if mix == "SPOP"
                    && let Value::Entry(entry) = &mut value
                {
                    entry.cmds = valkeyraft_cmd::normalize(&entry.cmds[0], entry.ts_ms, slot, db)
                        .unwrap()
                        .cmds;
                }
                value
            })
            .collect();
        let mut observations = [None, None];
        let order = if std::env::var_os("VR_CAPTURE_SECOND").is_some() {
            [false, true]
        } else {
            [true, false]
        };
        for captured in order {
            let mut applier = rebuilt(&c.addr).await;
            if let Some(seed) = match mix {
                "LPOP"
                | "LPOP/receiver"
                | "RPUSH/LPOP"
                | "LPUSH/RPOP"
                | "LMOVE"
                | "LMOVE/receiver"
                | "HSET/LPOP"
                | "INCR/LPOP"
                | "DEL/LPOP"
                | "SADD/LPOP"
                | "LPOP/GET/receiver"
                | "LPOP/INCR/receiver"
                | "LPOP/SETRANGE/receiver"
                | "LMOVE/INCR"
                | "LMOVE/LPOP" => Some(&seed),
                "GETDEL" | "SET/GETDEL" | "GETEX" | "SET/conditional GET" => Some(&seed_db),
                "SPOP" => Some(&seed_set),
                _ => None,
            } {
                applier
                    .apply_batch(&[ApplyItem {
                        slot: 0,
                        value: seed,
                        reply_resp3: None,
                        watch_aborted: false,
                        mark: None,
                    }])
                    .await
                    .unwrap();
            }
            let mut elapsed = Duration::ZERO;
            for (batch, values) in values.chunks(CHUNK).enumerate() {
                // measure a bounded burst without running a sustained load
                tokio::time::sleep(Duration::from_millis(25)).await;
                let items: Vec<_> = values
                    .iter()
                    .enumerate()
                    .map(|(i, value)| {
                        let slot = (batch * CHUNK + i + 1) as Slot;
                        ApplyItem {
                            slot,
                            value,
                            reply_resp3: (captured
                                || (mix.ends_with("/receiver")
                                    && slot.is_multiple_of(2)
                                    && (mix != "LPOP/SETRANGE/receiver"
                                        || !slot.is_multiple_of(20)))
                                || (mix == "ordinary mixed" && slot.is_multiple_of(3))
                                || (mix == "RPUSH/LPOP/two databases" && slot % 5 < 2))
                                .then_some(false),
                            watch_aborted: false,
                            mark: None,
                        }
                    })
                    .collect();
                let begin = std::time::Instant::now();
                let got = applier.apply_batch(&items).await.unwrap();
                if batch != 0 {
                    elapsed += begin.elapsed();
                }
                assert_eq!(got.len(), items.len());
                for (outcome, item) in got.iter().zip(&items) {
                    assert!(
                        matches!(outcome, ApplyOutcome::Applied { slot, replies, .. }
                        if *slot == item.slot && replies.len() == usize::from(item.reply_resp3.is_some()))
                    );
                }
            }
            assert_eq!(applier.marker(), Some((N, t0 + N)));
            let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;
            assert_eq!(digest.first(), Some(&b'+'));
            let rate = (N - CHUNK as u64) as f64 / elapsed.as_secs_f64();
            observations[usize::from(captured)] = Some((digest, rate));
        }
        let [
            Some((mixed_digest, rate)),
            Some((captured_digest, baseline)),
        ] = observations
        else {
            panic!("each mode must be measured");
        };
        assert_eq!(mixed_digest, captured_digest);
        println!(
            "{mix}: captured {baseline:.0}/s, mixed {rate:.0}/s, ratio {:.3}",
            rate / baseline
        );
    }

    let mut applier = rebuilt(&c.addr).await;
    let setup = [
        entry(
            EntryKind::Cmd,
            0,
            t0,
            0,
            &["z"],
            &[&["ZADD", "z", "1", "a", "2", "b"]],
        ),
        entry(EntryKind::Cmd, 1, t0, 0, &["a"], &[&["SET", "a", "old"]]),
        entry(EntryKind::Cmd, 2, t0, 0, &["b"], &[&["SET", "b", "old"]]),
    ];
    let consuming = [
        entry(EntryKind::Cmd, 3, t0, 0, &["z"], &[&["ZPOPMIN", "z"]]),
        entry(EntryKind::Cmd, 4, t0, 0, &["z"], &[&["ZPOPMAX", "z"]]),
        entry(EntryKind::Cmd, 5, t0, 0, &["a"], &[&["GETSET", "a", "new"]]),
        entry(
            EntryKind::Cmd,
            6,
            t0,
            0,
            &["b"],
            &[&["SET", "b", "new", "GET"]],
        ),
    ];
    for (start, values) in [(0, setup.as_slice()), (3, consuming.as_slice())] {
        let items: Vec<_> = values
            .iter()
            .enumerate()
            .map(|(i, value)| ApplyItem {
                slot: start + i as Slot,
                value,
                reply_resp3: None,
                watch_aborted: false,
                mark: None,
            })
            .collect();
        let outcomes = applier.apply_batch(&items).await.unwrap();
        assert_eq!(outcomes.len(), items.len());
        assert!(outcomes.iter().all(
            |outcome| matches!(outcome, ApplyOutcome::Applied { replies, .. } if replies.is_empty())
        ));
    }
    assert_eq!(&command(&mut control, &["ZCARD", "z"]).await[..], b":0\r\n");
    for key in ["a", "b"] {
        assert_eq!(
            &command(&mut control, &["GET", key]).await[..],
            b"$3\r\nnew\r\n"
        );
    }
}

#[tokio::test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
async fn late_script_record_miss_rejects_a_mixed_entry_before_effects() {
    use valkeyraft_proto::script::{Call, Source};

    let c = backend();
    let mut applier = rebuilt(&c.addr).await;
    let mut value = entry(
        EntryKind::Txn,
        1,
        now_ms(),
        2,
        &["s2:ordinary"],
        &[&["SET", "s2:ordinary", "queued"]],
    );
    let Value::Entry(e) = &mut value else {
        panic!("expected scripted transaction");
    };
    let identity = Bytes::from("3".repeat(64));
    e.cmds.push(
        Call {
            id: &identity,
            source: Source::Eval,
            read_only: false,
            seed: 1,
            numkeys: 0,
            input: &[],
        }
        .operation(),
    );
    let mark = Mark {
        channel: Bytes::from_static(b"s2:mark"),
        message: Bytes::from_static(b"s2:attempt"),
    };
    let result = applier
        .apply_script(
            ApplyItem {
                slot: 0,
                value: &value,
                reply_resp3: Some(false),
                watch_aborted: false,
                mark: Some(&mark),
            },
            || panic!("provisional EVAL retry must leave the mark unclaimed"),
            async || panic!("provisional EVAL retry must leave tracking untouched"),
        )
        .await
        .unwrap();
    assert!(matches!(
        result.as_slice(),
        [ApplyOutcome::ScriptRejected {
            slot: 0,
            reason: ScriptRejection::RetryEval,
            marked: 0,
        }]
    ));
    assert!(applier.script_rejected(0).await.unwrap());
    assert_eq!(applier.marker().map(|(slot, _)| slot), Some(0));
    let reads = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(
        &reads
            .exec(2, false, &argv(&["GET", "s2:ordinary"]))
            .await
            .unwrap()[..],
        b"$-1\r\n",
    );
}

/// an entry on `slot` appending the slot number to list "log"; `faulty` adds a wrong-arity GET,
/// so the transaction is refused at queue time and EXEC returns EXECABORT
fn logged(slot: Slot, t0: u64, faulty: bool) -> (Slot, Value, bool) {
    let s = slot.to_string();
    let push = ["RPUSH", "log", &s];
    let mut cmds: Vec<&[&str]> = vec![&push];
    if faulty {
        cmds.push(&["GET"]);
    }
    (
        slot,
        entry(EntryKind::Cmd, slot, t0 + slot, 0, &["log"], &cmds),
        false,
    )
}

async fn get(pool: &ReadPool, db: u8, cmd: &[&str]) -> String {
    String::from_utf8_lossy(&pool.exec(db, false, &argv(cmd)).await.unwrap()).into_owned()
}

async fn next_frame(stream: &mut TcpStream, buf: &mut BytesMut) -> Bytes {
    loop {
        if let Some(n) = frame_len(buf).unwrap() {
            return buf.split_to(n).freeze();
        }
        assert_ne!(stream.read_buf(buf).await.unwrap(), 0);
    }
}

async fn command(stream: &mut TcpStream, args: &[impl AsRef<[u8]>]) -> Bytes {
    let mut buf = BytesMut::new();
    encode::command(&mut buf, args);
    stream.write_all(&buf).await.unwrap();
    next_frame(stream, &mut BytesMut::new()).await
}

/// what a relay does when the applier sends it a request
#[derive(Clone, Copy)]
enum Meet {
    Pass,
    /// closes the connection once valkey has executed all before this request, or this one too
    Cut {
        after: bool,
    },
    /// keeps the request, and the connection open, until `go`
    Hold,
    /// passes on what the applier sends from here for as long as it goes on without an answer, then
    /// closes the connection. it gets no reply any more, but an error if this request is refused, which
    /// does not reach valkey then
    Mute {
        refuse: bool,
    },
}

type Watcher = Box<dyn FnMut(&[Bytes]) -> Meet + Send>;

/// stands between an applier and its backend. an exchange is a request that follows a reply: `data`
/// counts those of the apply connection, which is the first one, `all` those of the observer too
#[derive(Default)]
struct Relay {
    data: AtomicUsize,
    all: AtomicUsize,
    replied: AtomicBool,
    held: Notify,
    go: Notify,
}

impl Relay {
    /// `watcher` sees the requests of the apply connection. the task ends when it cuts
    async fn start(
        target: &str,
        mut watcher: Option<Watcher>,
    ) -> (String, Arc<Relay>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let relay = Arc::new(Relay::default());
        relay.replied.store(true, Ordering::SeqCst);
        let (shared, target) = (relay.clone(), target.to_owned());
        let task = tokio::spawn(async move {
            let mut conns = JoinSet::new();
            let mut data = true;
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let server = dial(&target).await.unwrap();
                        let client = accepted.unwrap().0;
                        conns.spawn(shared.clone().pump(client, server, data, watcher.take()));
                        data = false;
                    }
                    Some(cut) = conns.join_next() => if cut.unwrap() { return },
                }
            }
        });
        (socket::front(addr), relay, task)
    }

    async fn pump(
        self: Arc<Self>,
        mut client: TcpStream,
        mut server: TcpStream,
        data: bool,
        mut watcher: Option<Watcher>,
    ) -> bool {
        client.set_nodelay(true).unwrap();
        server.set_nodelay(true).unwrap();
        let mut replied = true;
        let (mut requests, mut replies) = (BytesMut::new(), BytesMut::new());
        loop {
            requests.reserve(1 << 20);
            replies.reserve(1 << 20);
            tokio::select! {
                read = client.read_buf(&mut requests) => {
                    if read.unwrap_or(0) == 0 {
                        return false;
                    }
                    if std::mem::replace(&mut replied, false) && data {
                        self.data.fetch_add(1, Ordering::SeqCst);
                    }
                    if self.replied.swap(false, Ordering::SeqCst) {
                        self.all.fetch_add(1, Ordering::SeqCst);
                    }
                    let Some(watcher) = &mut watcher else {
                        server.write_all_buf(&mut requests).await.unwrap();
                        continue;
                    };
                    while let Some((argv, used)) = parse_request(&requests).unwrap() {
                        let request = requests.split_to(used);
                        match watcher(&argv) {
                            Meet::Pass => server.write_all(&request).await.unwrap(),
                            Meet::Cut { after } => {
                                if after {
                                    server.write_all(&request).await.unwrap();
                                }
                                // valkey reads to the end, so all that was sent has run after this
                                server.shutdown().await.unwrap();
                                while server.read_buf(&mut replies).await.unwrap() != 0 {}
                                return true;
                            }
                            Meet::Hold => {
                                self.held.notify_one();
                                self.go.notified().await;
                                // the backend may have closed the connection by now
                                let _ = server.write_all(&request).await;
                            }
                            Meet::Mute { refuse } => {
                                if refuse {
                                    client.write_all(b"-MISCONF refused\r\n").await.unwrap();
                                } else {
                                    server.write_all(&request).await.unwrap();
                                }
                                let quiet = Duration::from_millis(200);
                                loop {
                                    server.write_all_buf(&mut requests).await.unwrap();
                                    let more = client.read_buf(&mut requests);
                                    if !matches!(tokio::time::timeout(quiet, more).await, Ok(Ok(1..))) {
                                        break;
                                    }
                                }
                                server.shutdown().await.unwrap();
                                while server.read_buf(&mut replies).await.unwrap() != 0 {}
                                return true;
                            }
                        }
                    }
                }
                read = server.read_buf(&mut replies) => {
                    if read.unwrap_or(0) == 0 {
                        return false;
                    }
                    replied = true;
                    self.replied.store(true, Ordering::SeqCst);
                    if client.write_all_buf(&mut replies).await.is_err() {
                        return false;
                    }
                }
            }
        }
    }
}

/// the script that makes the marker pending and opens the receipts of a window
fn prepares(argv: &[Bytes]) -> bool {
    argv[0] == "EVAL" && argv[2] == "2" && argv[3] == MARKER_KEY && argv[4] == APPLY_RECEIPTS_KEY
}

/// the script that removes them and publishes the marker
fn publishes(argv: &[Bytes]) -> bool {
    argv[0] == "EVAL" && argv[2] == "3" && argv[3] == APPLY_RECEIPTS_KEY && argv[4] == MARKER_KEY
}

/// slot 0 fills a list and a string; five entries follow that a node without their receivers applies
/// in one silent window, and whose order and number show in the list
fn silent_log(t0: u64) -> Vec<Value> {
    let mut log = vec![entry(
        EntryKind::Txn,
        0,
        t0,
        0,
        &["l", "s"],
        &[&["RPUSH", "l", "a", "b", "c", "d"], &["SET", "s", "v"]],
    )];
    log.extend((1..=5).map(|slot| {
        let cmd: &[&str] = match slot {
            3 => &["GETEX", "s", "PERSIST"],
            _ => &["LMOVE", "l", "l", "LEFT", "RIGHT"],
        };
        entry(EntryKind::Cmd, slot, t0 + slot, 0, &[cmd[1]], &[cmd])
    }));
    log
}

/// the entries as a node without their receivers applies them, the first one on slot `from`
fn unreceived(values: &[Value], from: Slot) -> Vec<ApplyItem<'_>> {
    values
        .iter()
        .zip(from..)
        .map(|(value, slot)| ApplyItem {
            slot,
            value,
            reply_resp3: None,
            watch_aborted: false,
            mark: None,
        })
        .collect()
}

/// a connection to the state database
async fn state_db(addr: &str) -> TcpStream {
    let mut control = dial(addr).await.unwrap();
    assert_eq!(command(&mut control, &["SELECT", "16"]).await, "+OK\r\n");
    control
}

/// the published marker as stored, and the number of receipt fields
async fn receipts(control: &mut TcpStream) -> (String, i64) {
    let marker = command(control, &["GET", MARKER_KEY]).await;
    let fields = command(control, &["HLEN", APPLY_RECEIPTS_KEY]).await;
    let fields = std::str::from_utf8(&fields[1..fields.len() - 2]).unwrap();
    (
        String::from_utf8_lossy(&marker).into_owned(),
        fields.parse().unwrap(),
    )
}

/// the client id of the applier
async fn applier_id(control: &mut TcpStream) -> u64 {
    let list = command(control, &["CLIENT", "LIST"]).await;
    let list = String::from_utf8_lossy(&list).into_owned();
    let line = list
        .lines()
        .find(|line| line.contains(" name=valkeyraft-applier "))
        .unwrap();
    let id = line.split(' ').find_map(|word| word.strip_prefix("id="));
    id.unwrap().parse().unwrap()
}

/// receipts exist only beside a pending marker, wherever the applier or the backend stops, and the
/// rebuild that a pending marker asks for removes them (A9). a restarted backend counts its client ids
/// from the start again, so a new attempt can have the name of an old one there, but only after the flush
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn receipts_of_a_lost_window_live_only_until_the_rebuild() {
    let mut c = start_private(true, &["--env-file", ENV_FILE]);
    let t0 = now_ms();
    let log = silent_log(t0);
    let mut captured = unreceived(&log, 0);
    for item in &mut captured {
        item.reply_resp3 = Some(false);
    }
    rebuilt(c.addr())
        .await
        .apply_batch(&captured)
        .await
        .unwrap();
    let mut control = state_db(c.addr()).await;
    let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;

    let cut = |stop: fn(&[Bytes]) -> bool, nth, after| {
        let mut seen = 0;
        Box::new(move |argv: &[Bytes]| {
            seen += usize::from(stop(argv));
            if seen == nth {
                Meet::Cut { after }
            } else {
                Meet::Pass
            }
        }) as Watcher
    };
    let execs = |argv: &[Bytes]| argv[0] == "EXEC";
    let reads = |argv: &[Bytes]| argv[0] == "HMGET";
    for (stage, watcher, published, restart) in [
        ("prepared", cut(prepares, 1, true), false, false),
        ("one EXEC of five", cut(execs, 1, true), false, false),
        ("inside the third EXEC", cut(execs, 3, false), false, false),
        ("all executed", cut(reads, 1, false), false, false),
        ("and restarted", cut(reads, 1, false), false, true),
        ("verified", cut(publishes, 1, false), false, false),
        ("reply lost", cut(publishes, 1, true), true, false),
    ] {
        let mut applier = rebuilt(c.addr()).await;
        applier.apply_batch(&captured[..1]).await.unwrap();
        let (addr, _, task) = Relay::start(c.addr(), Some(watcher)).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        let old_id = applier_id(&mut control).await;
        assert_eq!(receipts(&mut control).await, (bulk(&format!("0 {t0}")), 0));
        let lost = applier.apply_batch(&unreceived(&log[1..], 1)).await;
        assert!(
            matches!(&lost, Err(Error::UncertainApply { applied, .. } | Error::Retryable { applied, .. })
                if applied.is_empty()),
            "{stage}: {lost:?}"
        );
        task.await.unwrap();
        if restart {
            // the connection has no limit of its own, and SAVE can wait for a busy disk
            let save =
                tokio::time::timeout(Duration::from_secs(30), command(&mut control, &["SAVE"]));
            assert_eq!(save.await.expect("SAVE within 30 s"), "+OK\r\n", "SAVE");
            let stop = ["stop", c.id()];
            let stopped = Command::new("docker")
                .args(stop)
                .output()
                .expect("docker stop");
            assert!(stopped.status.success(), "{stopped:?}");
            // a new process, on a new port, with the dataset of the SAVE
            c = c.start_created().expect("docker start");
            control = state_db(c.addr()).await;
        }
        let (marker, fields) = receipts(&mut control).await;
        println!("{stage}: marker {marker:?}, {fields} receipt fields");
        if published {
            assert_eq!((marker, fields), (bulk(&format!("5 {}", t0 + 5)), 0));
            let resumed = Applier::connect(c.addr(), true).await.unwrap();
            assert_eq!(resumed.marker(), Some((5, t0 + 5)));
        } else {
            assert_eq!(marker, bulk("pending"), "{stage}");
            assert!((2..=5 * 7).contains(&fields), "{stage}: {fields}");
            let opened = Applier::connect(c.addr(), true).await;
            assert!(matches!(opened, Err(Error::NeedsRebuild(_))), "{stage}");
            // reading them leaves them there: it is the flush that ends their life
            assert_eq!(receipts(&mut control).await, (marker, fields));
            let mut replay = rebuilt(c.addr()).await;
            assert_eq!(applier_id(&mut control).await > old_id, !restart, "{stage}");
            assert_eq!(receipts(&mut control).await, ("$-1\r\n".into(), 0));
            replay.apply_batch(&unreceived(&log, 0)).await.unwrap();
        }
        assert_eq!(receipts(&mut control).await.1, 0, "{stage}");
        assert_eq!(
            command(&mut control, &["DEBUG", "DIGEST"]).await,
            digest,
            "{stage}"
        );
    }
}

/// receipts that exist already under the name of the next attempt, complete or not, stop the window
/// before anything of it runs. nothing is known that leaves them beside a verified marker
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_receipt_that_exists_already_is_not_taken_for_a_new_one() {
    let c = backend();
    let t0 = now_ms();
    let log = silent_log(t0);
    let mut control = state_db(&c.addr).await;
    let mut reads = dial(&c.addr).await.unwrap();
    for planted in [&["attempt", "step"][..], &["attempt"], &["step"]] {
        let mut applier = rebuilt(&c.addr).await;
        applier
            .apply_batch(&unreceived(&log[..1], 0))
            .await
            .unwrap();
        let before = command(&mut reads, &["LRANGE", "l", "0", "-1"]).await;
        // the second entry of the first window that this connection sends
        let token = format!("{}-2-2", applier_id(&mut control).await);
        for name in planted {
            let value = if *name == "step" { "2" } else { &token };
            let field = format!("{token}:{name}");
            let set = command(&mut control, &["HSET", APPLY_RECEIPTS_KEY, &field, value]).await;
            assert_eq!(set, ":1\r\n");
        }
        let refused = applier.apply_batch(&unreceived(&log[1..], 1)).await;
        assert!(
            matches!(&refused, Err(Error::Retryable { reason, applied, failed_slot: None, last_attempted_slot: None })
                if applied.is_empty() && reason.contains("apply receipt initialization")),
            "{planted:?}: {refused:?}"
        );
        assert_eq!(receipts(&mut control).await.0, bulk("pending"));
        assert_eq!(
            command(&mut reads, &["LRANGE", "l", "0", "-1"]).await,
            before
        );
        assert!(matches!(
            Applier::connect(&c.addr, true).await,
            Err(Error::NeedsRebuild(_))
        ));
        let mut replay = rebuilt(&c.addr).await;
        replay.apply_batch(&unreceived(&log, 0)).await.unwrap();
        assert_eq!(
            receipts(&mut control).await,
            (bulk(&format!("5 {}", t0 + 5)), 0)
        );
    }
}

/// an applier that is cut off with a verified window in hand cannot publish it, and its receipts go
/// with the flush of the one that follows
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_receipts_of_two_appliers_do_not_mix() {
    let c = backend();
    let t0 = now_ms();
    let log = silent_log(t0);
    let mut control = state_db(&c.addr).await;
    let mut held = false;
    let hold = move |argv: &[Bytes]| {
        if publishes(argv) && !std::mem::replace(&mut held, true) {
            Meet::Hold
        } else {
            Meet::Pass
        }
    };
    rebuilt(&c.addr)
        .await
        .apply_batch(&unreceived(&log[..1], 0))
        .await
        .unwrap();
    let (addr, relay, _task) = Relay::start(&c.addr, Some(Box::new(hold))).await;
    let mut old = Applier::connect(&addr, true).await.unwrap();
    let old_id = applier_id(&mut control).await;
    let window = unreceived(&log[1..], 1);
    let follow = async {
        relay.held.notified().await;
        let (marker, fields) = receipts(&mut control).await;
        assert_eq!(marker, bulk("pending"));
        assert!(fields > 0);
        let (mut new, why) = Applier::inspect(&c.addr, true).await.unwrap();
        assert!(why.is_some(), "the marker of the first applier is pending");
        assert!(applier_id(&mut control).await > old_id);
        assert_eq!(receipts(&mut control).await, (marker, fields));
        new.rebuild_backend().await.unwrap();
        new.apply_batch(&unreceived(&log[..3], 0)).await.unwrap();
        relay.go.notify_one();
        new
    };
    let (lost, mut new) = tokio::join!(old.apply_batch(&window), follow);
    assert!(
        matches!(&lost, Err(Error::UncertainApply { applied, .. }) if applied.is_empty()),
        "{lost:?}"
    );
    // the late publication named slot 5
    assert_eq!(
        receipts(&mut control).await,
        (bulk(&format!("2 {}", t0 + 2)), 0)
    );
    new.apply_batch(&unreceived(&log[3..], 3)).await.unwrap();
    assert_eq!(
        receipts(&mut control).await,
        (bulk(&format!("5 {}", t0 + 5)), 0)
    );
    let mut reads = dial(&c.addr).await.unwrap();
    assert_eq!(
        command(&mut reads, &["LRANGE", "l", "0", "-1"]).await,
        agg('*', &["a", "b", "c", "d"], None)
    );
}

/// a window removes every field that it can write, so the hash does not grow with the log
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn no_receipt_outlives_its_window() {
    let c = backend();
    let t0 = now_ms();
    let mark = Mark {
        channel: Bytes::from_static(b"apply-mark"),
        message: Bytes::from_static(b"done"),
    };
    // a new database and a mark for every entry: with the counters of a single one, all seven fields
    let log: Vec<_> = (0..256)
        .map(|slot| {
            let db = (slot % 2) as u8;
            let move_one: &[&str] = &["LMOVE", "l", "l", "LEFT", "RIGHT"];
            entry(EntryKind::Cmd, slot, t0 + slot, db, &["l"], &[move_one])
        })
        .collect();
    let peak = Arc::new(AtomicUsize::new(0));
    let (seen, addr) = (peak.clone(), c.addr.clone());
    let mut opened = 0;
    let count = move |argv: &[Bytes]| {
        if prepares(argv) {
            opened = argv.len() - 6;
        }
        seen.fetch_max(opened, Ordering::SeqCst);
        Meet::Pass
    };
    drop(rebuilt(&c.addr).await);
    let (via, _, _task) = Relay::start(&addr, Some(Box::new(count))).await;
    let mut applier = Applier::connect(&via, true).await.unwrap();
    let mut control = state_db(&c.addr).await;
    let mut items = unreceived(&log, 0);
    for item in &mut items {
        item.mark = Some(&mark);
    }
    let (single, batches) = items.split_at(32);
    for item in single {
        applier
            .apply_batch(std::slice::from_ref(item))
            .await
            .unwrap();
        let want = (bulk(&format!("{} {}", item.slot, t0 + item.slot)), 0);
        assert_eq!(receipts(&mut control).await, want);
    }
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    applier.apply_batch(batches).await.unwrap();
    assert_eq!(
        receipts(&mut control).await,
        (bulk(&format!("255 {}", t0 + 255)), 0)
    );
    assert_eq!(
        peak.load(Ordering::SeqCst),
        64,
        "entries of the largest window"
    );
}

/// exchanges with the backend for a batch of 256 entries, which decide how fast a node without the
/// receivers applies. docs/transaction-replies.md has the counts. those of the apply connection do not
/// depend on the host, but for a long write that is read in two parts, so the limits are a little
/// higher; the observer asks again while the backend is busy. `+` marks an entry with a receiver
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_batch_without_receivers_costs_few_exchanges() {
    const N: usize = 256;
    let c = backend();
    let t0 = now_ms();
    let mut fill = vec!["RPUSH", "l"];
    fill.extend(std::iter::repeat_n("v", 900));
    let setrange = [
        ["LPOP l", "LPOP l+"].repeat(9),
        vec!["LPOP l", "SETRANGE k 5 x"],
    ]
    .concat();
    let ordinary = "SET k v|HINCRBY h n 1+|LPOP l|SREM s x|GETDEL k+|RPUSH l v|LTRIM l 0 -1+|ZPOPMIN z|GET k+|HDEL h f";
    let loads: Vec<(Vec<&str>, usize)> = vec![
        (vec!["RPUSH l v", "LPOP l"], 6),
        (vec!["SET k v PX 60000", "GETDEL k"], 6),
        (vec!["LPOP l", "GET k+"], 6),
        (vec!["LPOP l", "LPOP l+"], 6),
        (vec!["HINCRBY h n 1", "LPOP l"], 6),
        (ordinary.split('|').collect(), 6),
        (vec!["LMOVE l m LEFT RIGHT"], 20),
        (vec!["LMOVE l m LEFT RIGHT", "INCR n"], 20),
        (vec!["LPOP l", "LPOP l 2"], 20),
        (vec!["LMOVE l m LEFT RIGHT", "INCR n+"], 28),
        (vec!["LMOVE l m LEFT RIGHT", "LMOVE l m LEFT RIGHT+"], 28),
        (vec!["LMOVE l m LEFT RIGHT", "LPOP l", "LPOP l+"], 120),
        (setrange, 144),
        (vec!["GETEX k EX 100", "GET k+"], 160),
        (vec!["LPOP l 2", "LPOP l+"], 160),
        // entries without a command of their own, and ACL writes, cost no window
        (vec!["LPOP l", "BARRIER"], 6),
        (vec!["LPOP l", "BARRIER+"], 6),
        (vec!["LPOP l", "ABORT"], 6),
        (vec!["LPOP l", "REAP"], 6),
        (vec!["LPOP l", "REAP+"], 6),
        (vec!["LPOP l", "ACL"], 6),
        (vec!["LMOVE l m LEFT RIGHT", "BARRIER"], 20),
        (vec!["LMOVE l m LEFT RIGHT", "BARRIER+"], 20),
        (vec!["LMOVE l m LEFT RIGHT", "ABORT"], 20),
        (vec!["LMOVE l m LEFT RIGHT", "REAP"], 20),
        (vec!["LMOVE l m LEFT RIGHT", "REAP+"], 28),
        (vec!["LMOVE l m LEFT RIGHT", "ACL"], 28),
        (vec!["GETEX k EX 100", "BARRIER"], 20),
        (vec!["GETEX k EX 100", "ABORT"], 20),
        (vec!["GETEX k EX 100", "ABORT+"], 20),
        (vec!["GETEX k EX 100", "REAP"], 20),
    ];
    let mut over = Vec::new();
    for (load, limit) in loads {
        drop(rebuilt(&c.addr).await);
        let (addr, relay, _task) = Relay::start(&c.addr, None).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        let seed = [entry(EntryKind::Cmd, 0, t0, 0, &["l"], &[&fill])];
        applier.apply_batch(&unreceived(&seed, 0)).await.unwrap();
        let mut values = Vec::new();
        for (slot, line) in (1..).zip(load.iter().cycle().take(2 * N)) {
            let words: Vec<_> = line.trim_end_matches('+').split(' ').collect();
            let mut value = match words[0] {
                "BARRIER" => entry(EntryKind::Barrier, slot, t0 + slot, 0, &[], &[]),
                "REAP" => entry(EntryKind::Reap, slot, t0 + slot, 0, &["gone"], &[]),
                "ABORT" => entry(
                    EntryKind::Txn,
                    slot,
                    t0 + slot,
                    0,
                    &["n"],
                    &[&["INCR", "n"]],
                ),
                "ACL" => {
                    let set = ["ACL", "SETUSER", "someone", "on"];
                    entry(EntryKind::Cmd, slot, t0 + slot, 0, &[], &[&set])
                }
                _ => entry(EntryKind::Cmd, slot, t0 + slot, 0, &[words[1]], &[&words]),
            };
            if let Value::Entry(e) = &mut value
                && !e.cmds.is_empty()
            {
                e.cmds = valkeyraft_cmd::normalize(&e.cmds[0], e.ts_ms, slot, 0)
                    .unwrap()
                    .cmds;
            }
            values.push(value);
        }
        let mut items = unreceived(&values, 1);
        for (item, line) in items.iter_mut().zip(load.iter().cycle()) {
            item.reply_resp3 = line.ends_with('+').then_some(false);
            item.watch_aborted = line.starts_with("ABORT");
        }
        // the second half, so the first use of the observer is not in it
        applier.apply_batch(&items[..N]).await.unwrap();
        let before = [&relay.data, &relay.all].map(|n| n.load(Ordering::SeqCst));
        applier.apply_batch(&items[N..]).await.unwrap();
        let [data, all] = [&relay.data, &relay.all].map(|n| n.load(Ordering::SeqCst));
        let (data, all) = (data - before[0], all - before[1]);
        println!(
            "{all:>4} exchanges, {data:>4} of them on the apply connection: {}",
            load[..load.len().min(3)].join(" | ")
        );
        if data > limit {
            over.push(format!("{load:?}: {data} of {limit}"));
        }
    }
    assert!(over.is_empty(), "{over:#?}");
}

/// what the applier sends, one line for each command; of a script only which one it is
fn record() -> (Watcher, Arc<Mutex<Vec<String>>>) {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let lines = sent.clone();
    let watcher = move |argv: &[Bytes]| {
        let mut words: Vec<_> = argv.iter().map(|a| String::from_utf8_lossy(a)).collect();
        if words[0] == "EVAL" {
            if words[1].starts_with("for i=1,#KEYS do local t=redis.call('PEXPIRETIME'") {
                words[1] = "reap".into();
            } else if words[1].starts_with("local d={} for i=1,#KEYS do local t=") {
                words[1] = "report".into();
            } else {
                words.splice(1.., ["helper".into()]);
            }
        }
        lines.lock().unwrap().push(words.join(" "));
        Meet::Pass
    };
    (Box::new(watcher), sent)
}

/// decisions A9a: the commands of a native window, and the exchanges that it takes. each reap of
/// section 3 and A10 is there, at its instant and in its place
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_native_window_sends_each_reap_in_three_exchanges() {
    let c = backend();
    let pop = valkeyraft_cmd::normalize(&argv(&["SPOP", "s"]), 1007, 1, 0).unwrap();
    let mut popped = entry(EntryKind::Cmd, 7, 1007, 0, &["s"], &[]);
    if let Value::Entry(e) = &mut popped {
        e.cmds = pop.cmds;
    }
    let pair: &[&[&str]] = &[
        &["SET", "a", "1", "PXAT", "1005"],
        &["INCR", "a"],
        &["GET", "b"],
    ];
    let log = [
        Value::Noop,
        entry(EntryKind::Cmd, 1, 1001, 0, &["k"], &[&["SET", "k", "v"]]),
        // its clock is behind, so its deadlines and boundaries count from another instant than t_eff
        bounded(
            entry(EntryKind::Txn, 2, 990, 1, &["a", "b"], pair),
            &[(1, &["a"]), (2, &["b"])],
        ),
        entry(EntryKind::Barrier, 3, 1003, 0, &[], &[]),
        entry(EntryKind::Txn, 4, 1004, 0, &["k"], &[&["INCR", "k"]]),
        entry(EntryKind::Reap, 5, 1005, 1, &["a", "c"], &[]),
        entry(EntryKind::Reap, 6, 1006, 1, &["b"], &[]),
        popped,
        entry(EntryKind::Cmd, 8, 1008, 0, &["q"], &[&["BLPOP", "q", "0"]]),
        entry(EntryKind::Cmd, 9, 1009, 2, &[], &[&["FLUSHDB"]]),
        Value::Noop,
    ];
    let mark = Mark {
        channel: Bytes::from_static(b"marks"),
        message: Bytes::from_static(b"here"),
    };
    let mut items = unreceived(&log, 0);
    for (slot, resp3) in [(1, false), (5, false), (7, true), (8, false), (9, false)] {
        items[slot].reply_resp3 = Some(resp3);
    }
    items[4].watch_aborted = true;
    for slot in [4, 7, 8] {
        items[slot].mark = Some(&mark);
    }
    drop(rebuilt(&c.addr).await);
    let (watcher, sent) = record();
    let (addr, relay, _task) = Relay::start(&c.addr, Some(watcher)).await;
    let mut applier = Applier::connect(&addr, true).await.unwrap();
    sent.lock().unwrap().clear();
    let before = relay.data.load(Ordering::SeqCst);
    applier.apply_batch(&items).await.unwrap();
    let exchanges = relay.data.load(Ordering::SeqCst) - before;
    let sent = std::mem::take(&mut *sent.lock().unwrap());
    let expected = [
        "SET __vr:applied pending|SELECT 0",
        "MULTI|SELECT 0|EVAL reap 1 k 1001|SET k v|EVAL reap 1 k 1001|EXEC",
        "MULTI|SELECT 1|EVAL reap 2 a b 1001|SET a 1 PXAT 1005|EVAL reap 1 a 990|INCR a",
        "EVAL reap 1 b 990|EVAL reap 2 a b 1001|EXEC",
        "MULTI|EXEC",
        "MULTI|SPUBLISH marks here|EXEC",
        "MULTI|SELECT 1|EVAL report 2 a c 1005|EXEC",
        "MULTI|SELECT 1|EVAL reap 1 b 1006|EXEC",
        "HELLO 3|MULTI|SPUBLISH marks here|SELECT 0|EVAL reap 1 s 1007|EVAL helper",
        "EVAL reap 1 s 1007|EXEC|HELLO 2",
        "MULTI|SPUBLISH marks here|SELECT 0|EVAL reap 1 q 1008|BLPOP q 0|EVAL reap 1 q 1008|EXEC",
        "MULTI|SELECT 2|FLUSHDB|EXEC",
        "SELECT 16",
        "MSET __vr:applied 9 1009 __vr:verified 9 1009",
    ];
    assert_eq!(sent.join("\n"), expected.join("|").replace('|', "\n"));
    assert_eq!(exchanges, 3);
}

/// decisions P3 and A9a: a window without an entry above the marker sends nothing. one that
/// found it out behind its first write would leave the marker pending and the connection in db 0,
/// where the next pending marker is a key that clients see
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_window_without_an_entry_sends_nothing() {
    let c = backend();
    let t0 = now_ms();
    let push = |slot: Slot, db| {
        let value = slot.to_string();
        let cmd = ["RPUSH", "l", &value];
        entry(EntryKind::Cmd, slot, t0 + slot, db, &["l"], &[&cmd])
    };
    let turn: &[&str] = &["LMOVE", "l", "l", "LEFT", "RIGHT"];
    let log = [
        Value::Noop,
        Value::Noop,
        push(2, 0),
        push(3, 3),
        Value::Noop,
        Value::Noop,
        push(6, 0),
        Value::Noop,
        // applied in a window of suppressed replies, with a native run of one Noop in front of it
        entry(EntryKind::Cmd, 8, t0 + 8, 0, &["l"], &[turn]),
        Value::Noop,
        push(10, 0),
    ];
    let mut control = state_db(&c.addr).await;
    let mut whole = rebuilt(&c.addr).await;
    whole.apply_batch(&unreceived(&log, 0)).await.unwrap();
    let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;

    for received in [None, Some(false)] {
        drop(rebuilt(&c.addr).await);
        let (watcher, sent) = record();
        let (addr, _, _task) = Relay::start(&c.addr, Some(watcher)).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        // the slots of a window, and whether it has an entry above the marker
        for (window, runs) in [
            (0..2, false),
            (2..4, true),
            (2..4, false),
            (0..4, false),
            (4..6, false),
            (3..6, false),
            (6..7, true),
            (0..8, false),
            (7..9, true),
            (8..10, false),
            (9..11, true),
        ] {
            let mut items = unreceived(&log[window.clone()], window.start as Slot);
            for item in &mut items {
                item.reply_resp3 = received.filter(|_| item.slot != 8);
            }
            let marker = applier.marker();
            sent.lock().unwrap().clear();
            let out = applier.apply_batch(&items).await.unwrap();
            let sent = std::mem::take(&mut *sent.lock().unwrap());
            let applied = slots(&out).iter().any(|(_, applied)| *applied);
            assert_eq!(applied, runs, "{received:?} {window:?}");
            assert_eq!(!sent.is_empty(), runs, "{received:?} {window:?}: {sent:?}");
            if !runs {
                assert_eq!(applier.marker(), marker);
            }
            if window == (7..9) {
                assert!(
                    !sent.iter().any(|line| line.starts_with("SET ")),
                    "{sent:?}"
                );
            }
        }
        for db in 0..16 {
            command(&mut control, &["SELECT", &db.to_string()]).await;
            let keys = ["EXISTS", MARKER_KEY, "__vr:verified"];
            assert_eq!(
                command(&mut control, &keys).await,
                ":0\r\n",
                "database {db}"
            );
        }
        assert_eq!(command(&mut control, &["DEBUG", "DIGEST"]).await, digest);
    }
}

/// decisions A9 and A9a: wherever the connection of a native window ends, the marker is pending or names
/// the data exactly, never an old marker over new data, and the recovery leaves the data of the log
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_native_window_that_is_cut_leaves_a_pending_or_a_right_marker() {
    #[derive(Debug, PartialEq)]
    enum Left {
        /// the marker and the data from before the window
        Old,
        /// a pending marker over the data from before the window
        Ready,
        /// a pending marker over some or all of the data of the window
        Pending,
        /// the marker and the data of the whole window
        New,
        /// a marker that does not name the data under it
        Wrong,
    }
    let c = backend();
    let t0 = now_ms();
    let far = (t0 + 600_000).to_string();
    let cmds: [(u8, &[&str]); 6] = [
        (0, &["RPUSH", "l", "a", "b", "c"]),
        (0, &["INCR", "n"]),
        (0, &["RPUSH", "l", "d"]),
        (3, &["SET", "s", "v", "PXAT", &far]),
        (0, &["LPOP", "l"]),
        (0, &["INCR", "n"]),
    ];
    let log: Vec<_> = (0..)
        .zip(cmds)
        .map(|(slot, (db, cmd))| entry(EntryKind::Cmd, slot, t0 + slot, db, &[cmd[1]], &[cmd]))
        .collect();
    let mut items = unreceived(&log, 0);
    for item in &mut items {
        item.reply_resp3 = Some(false);
    }
    let mut control = state_db(&c.addr).await;
    let mut whole = rebuilt(&c.addr).await;
    whole.apply_batch(&items[..1]).await.unwrap();
    let old = command(&mut control, &["DEBUG", "DIGEST"]).await;
    command(&mut control, &["SET", MARKER_KEY, "pending"]).await;
    let ready = command(&mut control, &["DEBUG", "DIGEST"]).await;
    let mut whole = rebuilt(&c.addr).await;
    whole.apply_batch(&items).await.unwrap();
    let new = command(&mut control, &["DEBUG", "DIGEST"]).await;

    let (before, after) = (Meet::Cut { after: false }, Meet::Cut { after: true });
    let (lost, refused) = (Meet::Mute { refuse: false }, Meet::Mute { refuse: true });
    let mut wrong = Vec::new();
    // where it ends: at the nth request that begins so
    for (stage, begin, nth, meet, left) in [
        (
            "before exchange 1",
            "SET __vr:applied",
            1,
            before,
            Left::Old,
        ),
        (
            "exchange 1 refused",
            "SET __vr:applied",
            1,
            refused,
            Left::Old,
        ),
        (
            "inside exchange 1",
            "SET __vr:applied",
            1,
            after,
            Left::Ready,
        ),
        (
            "replies of exchange 1 lost",
            "SET __vr:applied",
            1,
            lost,
            Left::Ready,
        ),
        ("after exchange 1", "MULTI", 1, before, Left::Ready),
        (
            "inside exchange 2, one EXEC",
            "EXEC",
            1,
            after,
            Left::Pending,
        ),
        (
            "inside exchange 2, an open MULTI",
            "EXEC",
            3,
            before,
            Left::Pending,
        ),
        (
            "inside exchange 2, the last EXEC",
            "EXEC",
            5,
            after,
            Left::Pending,
        ),
        (
            "replies of exchange 2 lost",
            "MULTI",
            1,
            lost,
            Left::Pending,
        ),
        ("before exchange 3", "MSET", 1, before, Left::Pending),
        ("after exchange 3", "MSET", 1, after, Left::New),
    ] {
        rebuilt(&c.addr)
            .await
            .apply_batch(&items[..1])
            .await
            .unwrap();
        let mut seen = 0;
        let watcher = move |argv: &[Bytes]| {
            seen += usize::from(argv.join(&b" "[..]).starts_with(begin.as_bytes()));
            if seen == nth { meet } else { Meet::Pass }
        };
        let (addr, _, task) = Relay::start(&c.addr, Some(Box::new(watcher))).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        let error = applier.apply_batch(&items[1..]).await.unwrap_err();
        drop(applier);
        task.await.unwrap();

        let marker = receipts(&mut control).await.0;
        let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;
        let found = if marker == bulk("pending") {
            if digest == ready {
                Left::Ready
            } else {
                Left::Pending
            }
        } else if marker == bulk(&format!("0 {t0}")) && digest == old {
            Left::Old
        } else if marker == bulk(&format!("5 {}", t0 + 5)) && digest == new {
            Left::New
        } else {
            Left::Wrong
        };
        println!("{stage}: {found:?}, {error}");
        if found != left {
            wrong.push(format!(
                "{stage}: {found:?} with the marker {marker:?}, not {left:?}"
            ));
        }
        // nothing was sent that changes data while the first exchange had no answer
        let unsent = stage.contains("exchange 1") && !stage.starts_with("after");
        match error {
            Error::Retryable {
                applied,
                failed_slot: None,
                ..
            } if unsent && applied.is_empty() => {}
            Error::NeedsRebuild(_) if !unsent => {}
            error => wrong.push(format!("{stage}: {error:?}")),
        }

        let (mut next, rebuild) = Applier::inspect(&c.addr, true).await.unwrap();
        if rebuild.is_some() != matches!(left, Left::Ready | Left::Pending) {
            wrong.push(format!("{stage}: opened with {rebuild:?}"));
        }
        if rebuild.is_some() {
            next.rebuild_backend().await.unwrap();
        }
        next.apply_batch(&items).await.unwrap();
        if command(&mut control, &["DEBUG", "DIGEST"]).await != new {
            wrong.push(format!("{stage}: another digest after the recovery"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// a barrier, a certified abort, a background reap and an ACL write between entries whose replies are
/// suppressed leave what they leave when every reply is read: the data, the marker with its effective
/// time, the reach of the marks, the deadlines of a waiting reaper and the ACL outcome
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn entries_without_commands_keep_their_effects_beside_suppressed_replies() {
    let c = backend();
    let mut control = dial(&c.addr).await.unwrap();
    // it also sees keys past their deadline
    command(&mut control, &["CLIENT", "IMPORT-SOURCE", "ON"]).await;
    let mut subscriber = dial(&c.addr).await.unwrap();
    command(&mut subscriber, &["SSUBSCRIBE", "marks"]).await;
    let mark = Mark {
        channel: Bytes::from_static(b"marks"),
        message: Bytes::from_static(b"m"),
    };
    let t0 = now_ms();
    let deadline = (t0 + 50).to_string();
    for taken in [&["LMOVE", "l", "m", "LEFT", "RIGHT"][..], &["LPOP", "l"]] {
        let take = |slot, db| entry(EntryKind::Cmd, slot, t0 + 1, db, &["l"], &[taken]);
        let fill: &[&[&str]] = &[
            &["RPUSH", "l", "a", "b", "c", "d", "e"],
            &["SET", "s", "v"],
            &["SET", "kept", "v", "PXAT", &deadline],
            &["SET", "gone", "v", "PXAT", &deadline],
            &["SET", "late", "v", "PXAT", &deadline],
        ];
        let aborted = |slot| {
            let drop: &[&str] = &["DEL", "s"];
            entry(EntryKind::Txn, slot, t0 + 1000, 0, &["kept"], &[drop])
        };
        let mut acl = entry(EntryKind::Cmd, 8, t0 + 1000, 0, &[], &[]);
        if let Value::Entry(e) = &mut acl {
            let set = argv(&["ACL", "SETUSER", "someone", "on"]);
            e.cmds = valkeyraft_cmd::normalize(&set, e.ts_ms, 0, 0).unwrap().cmds;
        }
        let log = [
            entry(EntryKind::Txn, 0, t0, 0, &["l"], fill),
            entry(EntryKind::Txn, 1, t0, 1, &["l"], fill),
            take(2, 0),
            entry(EntryKind::Barrier, 3, t0 + 1000, 0, &[], &[]),
            aborted(4),
            take(5, 1),
            entry(EntryKind::Reap, 6, t0 + 1000, 0, &["gone", "s"], &[]),
            take(7, 0),
            acl,
            take(9, 1),
            entry(EntryKind::Barrier, 10, t0 + 1000, 0, &[], &[]),
            aborted(11),
            entry(EntryKind::Reap, 12, t0 + 1000, 1, &["late"], &[]),
            take(13, 0),
            entry(EntryKind::Barrier, 14, t0 + 5000, 0, &[], &[]),
        ];
        let mut seen = Vec::new();
        for all_received in [true, false] {
            let mut applier = rebuilt(&c.addr).await;
            let mut items = unreceived(&log, 0);
            for item in &mut items {
                let received = all_received || matches!(item.slot, 10..=12);
                item.reply_resp3 = received.then_some(false);
                item.watch_aborted = matches!(item.slot, 4 | 11);
                item.mark = matches!(item.slot, 3 | 4 | 6 | 8 | 10 | 11).then_some(&mark);
            }
            let outcomes: Vec<_> = applier
                .apply_batch(&items)
                .await
                .unwrap()
                .into_iter()
                .map(|outcome| match outcome {
                    ApplyOutcome::Applied {
                        slot,
                        replies,
                        marked,
                        acl,
                        ..
                    } => {
                        let replies = matches!(slot, 3 | 4 | 10..=12 | 14).then_some(replies);
                        (slot, replies, marked, acl)
                    }
                    ApplyOutcome::Skipped { slot } => panic!("slot {slot} was skipped"),
                    ApplyOutcome::ScriptRejected { slot, .. } => panic!("slot {slot} was rejected"),
                })
                .collect();
            assert_eq!(applier.marker(), Some((14, t0 + 5000)));
            for (key, there) in [("kept", ":1\r\n"), ("gone", ":0\r\n"), ("s", ":1\r\n")] {
                assert_eq!(
                    command(&mut control, &["EXISTS", key]).await,
                    there,
                    "{key}"
                );
            }
            let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;
            seen.push((outcomes, digest));
        }
        assert_eq!(seen[0], seen[1], "{taken:?}");
        let marked: Vec<_> = seen[0].0.iter().map(|outcome| outcome.2).collect();
        assert_eq!(marked, [0, 0, 0, 1, 1, 0, 1, 0, 1, 0, 1, 1, 0, 0, 0]);
        let reaped = Bytes::from(format!("*1\r\n:{deadline}\r\n"));
        assert_eq!(seen[1].0[12].1, Some(vec![reaped]));
        assert!(seen[1].0[8].3.is_some(), "the outcome of the ACL write");
    }
}

/// a barrier or a certified abort in a suppressed window selects no database, so the entry behind it still
/// has to. a background reap there goes by the effective time of its slot, which is later than its own
/// time: a key whose deadline is between them goes, and one with a later deadline stays
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_suppressed_window_keeps_databases_and_later_deadlines() {
    let c = backend();
    let mut control = dial(&c.addr).await.unwrap();
    // it also sees keys past their deadline
    command(&mut control, &["CLIENT", "IMPORT-SOURCE", "ON"]).await;
    let t0 = now_ms();
    let (passed, later) = ((t0 + 50).to_string(), (t0 + 600_000).to_string());
    let fill: &[&[&str]] = &[
        &["RPUSH", "l", "a", "b", "c"],
        &["SET", "passed", "v", "PXAT", &passed],
        &["SET", "later", "v", "PXAT", &later],
    ];
    let mv: &[&str] = &["LMOVE", "l", "m", "LEFT", "RIGHT"];
    let mv = |slot, db| entry(EntryKind::Cmd, slot, t0 + 100, db, &["l"], &[mv]);
    let empty = [
        entry(EntryKind::Barrier, 3, t0 + 100, 0, &[], &[]),
        entry(EntryKind::Txn, 3, t0 + 100, 0, &["l"], &[&["DEL", "l"]]),
    ];
    for (watch_aborted, empty) in [false, true].into_iter().zip(empty) {
        let log = [
            entry(EntryKind::Txn, 0, t0, 0, &["l"], fill),
            entry(EntryKind::Txn, 1, t0, 1, &["l"], fill),
            mv(2, 1),
            empty,
            mv(4, 0),
            entry(EntryKind::Reap, 5, t0 + 10, 0, &["passed", "later"], &[]),
            mv(6, 0),
        ];
        let mut digests = Vec::new();
        for reply_resp3 in [Some(false), None] {
            let mut applier = rebuilt(&c.addr).await;
            let mut items = unreceived(&log, 0);
            for item in &mut items {
                item.reply_resp3 = reply_resp3;
            }
            items[3].watch_aborted = watch_aborted;
            for part in [&items[..2], &items[2..]] {
                applier.apply_batch(part).await.unwrap();
            }
            assert_eq!(applier.marker(), Some((6, t0 + 100)));
            for (db, left, there) in [("0", ":1\r\n", ":0\r\n"), ("1", ":2\r\n", ":1\r\n")] {
                let case = format!("db {db}, aborted {watch_aborted}, {reply_resp3:?}");
                command(&mut control, &["SELECT", db]).await;
                assert_eq!(command(&mut control, &["LLEN", "l"]).await, left, "{case}");
                let got = command(&mut control, &["EXISTS", "passed"]).await;
                assert_eq!(got, there, "{case}");
                let got = command(&mut control, &["PEXPIRETIME", "later"]).await;
                assert_eq!(got, format!(":{later}\r\n"), "{case}");
            }
            digests.push(command(&mut control, &["DEBUG", "DIGEST"]).await);
        }
        assert_eq!(digests[0], digests[1]);
    }
}

/// with io-threads valkey can show a reply as pending, or not yet as sent, that the applier has read.
/// clients that receive output keep the threads awake, and none of them may cause a recovery
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn io_threads_and_many_listeners_cause_no_recovery() {
    const N: u64 = 20;
    let mut flags = profile().unwrap().flags;
    flags.extend(["--io-threads", "4"].map(String::from));
    let docker = ["-p", "127.0.0.1::6379", "--env-file", ENV_FILE];
    let c = Private::create(&container_name(), &docker, &flags)
        .expect("docker create")
        .start_created()
        .expect("docker start");
    let mut listeners = JoinSet::new();
    for _ in 0..100 {
        let mut stream = dial(c.addr()).await.unwrap();
        command(&mut stream, &["HELLO", "3"]).await;
        command(&mut stream, &["CLIENT", "TRACKING", "ON", "BCAST"]).await;
        listeners.spawn(async move { tokio::io::copy(&mut stream, &mut tokio::io::sink()).await });
    }
    let mut applier = rebuilt(c.addr()).await;
    let t0 = now_ms();
    let lines = [
        &["RPUSH", "l", "a", "b"][..],
        &["LMOVE", "l", "l", "LEFT", "RIGHT"],
        &["GET", "k"],
        &["SET", "k", "v", "GET"],
        &["GETEX", "k", "PERSIST"],
    ];
    for batch in 0..300 {
        let first = batch * N;
        let values: Vec<_> = (first..first + N)
            .map(|slot| {
                let line = lines[((batch + slot) % 5) as usize];
                entry(EntryKind::Cmd, slot, t0 + slot, 0, &[line[1]], &[line])
            })
            .collect();
        let mut items = unreceived(&values, first);
        for item in items.iter_mut().skip(1).step_by(3) {
            item.reply_resp3 = Some(false);
        }
        if let Err(error) = applier.apply_batch(&items).await {
            panic!("batch {batch}: {error}");
        }
    }
}

/// the applier proves that replies are off by a CLIENT SETINFO. a backend user that may not run it is
/// named when the backend is opened, and a right that is withdrawn later ends the wait for the proof
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_backend_user_without_client_setinfo_is_named() {
    let c = backend();
    let log = silent_log(now_ms());
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    applier
        .apply_batch(&unreceived(&log[..1], 0))
        .await
        .unwrap();
    let mut control = dial(&c.addr).await.unwrap();
    let withdraw = ["ACL", "SETUSER", "default", "-client|setinfo"];
    assert_eq!(command(&mut control, &withdraw).await, "+OK\r\n");
    let items = unreceived(&log[1..], 1);
    let applied = tokio::time::timeout(Duration::from_secs(60), applier.apply_batch(&items));
    let error = applied.await.expect("the wait has a limit").unwrap_err();
    assert!(error.to_string().contains("CLIENT SETINFO"), "{error}");
    let Err(error) = Applier::inspect(&c.addr, true).await else {
        panic!("opened without the right to prove that replies are off");
    };
    assert!(error.to_string().contains("client|setinfo"), "{error}");
}

/// clients see the seeded error counters in INFO, so another apply connection adds nothing to them
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_error_counters_are_seeded_once_for_a_backend_process() {
    let c = backend();
    let log = silent_log(now_ms());
    let mut control = dial(&c.addr).await.unwrap();
    for _ in 0..3 {
        rebuilt(&c.addr)
            .await
            .apply_batch(&unreceived(&log, 0))
            .await
            .unwrap();
        let info = command(&mut control, &["INFO", "errorstats"]).await;
        let info = String::from_utf8_lossy(&info).into_owned();
        assert!(info.contains("errorstat_OOM:count=1\r\n"), "{info}");
    }
}

/// cuts the connection after valkey executes the named command and before forwarding its reply
async fn drop_reply(target: String, cut: &'static [u8]) -> (String, JoinHandle<Bytes>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = dial(&target).await.unwrap();
        let (mut requests, mut replies) = (BytesMut::new(), BytesMut::new());
        loop {
            let request = next_frame(&mut client, &mut requests).await;
            let (argv, _) = parse_request(&request).unwrap().unwrap();
            server.write_all(&request).await.unwrap();
            let reply = next_frame(&mut server, &mut replies).await;
            if &argv[0][..] == cut {
                return reply;
            }
            client.write_all(&reply).await.unwrap();
        }
    });
    (socket::front(addr), task)
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn exactly_once_after_lost_finalization_reply() {
    const N: u64 = 300;
    let c = backend();
    let t0 = now_ms();
    let mut values = Vec::new();
    for i in 0..N {
        let e = entry(EntryKind::Cmd, i, t0 + i, 0, &["cnt"], &[&["INCR", "cnt"]]);
        values.push((2 * i, e, false));
        values.push((2 * i + 1, Value::Noop, false));
    }
    let (proxy, dropped) = drop_reply(c.addr.clone(), b"MSET").await;
    let mut a = Applier::connect(&proxy, true).await.unwrap();
    assert!(matches!(
        a.apply_batch(&items(&values)).await,
        Err(Error::NeedsRebuild(_))
    ));
    assert_eq!(a.marker(), None);
    assert!(matches!(a.apply_batch(&[]).await, Err(Error::Poisoned)));
    assert_eq!(&dropped.await.unwrap()[..], b"+OK\r\n");

    let mut b = Applier::connect(&c.addr, true).await.unwrap();
    assert_eq!(b.marker(), Some((2 * (N - 1), t0 + N - 1)));
    let out = b.apply_batch(&items(&values)).await.unwrap();
    assert!(
        out.iter()
            .all(|o| matches!(o, ApplyOutcome::Skipped { .. }))
    );
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(get(&pool, 0, &["GET", "cnt"]).await, bulk(&N.to_string()));
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn replyless_receipt_rejects_a_step_after_a_failed_middle_step() {
    let c = backend();
    // opened first: fields without a marker are data that an open refuses (A9)
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut socket = dial(&c.addr).await.unwrap();
    let key = APPLY_RECEIPTS_KEY;
    let script = format!(
        "{}if ARGV[1]=='stop' then return redis.error_reply('ERR fixture stopped') end record()",
        include_str!("../src/applier/record.lua")
    );
    assert_eq!(command(&mut socket, &["SELECT", "16"]).await, "+OK\r\n");
    assert_eq!(
        command(
            &mut socket,
            &[
                "HSET",
                key,
                "fixture:attempt",
                "fixture",
                "fixture:step",
                "0"
            ]
        )
        .await,
        ":2\r\n"
    );
    assert_eq!(command(&mut socket, &["MULTI"]).await, "+OK\r\n");
    for (action, step) in [("record", "0"), ("stop", "1"), ("record", "2")] {
        assert_eq!(
            command(
                &mut socket,
                &["EVAL", &script, "1", key, action, "fixture", step]
            )
            .await,
            "+QUEUED\r\n"
        );
    }
    let reply = command(&mut socket, &["EXEC"]).await;
    let parts = split_array(&reply).unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0], b"$-1\r\n");
    assert_eq!(parts[1], b"-ERR fixture stopped\r\n");
    assert!(String::from_utf8_lossy(parts[2]).contains("apply receipt order"));
    assert_eq!(
        command(&mut socket, &["HGET", key, "fixture:step"]).await,
        bulk("1")
    );

    let t = now_ms();
    for slot in 0..2 {
        let value = entry(
            EntryKind::Cmd,
            slot,
            t + slot,
            0,
            &["k"],
            &[&["GETEX", "k", "PERSIST"]],
        );
        let applied = applier
            .apply_batch(&unreceived(std::slice::from_ref(&value), slot))
            .await
            .unwrap();
        assert!(
            matches!(applied.as_slice(), [ApplyOutcome::Applied {replies, ..}] if replies.is_empty())
        );
        assert_eq!(applier.marker(), Some((slot, t + slot)));
        assert_eq!(command(&mut socket, &["HLEN", key]).await, ":2\r\n");
        assert_eq!(
            command(&mut socket, &["HGET", key, "fixture:attempt"]).await,
            bulk("fixture")
        );
        assert_eq!(
            command(&mut socket, &["HGET", key, "fixture:step"]).await,
            bulk("1")
        );
    }
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn replyless_replay_preserves_the_legacy_spop_order_from_the_log() {
    let (origin, peer) = (backend(), backend());
    let old_script = concat!(
        include_str!("../../cmd/src/spop_legacy.lua"),
        include_str!("../../cmd/src/spop_legacy_reply.lua")
    );
    let mut wire = dial(&origin.addr).await.unwrap();
    assert_eq!(
        command(&mut wire, &["SCRIPT", "LOAD", old_script]).await,
        bulk("d81ac81c4d2facbed852cc554e117a7c8efc3228")
    );
    let logged = [(
        0,
        entry(
            EntryKind::Txn,
            0,
            now_ms(),
            0,
            &["legacy-set"],
            &[
                &["SADD", "legacy-set", "c", "b", "a"],
                &["EVAL", old_script, "1", "legacy-set", "1", "2"],
            ],
        ),
        false,
    )];
    let mut a = Applier::connect(&origin.addr, true).await.unwrap();
    let first = a.apply_batch(&items(&logged)).await.unwrap();
    assert_eq!(
        replies(&first[0]),
        [":3\r\n", "*2\r\n$1\r\nb\r\n$1\r\na\r\n"]
    );
    let mut b = rebuilt(&peer.addr).await;
    let mut replay = items(&logged);
    replay[0].reply_resp3 = None;
    let result = b.apply_batch(&replay).await.unwrap();
    assert!(replies(&result[0]).is_empty());
    assert_eq!(a.marker(), b.marker());
    let a = ReadPool::connect(&origin.addr, 1).await.unwrap();
    let b = ReadPool::connect(&peer.addr, 1).await.unwrap();
    assert_eq!(
        get(&b, 0, &["SMEMBERS", "legacy-set"]).await,
        "*1\r\n$1\r\nc\r\n"
    );
    assert_eq!(
        get(&a, 0, &["DEBUG", "DIGEST"]).await,
        get(&b, 0, &["DEBUG", "DIGEST"]).await
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn replyless_apply_preserves_values_expiry_and_later_writes() {
    let (origin, peer) = (backend(), backend());
    let big = "x".repeat(3 * 1024 * 1024);
    let t = now_ms();
    let deadline = (t + 120_000).to_string();
    let k = [
        "blob", "list", "dest", "z", "copy", "counter", "geo", "nearby", "hash", "stream", "bits",
    ];
    let mut values = [
        (
            0,
            entry(
                EntryKind::Txn,
                0,
                t,
                0,
                &k,
                &[
                    &["SET", "blob", &big],
                    &["RPUSH", "list", "head", "tail"],
                    &["ZADD", "z", "1", "a", "1", "b", "2", "c"],
                    &["GEOADD", "geo", "0", "0", "p"],
                    &["HSET", "hash", "f", "value"],
                    &["XADD", "stream", "1-0", "f", "value"],
                ],
            ),
            false,
        ),
        (
            1,
            entry(
                EntryKind::Txn,
                1,
                t + 1,
                0,
                &k,
                &[
                    &["GETEX", "blob", "PXAT", "0", "PXAT", &deadline],
                    &["GET", "blob"],
                    &["SET", "blob", "no change", "NX", "GET", "NX", "GET"],
                    &["LMOVE", "list", "list", "RIGHT", "LEFT"],
                    &["RPOPLPUSH", "list", "dest"],
                    &["SORT_RO", "z", "ALPHA"],
                    &["ZRANGESTORE", "copy", "z", "[a", "[c", "BYLEX"],
                    &["GETEX", "list", "PERSIST"],
                    &["GETEX", "blob", "PXAT", "0"],
                    &["INCR", "counter"],
                    &["GEORADIUS", "geo", "0", "0", "1", "km"],
                    &["GEORADIUS", "geo", "0", "0", "1", "km", "STORE", "nearby"],
                ],
            ),
            true,
        ),
    ];
    let names: &[&[&str]] = &[
        &["HGETDEL", "hash", "FIELDS", "2", "f", "f"],
        &["XDELEX", "stream", "KEEPREF", "IDS", "2", "1-0", "1-0"],
        &[
            "BITFIELD", "bits", "OVERFLOW", "SAT", "SET", "u8", "0", "1", "GET", "u8", "0",
        ],
    ];
    let Value::Entry(txn) = &mut values[1].1 else {
        unreachable!()
    };
    txn.cmds.extend(names.iter().map(|cmd| argv(cmd)));
    let mut a = Applier::connect(&origin.addr, true).await.unwrap();
    let out = a.apply_batch(&items(&values)).await.unwrap();
    let replies = replies(&out[1]);
    assert!(replies[..3].iter().all(|r| r == &bulk(&big)));
    assert_eq!(&replies[3..5], &[bulk("tail"), bulk("head")]);
    assert_eq!(replies[5], "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    assert!(replies[7].starts_with("-WRONGTYPE "));
    assert_eq!(replies[9], ":1\r\n");
    assert_eq!(&replies[10..12], &["*1\r\n$1\r\np\r\n", ":1\r\n"]);
    assert_eq!(replies.len() - 12, names.len());
    for (cmd, reply) in names.iter().zip(&replies[12..]) {
        let count = valkeyraft_resp::split_array(reply.as_bytes())
            .unwrap()
            .len();
        assert_eq!(
            valkeyraft_cmd::reply_elements(&argv(cmd)),
            Some(count as u64)
        );
    }

    let mut b = Applier::connect(&peer.addr, true).await.unwrap();
    let mut no_reply = items(&values);
    for item in &mut no_reply {
        item.reply_resp3 = None;
    }
    let check_state = |out: Vec<ApplyOutcome>| {
        assert!(
            out.iter()
                .all(|o| matches!(o, ApplyOutcome::Applied { replies, .. } if replies.is_empty()))
        );
    };
    check_state(b.apply_batch(&no_reply).await.unwrap());
    assert_eq!(a.marker(), b.marker());
    let (a_reads, b_reads) = (
        ReadPool::connect(&origin.addr, 1).await.unwrap(),
        ReadPool::connect(&peer.addr, 1).await.unwrap(),
    );
    for command in [
        &["DEBUG", "DIGEST"][..],
        &["PEXPIRETIME", "blob"],
        &["GET", "blob"],
        &["GET", "counter"],
        &["LRANGE", "list", "0", "-1"],
        &["LRANGE", "dest", "0", "-1"],
        &["ZRANGE", "copy", "0", "-1", "WITHSCORES"],
        &["ZRANGE", "nearby", "0", "-1"],
    ] {
        assert!(
            get(&a_reads, 0, command).await == get(&b_reads, 0, command).await,
            "{command:?}"
        );
    }
    let mut replay = Applier::connect(&peer.addr, true).await.unwrap();
    replay.rebuild_backend().await.unwrap();
    check_state(replay.apply_batch(&no_reply).await.unwrap());
    assert_eq!(
        get(&a_reads, 0, &["DEBUG", "DIGEST"]).await,
        get(&b_reads, 0, &["DEBUG", "DIGEST"]).await
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn replyless_string_writes_use_the_ordered_type_and_deadline() {
    let (origin, peer) = (backend(), backend());
    let t = now_ms() - 10_000;
    let past = (t + 1000).to_string();
    let future = (t + 120_000).to_string();
    let keys = [
        "expiring",
        "persisting",
        "replace",
        "remove",
        "list",
        "equal",
        "different",
        "another",
        "set",
        "stream",
    ];
    let mut entries = [
        (
            0,
            entry(
                EntryKind::Txn,
                0,
                t,
                0,
                &keys,
                &[
                    &["SET", "expiring", "v", "PXAT", &past],
                    &["SET", "persisting", "v", "PXAT", &past],
                    &["SET", "replace", "v", "PXAT", &future],
                    &["SET", "remove", "v"],
                    &["RPUSH", "list", "a", "b"],
                    &["SET", "equal", "get", "PXAT", &future],
                    &["SET", "different", "same"],
                    &["SADD", "set", "a", "b", "c"],
                ],
            ),
            false,
        ),
        (
            1,
            entry(
                EntryKind::Txn,
                1,
                t + 1,
                0,
                &keys,
                &[
                    &["GETEX", "expiring", "PXAT", &future],
                    &["GETEX", "persisting", "PERSIST"],
                    &["GETSET", "replace", "after"],
                    &["GETDEL", "remove"],
                    &["GETDEL", "list"],
                    &["GETEX", "list", "PERSIST"],
                    &["SET", "list", "after", "GET"],
                    &["SET", "equal", "after", "IFEQ", "get", "GET", "KEEPTTL"],
                    &["SET", "different", "after", "IFNE", "same", "GET"],
                    &["SET", "another", "after", "NX", "GET", "PXAT", &future],
                    &["SET", "list", "after", "NX", "GET"],
                    &["GETEX", "expiring"],
                    &["GETEX", "expiring", "PXAT", "0"],
                ],
            ),
            false,
        ),
    ];
    let Value::Entry(txn) = &mut entries[1].1 else {
        unreachable!()
    };
    for command in [
        &["SPOP", "set", "2"][..],
        &["SPOP", "list"],
        &["XADD", "list", "*", "f", "v"],
        &["XADD", "stream", "*", "f", "v"],
    ] {
        let normalized = valkeyraft_cmd::normalize(&argv(command), t + 1, 25, 0).unwrap();
        txn.cmds.extend(normalized.cmds);
    }
    for diagnostic in [
        &["LOLWUT", "VERSION", "5", "8", "2"][..],
        &["COMMAND"],
        &["CONFIG", "GET", "databases"],
        &["CLIENT", "HELP"],
    ] {
        txn.cmds.push(argv(diagnostic));
    }

    let mut a = Applier::connect(&origin.addr, true).await.unwrap();
    let mut b = Applier::connect(&peer.addr, true).await.unwrap();
    let out = a.apply_batch(&items(&entries)).await.unwrap();
    let origin_replies = replies(&out[1]);
    assert_eq!(
        &origin_replies[..4],
        &[bulk("v"), bulk("v"), bulk("v"), bulk("v")]
    );
    for reply in &origin_replies[4..7] {
        assert!(reply.starts_with("-WRONGTYPE "), "{reply}");
    }
    assert_eq!(
        &origin_replies[7..10],
        &[bulk("get"), bulk("same"), "$-1\r\n".into()]
    );
    assert!(origin_replies[10].starts_with("-WRONGTYPE "));
    assert_eq!(origin_replies[11], bulk("v"));
    assert!(origin_replies[12].starts_with("-ERR invalid expire time"));
    assert!(origin_replies[13].starts_with("*2\r\n"));
    assert!(origin_replies[14].starts_with("-WRONGTYPE "));
    assert!(origin_replies[15].starts_with("-WRONGTYPE "));
    assert_eq!(origin_replies[16], bulk(&format!("{}-0", t + 1)));
    assert!(origin_replies[17].starts_with('$'));
    assert!(origin_replies[18].starts_with('*'));
    assert!(origin_replies[19].starts_with("*2\r\n"));
    assert!(origin_replies[20].starts_with('*'));

    let mut subscriber = pinned(&peer.addr, true).await;
    exchange(&mut subscriber, &[&["SSUBSCRIBE", "apply-mark"]]).await;
    let mark = Mark {
        channel: Bytes::from_static(b"apply-mark"),
        message: Bytes::from_static(b"done"),
    };
    let mut no_receiver = items(&entries);
    for item in &mut no_receiver {
        item.reply_resp3 = None;
    }
    no_receiver[1].mark = Some(&mark);
    let out = b.apply_batch(&no_receiver).await.unwrap();
    assert!(replies(&out[1]).is_empty());
    assert!(matches!(out[1], ApplyOutcome::Applied { marked: 1, .. }));
    assert_eq!(
        exchange(&mut subscriber, &[]).await,
        [agg('>', &["smessage", "apply-mark", "done"], None)]
    );
    assert_eq!(a.marker(), b.marker());
    let (a_reads, b_reads) = (
        ReadPool::connect(&origin.addr, 1).await.unwrap(),
        ReadPool::connect(&peer.addr, 1).await.unwrap(),
    );
    assert_eq!(
        get(&a_reads, 0, &["SMEMBERS", "set"]).await,
        get(&b_reads, 0, &["SMEMBERS", "set"]).await
    );
    assert_eq!(
        get(&a_reads, 0, &["XRANGE", "stream", "-", "+"]).await,
        get(&b_reads, 0, &["XRANGE", "stream", "-", "+"]).await
    );
    let at = format!(":{future}\r\n");
    for container in [&origin, &peer] {
        let reads = ReadPool::connect(&container.addr, 1).await.unwrap();
        let cases: &[(&[&str], String)] = &[
            (&["PEXPIRETIME", "expiring"], at.clone()),
            (&["PEXPIRETIME", "persisting"], ":-1\r\n".into()),
            (&["PEXPIRETIME", "replace"], ":-1\r\n".into()),
            (&["GET", "replace"], bulk("after")),
            (&["GET", "remove"], "$-1\r\n".into()),
            (&["LLEN", "list"], ":2\r\n".into()),
            (&["GET", "equal"], bulk("after")),
            (&["PEXPIRETIME", "equal"], at.clone()),
            (&["GET", "different"], bulk("same")),
            (&["GET", "another"], bulk("after")),
        ];
        for (argv, expected) in cases {
            assert_eq!(&get(&reads, 0, argv).await, expected, "{argv:?}");
        }
    }

    // FLUSHALL's normalized client-database loop shares an EXEC with a native bulk-returning write.
    let mut flush = entry(
        EntryKind::Txn,
        2,
        t + 2,
        3,
        &["new"],
        &[&["SET", "new", "kept", "GET"]],
    );
    let Value::Entry(client_db) = &mut flush else {
        unreachable!()
    };
    let mut expand = valkeyraft_cmd::normalize(&argv(&["FLUSHALL"]), t + 2, 0, 3).unwrap();
    expand.cmds.append(&mut client_db.cmds);
    client_db.cmds = expand.cmds;
    let flush = [(2, flush, false)];
    a.apply_batch(&items(&flush)).await.unwrap();
    let mut no_receiver = items(&flush);
    no_receiver[0].reply_resp3 = None;
    b.apply_batch(&no_receiver).await.unwrap();
    assert_eq!(a.marker(), b.marker());
    for pool in [&a_reads, &b_reads] {
        assert_eq!(get(pool, 0, &["GET", "expiring"]).await, "$-1\r\n");
        assert_eq!(get(pool, 0, &["GET", "new"]).await, "$-1\r\n");
        assert_eq!(get(pool, 3, &["GET", "new"]).await, bulk("kept"));
    }
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn ttl_determinism_across_backends() {
    let (ca, cb) = (backend(), backend());
    let t = now_ms();
    let values = vec![
        (
            0,
            entry(
                EntryKind::Cmd,
                0,
                t,
                0,
                &["a", "b", "c", "d"],
                &[
                    &["SET", "a", "v", "PXAT", &(t + 1000).to_string()],
                    &["SET", "b", "v", "PXAT", &(t - 5000).to_string()],
                    &["SET", "c", "v"],
                    &["SET", "d", "v", "PXAT", &(t + 600_000).to_string()],
                ],
            ),
            false,
        ),
        (
            1,
            entry(
                EntryKind::Cmd,
                1,
                t + 500,
                0,
                &["a", "b", "c", "d"],
                &[&["GET", "a"], &["GET", "b"], &["GET", "c"], &["GET", "d"]],
            ),
            false,
        ),
        (
            2,
            entry(
                EntryKind::Cmd,
                2,
                t + 2000,
                0,
                &["a", "c", "d"],
                &[&["GET", "a"], &["GET", "c"], &["GET", "d"]],
            ),
            false,
        ),
        (
            3,
            entry(EntryKind::Reap, 3, t + 3000, 0, &["c"], &[]),
            false,
        ),
    ];

    let mut a = Applier::connect(&ca.addr, true).await.unwrap();
    let out_a = a.apply_batch(&items(&values)).await.unwrap();
    // the second backend applies after the first deadline has passed in wall-clock time
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut b = Applier::connect(&cb.addr, true).await.unwrap();
    let out_b = b.apply_batch(&items(&values)).await.unwrap();

    let ra: Vec<_> = out_a
        .iter()
        .map(|o| matches!(o, ApplyOutcome::Applied { .. }).then(|| replies(o)))
        .collect();
    let rb: Vec<_> = out_b
        .iter()
        .map(|o| matches!(o, ApplyOutcome::Applied { .. }).then(|| replies(o)))
        .collect();
    assert_eq!(ra, rb);
    let v = "$1\r\nv\r\n".to_string();
    let nil = "$-1\r\n".to_string();
    assert_eq!(ra[0].as_ref().unwrap(), &vec!["+OK\r\n"; 4]);
    assert_eq!(
        ra[1].as_ref().unwrap(),
        &vec![v.clone(), nil.clone(), v.clone(), v.clone()]
    );
    assert_eq!(ra[2].as_ref().unwrap(), &vec![nil, v.clone(), v]);
    assert_eq!(a.marker(), b.marker());
    assert_eq!(a.marker().unwrap(), (3, t + 3000));

    let (pa, pb) = (
        ReadPool::connect(&ca.addr, 1).await.unwrap(),
        ReadPool::connect(&cb.addr, 1).await.unwrap(),
    );
    for cmd in [
        &["DEBUG", "DIGEST"][..],
        &["PEXPIRETIME", "d"],
        &["PEXPIRETIME", "c"],
        &["DBSIZE"],
        &["EXISTS", "a", "b", "c"],
    ] {
        assert_eq!(get(&pa, 0, cmd).await, get(&pb, 0, cmd).await, "{cmd:?}");
    }
    assert_eq!(
        get(&pa, 0, &["PEXPIRETIME", "d"]).await,
        format!(":{}\r\n", t + 600_000)
    );
    assert_eq!(get(&pa, 0, &["DBSIZE"]).await, ":2\r\n");
    assert_eq!(get(&pa, 0, &["EXISTS", "a", "b"]).await, ":0\r\n");
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn per_command_replies_and_resp3_bracket() {
    let c = backend();
    let t = now_ms();
    let values = vec![
        (
            0,
            entry(
                EntryKind::Cmd,
                0,
                t,
                0,
                &["k", "n", "l"],
                &[
                    &["SET", "k", "v"],
                    &["GET", "k"],
                    &["INCR", "n"],
                    &["LPUSH", "l", "x"],
                    &["INCR", "k"],
                    &["LPUSH", "k", "x"],
                ],
            ),
            false,
        ),
        (
            1,
            entry(EntryKind::Cmd, 1, t, 1, &["h"], &[&["HSET", "h", "f", "v"]]),
            false,
        ),
        (
            2,
            entry(EntryKind::Cmd, 2, t, 1, &["h"], &[&["HGETALL", "h"]]),
            true,
        ),
        (
            3,
            entry(EntryKind::Cmd, 3, t, 1, &["h"], &[&["HGETALL", "h"]]),
            false,
        ),
        (4, entry(EntryKind::Barrier, 4, t, 0, &["k"], &[]), false),
        (
            5,
            entry(EntryKind::Cmd, 5, t, 0, &[], &[&["GET", "k"]]),
            false,
        ),
    ];
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    assert_eq!(a.marker(), None);
    let out = a.apply_batch(&items(&values)).await.unwrap();
    assert_eq!(
        replies(&out[0]),
        [
            "+OK\r\n",
            "$1\r\nv\r\n",
            ":1\r\n",
            ":1\r\n",
            "-ERR value is not an integer or out of range\r\n",
            "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        ]
    );
    assert_eq!(replies(&out[1]), [":1\r\n"]);
    assert_eq!(replies(&out[2]), ["%1\r\n$1\r\nf\r\n$1\r\nv\r\n"]);
    assert_eq!(replies(&out[3]), ["*2\r\n$1\r\nf\r\n$1\r\nv\r\n"]);
    assert!(replies(&out[4]).is_empty());
    assert_eq!(replies(&out[5]), ["$1\r\nv\r\n"]);
    assert_eq!(a.marker(), Some((5, t)));

    // read pool: lazy SELECT, RESP2 and RESP3 sub-pools
    let pool = ReadPool::connect(&c.addr, 2).await.unwrap();
    assert_eq!(
        get(&pool, 1, &["HGETALL", "h"]).await,
        "*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
    );
    assert_eq!(get(&pool, 0, &["GET", "k"]).await, "$1\r\nv\r\n");
    let r3 = pool.exec(1, true, &argv(&["HGETALL", "h"])).await.unwrap();
    assert_eq!(&r3[..], b"%1\r\n$1\r\nf\r\n$1\r\nv\r\n");
    let mut seen = Vec::new();
    for _ in 0..6 {
        seen.push(get(&pool, 0, &["EXISTS", "k"]).await);
    }
    assert!(seen.iter().all(|s| s == ":1\r\n"));
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn refuses_backend_without_import_mode() {
    let c = start_private(false, &["--env-file", ENV_FILE]);
    match Applier::connect(c.addr(), true).await {
        Err(Error::Config(msg)) => {
            assert!(msg.contains("import-mode"), "{msg}");
            assert!(msg.contains("databases"), "{msg}");
        }
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("must refuse"),
    }
}

/// what both ways to open the applier say about a backend they refuse
async fn refusals(c: &Private) -> [String; 2] {
    fn refusal<T>(opened: Result<T, Error>) -> String {
        match opened {
            Err(Error::Config(msg)) => msg,
            Err(e) => panic!("wrong error: {e}"),
            Ok(_) => panic!("must refuse"),
        }
    }
    let mut admin = dial(c.addr()).await.unwrap();
    assert_eq!(
        &command(&mut admin, &["SET", "kept", "v"]).await[..],
        b"+OK\r\n"
    );
    let said = [
        refusal(Applier::connect(c.addr(), true).await),
        refusal(Applier::inspect(c.addr(), true).await),
    ];
    assert_eq!(&command(&mut admin, &["DEL", "kept"]).await[..], b":1\r\n");
    said
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn each_wrong_setting_is_refused_by_name() {
    let c = start_private(true, &["--env-file", ENV_FILE]);
    let mut admin = dial(c.addr()).await.unwrap();
    // databases cannot change at run time; refuses_backend_without_import_mode has it, and
    // a_process_that_was_started_with_a_wrong_setting_is_refused_by_name three more
    for (name, wrong, right) in [
        ("import-mode", "no", "yes"),
        ("maxmemory", "1000000000", "0"),
        ("locale-collate", "", "C"),
        ("locale-collate", "C.UTF-8", "C"),
        ("busy-reply-threshold", "5000", "0"),
        ("proto-max-bulk-len", "1048576", "536870912"),
        ("repl-diskless-sync", "no", "yes"),
        ("repl-diskless-sync-delay", "5", "0"),
        ("repl-diskless-load", "disabled", "flush-before-load"),
        ("acl-pubsub-default", "allchannels", "resetchannels"),
        ("hll-sparse-max-bytes", "4000", "3000"),
        ("notify-keyspace-events", "AKE", ""),
        ("save", "3600 1", ""),
        ("appendonly", "yes", "no"),
    ] {
        let mut set =
            async |value: &str| command(&mut admin, &["CONFIG", "SET", name, value]).await;
        assert_eq!(&set(wrong).await[..], b"+OK\r\n", "{name} {wrong}");
        for msg in refusals(&c).await {
            let required = if right.is_empty() { "\"\"" } else { right };
            assert_eq!(msg, format!("{name} is {wrong:?}, required {required}"));
        }
        assert_eq!(&set(right).await[..], b"+OK\r\n", "{name} {right}");
        Applier::connect(c.addr(), true).await.unwrap();
    }
}

/// the variants of glibc's math functions that the tests compare exist only on such a CPU
fn assert_host_has_fma(c: &Private) {
    let cpu = Command::new("docker")
        .args(["exec", c.id(), "cat", "/proc/cpuinfo"])
        .output()
        .expect("docker exec");
    let cpu = String::from_utf8_lossy(&cpu.stdout);
    let has = |flag| cpu.split_ascii_whitespace().any(|f| f == flag);
    assert!(
        has("fma") && has("avx2"),
        "NOT TESTED: the CPU of this docker host has no FMA and AVX2, so its backends give the \
         results of the profile with and without the variable. run this test on another host"
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_backend_without_the_environment_of_the_profile_is_refused_by_name() {
    let c = start_private(true, &[]);
    assert_host_has_fma(&c);
    for msg in refusals(&c).await {
        assert!(
            msg.contains("(14 of 14 math results differ)")
                && msg.contains("GLIBC_TUNABLES=glibc.cpu.hwcaps=-FMA,-FMA4"),
            "{msg}"
        );
    }
}

/// decisions section 2: under the profile a backend stores the same data whatever its CPU has left,
/// and without it another CPU stores other data
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn backends_of_the_profile_store_equal_data_on_different_cpus() {
    const FILL: &str = "math.randomseed(7) \
        local function r(a,b) return string.format('%.17g',a+(b-a)*math.random()) end \
        for i=1,6000 do redis.call('GEOADD','points',r(-180,180),r(-85,85),i) end \
        for i=1,9000 do redis.call('PFADD','hll:'..i%9,i*i) end";
    let limited = "GLIBC_TUNABLES=glibc.cpu.hwcaps=-FMA,-FMA4,-AVX2,-AVX,-SSE4_1,-SSE4_2,-SSSE3";
    let pinned = start_private(true, &["--env-file", ENV_FILE]);
    assert_host_has_fma(&pinned);
    let others = [
        start_private(true, &["-e", limited]),
        start_private(true, &[]),
    ];
    Applier::connect(others[0].addr(), true).await.unwrap();

    let mut digests = Vec::new();
    for c in [&pinned, &others[0], &others[1]] {
        let mut conn = dial(c.addr()).await.unwrap();
        let mut run = async |args: &[&str]| {
            let reply = command(&mut conn, args).await;
            assert!(!reply.starts_with(b"-"), "{args:?}: {reply:?}");
            reply
        };
        run(&["EVAL", FILL, "0"]).await;
        let (mut geo, mut math, mut members) = (Vec::new(), Vec::new(), Vec::new());
        for i in 0..60 {
            let (lon, lat) = (
                (i * 17 % 340 - 170).to_string(),
                (i * 7 % 160 - 80).to_string(),
            );
            let radius = (900 + 50 * i).to_string();
            let search = ["FROMLONLAT", &lon, &lat, "BYRADIUS", &radius, "km"];
            let keys = ["dist", "radius", "member"].map(|k| format!("{k}:{i}"));
            let near = ["GEORADIUS", "points", &lon, &lat, &radius, "km"];
            let by_member = ["GEORADIUSBYMEMBER", "points", &radius, &radius, "km"];
            let store = ["GEOSEARCHSTORE", &keys[0], "points"];
            run(&[&store[..], &search, &["STOREDIST"]].concat()).await;
            run(&[&near[..], &["STOREDIST", &keys[1]]].concat()).await;
            run(&[&by_member[..], &["STOREDIST", &keys[2]]].concat()).await;
            geo.extend(keys);
            // the distance decides only who is stored
            let nearest = format!("nearest:{i}");
            let store = ["GEOSEARCHSTORE", &nearest, "points"];
            run(&[&store[..], &search, &["ASC", "COUNT", "25"]].concat()).await;
            members.push(nearest);
        }
        for i in 0..9 {
            // PFCOUNT keeps its estimate in the key
            let (hll, all) = (format!("hll:{i}"), format!("merged:{i}"));
            run(&["PFCOUNT", &hll]).await;
            run(&["PFMERGE", &all, &hll, "hll:0"]).await;
            run(&["PFCOUNT", &all]).await;
            members.extend([hll, all]);
        }
        for (call, _) in PROFILE_MATH {
            // every function takes a number below 1, and a second one or ignores it
            let function = &call[..call.find('(').unwrap()];
            let script = format!(
                "math.randomseed(7) local t={{{call}}} \
                 for i=2,20000 do t[i]={function}(math.random(),0.1) end \
                 for i,v in ipairs(t) do t[i]=string.format('%.17g',v) end \
                 redis.call('SET',KEYS[1],table.concat(t,' '))"
            );
            run(&["EVAL", &script, "1", function]).await;
            math.push(function.to_string());
        }
        let mut digest = async |keys: &[String]| {
            let keys = keys.iter().map(String::as_str);
            run(&["DEBUG", "DIGEST-VALUE"]
                .into_iter()
                .chain(keys)
                .collect::<Vec<_>>())
            .await
        };
        let parts = [
            digest(&geo).await,
            digest(&math).await,
            digest(&members).await,
        ];
        digests.push((run(&["DEBUG", "DIGEST"]).await, parts));
    }
    assert_eq!(digests[0], digests[1], "another CPU under the profile");
    let (pinned, unset) = (&digests[0], &digests[2]);
    assert_ne!(pinned.0, unset.0);
    assert_ne!(
        pinned.1[0], unset.1[0],
        "stored distances without the profile"
    );
    let values = |reply| -> Vec<Vec<u8>> {
        let parts = split_array(reply).unwrap();
        parts.into_iter().map(<[u8]>::to_vec).collect()
    };
    let (pinned, unset) = (values(&pinned.1[1]), values(&unset.1[1]));
    for (i, (call, _)) in PROFILE_MATH.iter().enumerate() {
        assert_ne!(pinned[i], unset[i], "{call} without the profile");
    }
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn aborted_transaction_mid_batch_forces_rebuild() {
    let c = backend();
    let t0 = now_ms();
    // the fault is modelled as transient (a queue-time refusal such as OOM or MISCONF): the first
    // attempt carries a wrong-arity command in slot 1, the replay applies the intended log
    let faulty = vec![
        logged(0, t0, false),
        logged(1, t0, true),
        logged(2, t0, false),
    ];
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    match a.apply_batch(&items(&faulty)).await {
        Err(Error::NeedsRebuildAt { slot: 1, reason }) => eprintln!("needs rebuild: {reason}"),
        other => panic!("expected NeedsRebuild: {other:?}"),
    }
    assert!(matches!(a.apply_batch(&[]).await, Err(Error::Poisoned)));
    // replies may still be unread on this connection: only a new one may flush
    assert!(matches!(a.rebuild_backend().await, Err(Error::Poisoned)));
    drop(a);

    // slot 2 committed after the aborted slot 1, so the batch is still pending
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(
        get(&pool, 16, &["GET", "__vr:applied"]).await,
        bulk("pending")
    );
    assert_eq!(
        get(&pool, 0, &["LRANGE", "log", "0", "-1"]).await,
        "*2\r\n$1\r\n0\r\n$1\r\n2\r\n"
    );
    match Applier::connect(&c.addr, true).await {
        Err(Error::NeedsRebuild(why)) => assert!(why.contains("pending"), "{why}"),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("a pending marker must refuse the connect"),
    }

    let mut b = rebuilt(&c.addr).await;
    assert_eq!(b.marker(), None);
    assert_eq!(get(&pool, 0, &["DBSIZE"]).await, ":0\r\n");
    assert_eq!(get(&pool, 16, &["DBSIZE"]).await, ":0\r\n");
    let good = vec![
        logged(0, t0, false),
        logged(1, t0, false),
        logged(2, t0, false),
    ];
    let out = b.apply_batch(&items(&good)).await.unwrap();
    assert_eq!(slots(&out), [(0, true), (1, true), (2, true)]);
    assert_eq!(
        get(&pool, 0, &["LRANGE", "log", "0", "-1"]).await,
        "*3\r\n$1\r\n0\r\n$1\r\n1\r\n$1\r\n2\r\n"
    );
    assert_eq!(get(&pool, 0, &["DBSIZE"]).await, ":1\r\n");
    assert_eq!(
        get(&pool, 16, &["GET", "__vr:applied"]).await,
        bulk(&format!("2 {}", t0 + 2))
    );
    drop(b);
    let again = Applier::connect(&c.addr, true).await.unwrap();
    assert_eq!(again.marker(), Some((2, t0 + 2)));
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn failed_tail_is_retryable_across_reconnect() {
    let c = backend();
    let t0 = now_ms();
    // slots 0 and 2 commit, slot 1 is a noop, slot 3 is refused at queue time and nothing follows it
    let first = vec![
        logged(0, t0, false),
        (1, Value::Noop, false),
        logged(2, t0, false),
        logged(3, t0, true),
    ];
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    match a.apply_batch(&items(&first)).await {
        Err(Error::Retryable {
            reason,
            applied,
            failed_slot,
            last_attempted_slot,
        }) => {
            assert!(reason.contains("slot 3"), "{reason}");
            assert_eq!(failed_slot, Some(3));
            assert_eq!(last_attempted_slot, Some(3));
            assert_eq!(slots(&applied), [(0, true), (1, false), (2, true)]);
        }
        other => panic!("expected Retryable: {other:?}"),
    }
    assert!(matches!(a.apply_batch(&[]).await, Err(Error::Poisoned)));
    drop(a);

    let mut b = Applier::connect(&c.addr, true).await.unwrap();
    assert_eq!(b.marker(), Some((2, t0 + 2)));
    // replay from the batch start with the transient fault gone, plus later slots
    let second = vec![
        logged(0, t0, false),
        (1, Value::Noop, false),
        logged(2, t0, false),
        logged(3, t0, false),
        (4, Value::Noop, false),
        logged(5, t0, false),
    ];
    let out = b.apply_batch(&items(&second)).await.unwrap();
    assert_eq!(
        slots(&out),
        [
            (0, false),
            (1, false),
            (2, false),
            (3, true),
            (4, false),
            (5, true)
        ]
    );
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(
        get(&pool, 0, &["LRANGE", "log", "0", "-1"]).await,
        "*4\r\n$1\r\n0\r\n$1\r\n2\r\n$1\r\n3\r\n$1\r\n5\r\n"
    );
    assert_eq!(
        get(&pool, 16, &["GET", "__vr:applied"]).await,
        bulk(&format!("5 {}", t0 + 5))
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn lost_pending_reply_sends_no_data_mutations() {
    let c = backend();
    let t0 = now_ms();
    let values = [logged(0, t0, false)];
    let (proxy, dropped) = drop_reply(c.addr.clone(), b"SET").await;
    let mut a = Applier::connect(&proxy, true).await.unwrap();
    match a.apply_batch(&items(&values)).await {
        Err(Error::Retryable {
            applied,
            failed_slot,
            ..
        }) => {
            assert!(applied.is_empty());
            assert_eq!(failed_slot, None);
        }
        other => panic!("expected Retryable: {other:?}"),
    }
    assert_eq!(&dropped.await.unwrap()[..], b"+OK\r\n");

    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(get(&pool, 0, &["DBSIZE"]).await, ":0\r\n");
    assert!(matches!(
        Applier::connect(&c.addr, true).await,
        Err(Error::NeedsRebuild(_))
    ));
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn runtime_wrapper_failure_leaves_pending_even_with_lost_exec_reply() {
    let c = backend();
    let t0 = now_ms();
    // SELECT 99 queues and fails at EXEC; FLUSHDB and SET still run in the previously selected DB.
    let cmds: &[&[&str]] = &[&["FLUSHDB"], &["SET", "x", "1"]];
    let values = [(0, entry(EntryKind::Txn, 0, t0, 99, &[], cmds), false)];
    for lose_reply in [false, true] {
        drop(rebuilt(&c.addr).await);
        let (addr, dropped) = if lose_reply {
            let (addr, dropped) = drop_reply(c.addr.clone(), b"EXEC").await;
            (addr, Some(dropped))
        } else {
            (c.addr.clone(), None)
        };
        let mut a = Applier::connect(&addr, true).await.unwrap();
        let why = match (lose_reply, a.apply_batch(&items(&values)).await) {
            (true, Err(Error::NeedsRebuild(why))) => why,
            (false, Err(Error::NeedsRebuildAt { slot: 0, reason })) => reason,
            (_, found) => panic!("expected a rebuild with the available slot evidence: {found:?}"),
        };
        if let Some(dropped) = dropped {
            let reply = dropped.await.unwrap();
            assert!(reply.starts_with(b"*3\r\n-ERR "), "{reply:?}");
            assert!(reply.ends_with(b"+OK\r\n+OK\r\n"), "{reply:?}");
        } else {
            assert!(why.contains("wrapper step"), "{why}");
        }
        assert_eq!(a.marker(), None);

        let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
        assert_eq!(get(&pool, 0, &["GET", "x"]).await, bulk("1"));
        assert_eq!(
            get(&pool, 16, &["GET", "__vr:applied"]).await,
            bulk("pending")
        );
        assert!(matches!(
            Applier::connect(&c.addr, true).await,
            Err(Error::NeedsRebuild(_))
        ));
    }

    let mut b = rebuilt(&c.addr).await;
    let clean = [(0, entry(EntryKind::Txn, 0, t0, 1, &[], cmds), false)];
    assert_eq!(
        slots(&b.apply_batch(&items(&clean)).await.unwrap()),
        [(0, true)]
    );
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(get(&pool, 0, &["GET", "x"]).await, "$-1\r\n");
    assert_eq!(get(&pool, 1, &["GET", "x"]).await, bulk("1"));
    assert_eq!(
        Applier::connect(&c.addr, true).await.unwrap().marker(),
        Some((0, t0))
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn rebuild_fences_a_stale_transaction() {
    let c = backend();
    let mut stale = dial(&c.addr).await.unwrap();
    assert_eq!(
        &command(&mut stale, &["CLIENT", "SETNAME", "valkeyraft-applier"]).await[..],
        b"+OK\r\n"
    );
    assert_eq!(
        &command(&mut stale, &["CLIENT", "IMPORT-SOURCE", "ON"]).await[..],
        b"+OK\r\n"
    );
    assert_eq!(&command(&mut stale, &["MULTI"]).await[..], b"+OK\r\n");
    assert_eq!(
        &command(&mut stale, &["FLUSHALL", "SYNC"]).await[..],
        b"+QUEUED\r\n"
    );

    let t0 = now_ms();
    let mut a = rebuilt(&c.addr).await;
    assert_eq!(
        slots(
            &a.apply_batch(&items(&[logged(0, t0, false)]))
                .await
                .unwrap()
        ),
        [(0, true)]
    );

    // delayed EXEC must see EOF or reset, and cannot flush data after the rebuild
    if stale.write_all(b"EXEC\r\n").await.is_ok() {
        let mut reply = [0];
        let read = tokio::time::timeout(Duration::from_secs(60), stale.read(&mut reply))
            .await
            .unwrap();
        assert!(matches!(read, Ok(0)) || read.is_err(), "{read:?}");
    }
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(get(&pool, 0, &["LINDEX", "log", "0"]).await, bulk("0"));
    assert_eq!(
        Applier::connect(&c.addr, true).await.unwrap().marker(),
        Some((0, t0))
    );
}

/// a loading process says so to INFO, with its run id, and refuses to read the marker
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_loading_process_is_told_from_a_silent_one() {
    let c = backend();
    let run_id = rebuilt(&c.addr).await.run_id().await.unwrap();
    assert_eq!(loading_process(&c.addr).await.unwrap(), None);
    let mut raw = dial(&c.addr).await.unwrap();
    for setting in [
        // a load of about 3 s with repeated chances to run commands
        &["DEBUG", "POPULATE", "2000"][..],
        &["CONFIG", "SET", "key-load-delay", "1500"],
        &[
            "CONFIG",
            "SET",
            "loading-process-events-interval-bytes",
            "1024",
        ],
    ] {
        assert_eq!(&command(&mut raw, setting).await[..], b"+OK\r\n");
    }
    let reload = tokio::spawn(async move { command(&mut raw, &["DEBUG", "RELOAD"]).await });
    let begin = std::time::Instant::now();
    while loading_process(&c.addr).await.unwrap().is_none() {
        assert!(
            begin.elapsed() < Duration::from_secs(60),
            "never seen loading"
        );
    }
    assert_eq!(loading_process(&c.addr).await.unwrap(), Some(run_id));
    let refused = published_marker(&c.addr).await;
    assert!(matches!(refused, Err(Error::Loading)), "{refused:?}");
    // the script that checks the execution profile
    let mut other = dial(&c.addr).await.unwrap();
    let refused = command(&mut other, &["EVAL_RO", "return 1", "0"]).await;
    assert!(refused.starts_with(b"-LOADING "), "{refused:?}");
    assert_eq!(&reload.await.unwrap()[..], b"+OK\r\n");
    assert_eq!(loading_process(&c.addr).await.unwrap(), None);
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn legacy_and_inconsistent_markers_require_rebuild() {
    let c = backend();
    let mut raw = dial(&c.addr).await.unwrap();
    assert_eq!(&command(&mut raw, &["SELECT", "16"]).await[..], b"+OK\r\n");
    for (mutation, expected_reply) in [
        (&["SET", "__vr:applied", "0 100"][..], &b"+OK\r\n"[..]),
        (
            &["MSET", "__vr:applied", "1 100", "__vr:verified", "0 100"],
            b"+OK\r\n",
        ),
        (&["DEL", "__vr:applied"], b":1\r\n"),
        (&["SET", "untracked", "1"], b"+OK\r\n"),
        (&["DEL", "__vr:verified"], b":1\r\n"),
    ] {
        assert_eq!(&command(&mut raw, mutation).await[..], expected_reply);
        assert!(matches!(
            Applier::connect(&c.addr, true).await,
            Err(Error::NeedsRebuild(_))
        ));
        // only without both keys is the marker gone
        let published = published_marker(&c.addr).await;
        if mutation[1] == "__vr:verified" {
            assert_eq!(published.unwrap(), None);
        } else {
            assert!(matches!(published, Err(Error::Backend(_))));
        }
    }
    let mut applier = rebuilt(&c.addr).await;
    assert_eq!(applier.marker(), None);
    for slot in 0..2 {
        assert_eq!(
            slots(
                &applier
                    .apply_batch(&items(&[logged(slot, 100, false)]))
                    .await
                    .unwrap()
            ),
            [(slot, true)]
        );
        // does not cut off the applier, which goes on
        let published = published_marker(&c.addr).await.unwrap();
        assert_eq!(published, Some((slot, 100 + slot)));
    }
    assert_eq!(
        Applier::connect(&c.addr, true).await.unwrap().marker(),
        Some((1, 101))
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn blocking_entries_keep_reply_positions_and_reap_boundaries_without_a_receiver() {
    let t = now_ms();
    let due = t.to_string();
    let later = (t + 1).to_string();
    let log = [
        (
            0,
            entry(
                EntryKind::Cmd,
                0,
                t + 10,
                0,
                &["a"],
                &[&["RPUSH", "a", "old"]],
            ),
            false,
        ),
        (
            1,
            bounded(
                entry(
                    EntryKind::Txn,
                    1,
                    t,
                    0,
                    &["a", "b", "dst", "s"],
                    &[
                        &["PEXPIREAT", "a", &due],
                        &["XREAD", "BLOCK", "0", "STREAMS", "s", "$"],
                        &["BLPOP", "a", "0"],
                        &["RPUSH", "b", "one", "two"],
                        &["PEXPIREAT", "b", &later],
                        &["BLMOVE", "b", "dst", "LEFT", "RIGHT", "0"],
                        &["WAIT", "1", "0"],
                        &["LLEN", "b"],
                    ],
                ),
                &[
                    (1, &["s"]),
                    (2, &["a"]),
                    (3, &["b"]),
                    (4, &["b"]),
                    (5, &["b", "dst"]),
                    (7, &["b"]),
                ],
            ),
            false,
        ),
        (
            2,
            entry(
                EntryKind::Cmd,
                2,
                t + 10,
                0,
                &["dst"],
                &[&["BLPOP", "dst", "0"]],
            ),
            false,
        ),
    ];
    for capture in [true, false] {
        let container = backend();
        let mut applier = Applier::connect(&container.addr, true).await.unwrap();
        let mut batch = items(&log);
        for item in &mut batch {
            item.reply_resp3 = capture.then_some(false);
        }
        let out = applier.apply_batch(&batch[..2]).await.unwrap();
        let pool = ReadPool::connect(&container.addr, 1).await.unwrap();
        assert_eq!(get(&pool, 0, &["LINDEX", "dst", "0"]).await, bulk("one"));
        assert_eq!(get(&pool, 0, &["EXISTS", "a", "b"]).await, ":0\r\n");
        let served = applier.apply_batch(&batch[2..]).await.unwrap();
        if capture {
            assert_eq!(
                replies(&out[1]),
                [
                    ":1\r\n",
                    "*-1\r\n",
                    "*-1\r\n",
                    ":2\r\n",
                    ":1\r\n",
                    "$3\r\none\r\n",
                    ":0\r\n",
                    ":1\r\n"
                ]
            );
            assert_eq!(replies(&served[0]), ["*2\r\n$3\r\ndst\r\n$3\r\none\r\n"]);
        } else {
            assert!(
                out.iter()
                    .chain(&served)
                    .all(|applied| replies(applied).is_empty())
            );
        }
        assert_eq!(applier.marker(), Some((2, t + 10)));
        assert_eq!(get(&pool, 0, &["DBSIZE"]).await, ":0\r\n");
    }
}

/// every command of a transaction observes expiry as valkey would (decisions A10): a deadline
/// the key had before the entry is judged at t_eff, one set inside the entry at the entry's ts_ms,
/// the instant its relative TTLs were normalised against; a deadline of 0 counts too
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn transaction_commands_observe_expiry() {
    let c = backend();
    let t = now_ms();
    let (at_t, at_t5) = (t.to_string(), (t + 5).to_string());
    let values = vec![
        (
            0,
            entry(
                EntryKind::Cmd,
                0,
                t,
                0,
                &["k", "p"],
                &[&["MSET", "k", "old", "p", "v"]],
            ),
            false,
        ),
        // MULTI; PEXPIRE k 0; SET k new NX; EXEC
        (
            1,
            bounded(
                entry(
                    EntryKind::Txn,
                    1,
                    t,
                    0,
                    &["k"],
                    &[&["PEXPIREAT", "k", &at_t], &["SET", "k", "new", "NX"]],
                ),
                &[(1, &["k"])],
            ),
            false,
        ),
        // moves t_eff to t + 10
        (
            2,
            entry(EntryKind::Cmd, 2, t + 10, 0, &["z"], &[&["SET", "z", "1"]]),
            false,
        ),
        // a deadline after the entry's ts_ms (t + 1) and before its t_eff (t + 10): the key
        // lives through the transaction, the reap after its last command removes it
        (
            3,
            bounded(
                entry(
                    EntryKind::Txn,
                    3,
                    t + 1,
                    0,
                    &["p"],
                    &[&["PEXPIREAT", "p", &at_t5], &["GET", "p"]],
                ),
                &[(1, &["p"])],
            ),
            false,
        ),
        // a transaction whose every command failed at the origin: ordered, nothing to run
        (4, entry(EntryKind::Txn, 4, t + 10, 0, &[], &[]), false),
        // MULTI; SET c 5 PX 5; INCR c; PEXPIRETIME c; EXEC at ts t, decided after t_eff t + 10
        (
            5,
            bounded(
                entry(
                    EntryKind::Txn,
                    5,
                    t,
                    0,
                    &["c"],
                    &[
                        &["SET", "c", "5", "PXAT", &at_t5],
                        &["INCR", "c"],
                        &["PEXPIRETIME", "c"],
                    ],
                ),
                &[(1, &["c"]), (2, &["c"])],
            ),
            false,
        ),
        // MULTI; SET g v PX 5; GET g; EXEC
        (
            6,
            bounded(
                entry(
                    EntryKind::Txn,
                    6,
                    t,
                    0,
                    &["g"],
                    &[&["SET", "g", "v", "PXAT", &at_t5], &["GET", "g"]],
                ),
                &[(1, &["g"])],
            ),
            false,
        ),
        // MULTI; PEXPIREAT k 0; SET k replacement NX; EXEC
        (
            7,
            bounded(
                entry(
                    EntryKind::Txn,
                    7,
                    t + 10,
                    0,
                    &["k"],
                    &[&["PEXPIREAT", "k", "0"], &["SET", "k", "replacement", "NX"]],
                ),
                &[(1, &["k"])],
            ),
            false,
        ),
        (
            8,
            entry(
                EntryKind::Cmd,
                8,
                t + 10,
                0,
                &["z"],
                &[&["PEXPIREAT", "z", "0"]],
            ),
            false,
        ),
    ];
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    let out = a.apply_batch(&items(&values)).await.unwrap();
    assert_eq!(replies(&out[1]), [":1\r\n", "+OK\r\n"]);
    assert_eq!(replies(&out[3]), [":1\r\n", "$1\r\nv\r\n"]);
    assert!(replies(&out[4]).is_empty());
    assert_eq!(
        replies(&out[5]),
        ["+OK\r\n", ":6\r\n", &format!(":{at_t5}\r\n")]
    );
    assert_eq!(replies(&out[6]), ["+OK\r\n", "$1\r\nv\r\n"]);
    assert_eq!(replies(&out[7]), [":1\r\n", "+OK\r\n"]);
    assert_eq!(replies(&out[8]), [":1\r\n"]);
    assert_eq!(a.marker(), Some((8, t + 10)));
    // p, c and g expired at t + 5 and z at 0: each was removed by the reap after its entry
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    assert_eq!(get(&pool, 0, &["GET", "k"]).await, bulk("replacement"));
    assert_eq!(get(&pool, 0, &["DBSIZE"]).await, ":1\r\n");
}

/// SORT reads the keys of BY and GET patterns, which its entry does not declare and so does not reap.
/// a node that applies the log after their deadlines stores the same lists: the applier's flagged
/// connection sees each of them until an entry of the log deletes it
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn sort_store_reads_undeclared_keys_the_same_after_their_deadline() {
    let (ca, cb) = (backend(), backend());
    let t = now_ms();
    let deadline = t + 8000;
    let at = deadline.to_string();
    let dying = ["w_1", "w_3", "o_2", "o_3"];
    let sorts = |slot: u64, ts: u64, kind: EntryKind, d: [&str; 3]| {
        let value = entry(
            kind,
            slot,
            ts,
            0,
            &["l", "s", d[0], d[1], d[2]],
            &[
                &[
                    "SORT", "l", "BY", "w_*", "GET", "#", "GET", "o_*", "STORE", d[0],
                ],
                &["SORT", "s", "BY", "nosort", "GET", "o_*", "STORE", d[1]],
                &[
                    "SORT", "s", "BY", "w_*", "DESC", "LIMIT", "0", "3", "STORE", d[2],
                ],
            ],
        );
        let boundaries: &[(u32, &[&str])] = &[(1, &["s", d[1]]), (2, &["s", d[2]])];
        (slot, bounded(value, boundaries), false)
    };
    let values = [
        (
            0,
            entry(
                EntryKind::Txn,
                0,
                t,
                0,
                &["l", "s"],
                &[
                    &["RPUSH", "l", "1", "2", "3", "4", "2"],
                    &["SADD", "s", "1", "2", "3", "4"],
                    &["SET", "w_1", "9", "PXAT", &at],
                    &["SET", "w_3", "1", "PXAT", &at],
                    &["SET", "w_4", "1"],
                    &["SET", "o_2", "two", "PXAT", &at],
                    &["SET", "o_3", "three", "PXAT", &at],
                    &["SET", "o_4", "four"],
                ],
            ),
            false,
        ),
        // before the deadline in log time, after it, and after the log has deleted the keys
        sorts(1, t + 10, EntryKind::Cmd, ["a1", "a2", "a3"]),
        sorts(2, deadline + 1000, EntryKind::Txn, ["b1", "b2", "b3"]),
        (
            3,
            entry(EntryKind::Reap, 3, deadline + 1000, 0, &dying, &[]),
            false,
        ),
        sorts(4, deadline + 1000, EntryKind::Cmd, ["c1", "c2", "c3"]),
    ];
    let mut a = Applier::connect(&ca.addr, true).await.unwrap();
    let out_a = a.apply_batch(&items(&values[..3])).await.unwrap();
    assert!(now_ms() < deadline, "the first node applied too late");
    let past = deadline + 200 - now_ms();
    tokio::time::sleep(Duration::from_millis(past)).await;
    let mut b = Applier::connect(&cb.addr, true).await.unwrap();
    let out_b = b.apply_batch(&items(&values[..3])).await.unwrap();
    for (a, b) in out_a.iter().zip(&out_b) {
        assert_eq!(replies(a), replies(b));
    }
    let (pa, pb) = (
        ReadPool::connect(&ca.addr, 1).await.unwrap(),
        ReadPool::connect(&cb.addr, 1).await.unwrap(),
    );
    assert_eq!(get(&pb, 0, &["GET", "o_2"]).await, "$-1\r\n", "expired");
    a.apply_batch(&items(&values[3..])).await.unwrap();
    b.apply_batch(&items(&values[3..])).await.unwrap();

    let list = |parts: &[&str]| {
        let parts: String = parts.iter().map(|p| bulk(p)).collect();
        (parts.matches('$').count(), parts)
    };
    // a missing weight counts as 0, and equal weights fall back to the bytes of the element
    let seen = [
        list(&["2", "two", "2", "two", "3", "three", "4", "four", "1", ""]),
        list(&["", "two", "three", "four"]),
        list(&["1", "4", "3"]),
    ];
    let deleted = [
        list(&["1", "", "2", "", "2", "", "3", "", "4", "four"]),
        list(&["", "", "", "four"]),
        list(&["4", "3", "2"]),
    ];
    for (prefix, want) in [("a", &seen), ("b", &seen), ("c", &deleted)] {
        for (i, (n, want)) in want.iter().enumerate() {
            let key = format!("{prefix}{}", i + 1);
            for pool in [&pa, &pb] {
                assert_eq!(
                    get(pool, 0, &["LRANGE", &key, "0", "-1"]).await,
                    format!("*{n}\r\n{want}"),
                    "{key}"
                );
            }
        }
    }
    let digest = ["DEBUG", "DIGEST"];
    assert_eq!(get(&pa, 0, &digest).await, get(&pb, 0, &digest).await);
}

/// inline requests split like valkey 9.2.2 sdsnsplitargs on the pinned amd64 image: a raw 0xff
/// byte reads as the char -1 there and is dropped wherever it is taken literally; \xff keeps it
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn inline_arguments_split_like_valkey() {
    let c = start_private(false, &["--env-file", ENV_FILE]);
    let mut s = dial(c.addr()).await.unwrap();
    for line in [
        &b"SET a\xffb 1\r\n"[..],
        b"SET \"c\xffd\" 1\r\n",
        b"SET \"e\\\xfff\" 1\r\n",
        b"SET 'g\xffh' 1\r\n",
        b"SET \xff 1\r\n",
        b"SET \"i\\xffj\" 1\r\n",
        b"SET \x80\xfe 1\r\n",
    ] {
        let (argv, _) = parse_request(line).unwrap().unwrap();
        s.write_all(line).await.unwrap();
        assert_eq!(
            &next_frame(&mut s, &mut BytesMut::new()).await[..],
            b"+OK\r\n",
            "{line:?}"
        );
        let mut want = BytesMut::new();
        encode::array_header(&mut want, 1);
        encode::bulk(&mut want, &argv[1]);
        assert_eq!(
            command(&mut s, &["KEYS", "*"]).await,
            want.freeze(),
            "{line:?}"
        );
        assert_eq!(&command(&mut s, &["FLUSHALL"]).await[..], b"+OK\r\n");
    }
}

async fn pinned(addr: &str, resp3: bool) -> Pinned {
    let mut pin = Pinned::connect(addr).await.unwrap();
    if resp3 {
        exchange(&mut pin, &[&["HELLO", "3"]]).await;
    }
    pin
}

/// every frame a pinned connection received before the barrier after `cmds`
async fn exchange(pin: &mut Pinned, cmds: &[&[&str]]) -> Vec<String> {
    let cmds: Vec<Vec<Bytes>> = cmds.iter().map(|c| argv(c)).collect();
    let refs: Vec<&[Bytes]> = cmds.iter().map(Vec::as_slice).collect();
    let barrier = pin.send(&refs).await.unwrap();
    let mut frames = Vec::new();
    loop {
        let step = tokio::time::timeout(Duration::from_secs(60), pin.step())
            .await
            .expect("barrier reply")
            .unwrap();
        let frame = match step {
            Step::Frame(frame) => frame,
            Step::Full { wanted, .. } => {
                pin.grow(wanted);
                continue;
            }
        };
        if barrier.matches(&frame) {
            return frames;
        }
        frames.push(String::from_utf8_lossy(&frame).into_owned());
    }
}

/// A long command can close the receive window. The pipeline still ends on the same connection.
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_full_pipeline_survives_a_sleep_longer_than_the_keepalive_probes() {
    let c = backend();
    let mut pin = pinned(&c.addr, false).await;
    let id = pin.client_id();
    let key = "x".repeat(1024 * 1024);
    let exists = ["EXISTS", key.as_str()];
    let mut cmds: Vec<&[&str]> = vec![&["DEBUG", "SLEEP", "30"]];
    cmds.extend(std::iter::repeat_n(exists.as_slice(), 16));
    cmds.push(&["CLIENT", "ID"]);
    let replies = exchange(&mut pin, &cmds).await;
    assert_eq!(replies[0], "+OK\r\n");
    assert_eq!(replies[1..17], [":0\r\n"; 16]);
    assert_eq!(replies[17], format!(":{id}\r\n"));
}

/// B4: a connection that its client gave up is as new after a reset, in RESP2 and in database 0: the
/// backend knows no subscription of it, and what was on its way to the client is gone
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_reset_connection_is_as_new() {
    let c = backend();
    let mut admin = dial(&c.addr).await.unwrap();
    for resp3 in [false, true] {
        let mut pin = pinned(&c.addr, resp3).await;
        let (id, names) = (pin.client_id(), ["SUBSCRIBE", "c", "d"]);
        exchange(&mut pin, &[&["SELECT", "3"], &names, &["PSUBSCRIBE", "c*"]]).await;
        exchange(&mut pin, &[&["SSUBSCRIBE", "s"]]).await;
        let publish = command(&mut admin, &["PUBLISH", "c", "m"]).await;
        assert_eq!(&publish[..], b":2\r\n");
        pin.reset().await.unwrap();
        assert!(pin.is_idle());
        let publish = command(&mut admin, &["PUBLISH", "c", "m"]).await;
        assert_eq!(&publish[..], b":0\r\n");
        let channels = command(&mut admin, &["PUBSUB", "SHARDCHANNELS"]).await;
        assert_eq!(&channels[..], b"*0\r\n");
        let info = exchange(&mut pin, &[&["CLIENT", "INFO"]]).await;
        for field in [format!("id={id} "), " db=0 ".into(), " resp=2 ".into()] {
            assert!(info[0].contains(&field), "{field}: {info:?}");
        }
        command(&mut admin, &["CLIENT", "KILL", "ID", &id.to_string()]).await;
        // the runtime has no turn in which it could learn of the end
        for _ in 0..12_000 {
            if !pin.is_idle() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!pin.is_idle(), "closed by the backend");
        assert!(pin.reset().await.is_err());
    }
}

/// a RESP2 array or RESP3 push of bulk strings, with an optional trailing integer
fn agg(kind: char, parts: &[&str], count: Option<i64>) -> String {
    let n = parts.len() + usize::from(count.is_some());
    let mut s = format!("{kind}{n}\r\n");
    for p in parts {
        s += &bulk(p);
    }
    if let Some(c) = count {
        s += &format!(":{c}\r\n");
    }
    s
}

/// decisions B4 and probes A10, B2, B3: a PUBLISH applied inside MULTI on the flagged connection
/// reaches pinned subscribers at EXEC, in apply order, and the barrier of a pinned connection
/// orders those pushes before the reply of a later read; RESP2 and RESP3 forms
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn pinned_subscribers_receive_applied_publishes_in_order() {
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut p2 = Pinned::connect(&c.addr).await.unwrap();
    let mut p3 = pinned(&c.addr, true).await;
    assert_eq!(
        exchange(&mut p3, &[&["UNSUBSCRIBE"]]).await,
        [">3\r\n$11\r\nunsubscribe\r\n_\r\n:0\r\n"]
    );
    assert_eq!(
        exchange(&mut p2, &[&["SUBSCRIBE", "c"]]).await,
        [agg('*', &["subscribe", "c"], Some(1))]
    );
    assert_eq!(
        exchange(
            &mut p3,
            &[
                &["SUBSCRIBE", "c"],
                &["PSUBSCRIBE", "c*"],
                &["SSUBSCRIBE", "s"]
            ]
        )
        .await,
        [
            agg('>', &["subscribe", "c"], Some(1)),
            agg('>', &["psubscribe", "c*"], Some(2)),
            agg('>', &["ssubscribe", "s"], Some(1)),
        ]
    );
    let t = now_ms();
    let txn = entry(
        EntryKind::Txn,
        0,
        t,
        0,
        &["k"],
        &[
            &["PUBLISH", "c", "m1"],
            &["SET", "k", "v"],
            &["PUBLISH", "c", "m2"],
            &["SPUBLISH", "s", "m3"],
            &["PUBLISH", "nobody", "m4"],
        ],
    );
    let out = applier
        .apply_batch(&items(&[(0, txn, false)]))
        .await
        .unwrap();
    // the origin's reply is its own receiver count: a channel and a matching pattern count twice
    assert_eq!(
        replies(&out[0]),
        [":3\r\n", "+OK\r\n", ":3\r\n", ":1\r\n", ":0\r\n"]
    );
    assert_eq!(
        exchange(&mut p3, &[&["GET", "k"]]).await,
        [
            agg('>', &["message", "c", "m1"], None),
            agg('>', &["pmessage", "c*", "c", "m1"], None),
            agg('>', &["message", "c", "m2"], None),
            agg('>', &["pmessage", "c*", "c", "m2"], None),
            agg('>', &["smessage", "s", "m3"], None),
            bulk("v"),
        ]
    );
    assert_eq!(
        exchange(&mut p2, &[]).await,
        [
            agg('*', &["message", "c", "m1"], None),
            agg('*', &["message", "c", "m2"], None),
        ]
    );
    // a subscribed RESP2 connection answers PING with an array
    assert_eq!(
        exchange(&mut p2, &[&["PING"]]).await,
        [agg('*', &["pong", ""], None)]
    );
    // HELLO 2 on a subscribed RESP3 connection: its reply, then RESP2 messages
    let frames = exchange(&mut p3, &[&["HELLO", "2"]]).await;
    assert_eq!(frames.len(), 1);
    assert!(frames[0].starts_with('*'), "{frames:?}");
    let publish = entry(EntryKind::Cmd, 1, t + 1, 0, &[], &[&["PUBLISH", "c", "m5"]]);
    let out = applier
        .apply_batch(&items(&[(1, publish, false)]))
        .await
        .unwrap();
    assert_eq!(replies(&out[0]), [":3\r\n"]);
    assert_eq!(
        exchange(&mut p3, &[]).await,
        [
            agg('*', &["message", "c", "m5"], None),
            agg('*', &["pmessage", "c*", "c", "m5"], None),
        ]
    );
    // a subscribed RESP2 connection refuses a read
    let refused = exchange(&mut p3, &[&["GET", "k"]]).await;
    assert!(
        refused[0].starts_with("-ERR Can't execute 'get'"),
        "{refused:?}"
    );
    // RESET leaves the subscribed state
    assert_eq!(exchange(&mut p3, &[&["RESET"]]).await, ["+RESET\r\n"]);
    assert_eq!(exchange(&mut p3, &[&["GET", "k"]]).await, [bulk("v")]);
}

/// the mark goes in front of what its entry publishes and behind what earlier entries of
/// the same batch published, a certified abort has one too, and its receiver count tells a connection
/// that is gone
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_mark_divides_the_messages_of_a_batch() {
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut pin = pinned(&c.addr, true).await;
    exchange(&mut pin, &[&["SSUBSCRIBE", "private"], &["SUBSCRIBE", "c"]]).await;
    let t = now_ms();
    let publish = |m: &str| entry(EntryKind::Cmd, 1, t, 0, &[], &[&["PUBLISH", "c", m]]);
    let twice: &[&[&str]] = &[&["PUBLISH", "c", "own1"], &["PUBLISH", "c", "own2"]];
    let values = [
        publish("before"),
        entry(EntryKind::Txn, 2, t, 0, &["k"], twice),
        publish("between"),
        entry(EntryKind::Txn, 3, t, 0, &["k"], twice),
        publish("after"),
    ];
    let mark = |message: &'static str| Mark {
        channel: Bytes::from_static(b"private"),
        message: Bytes::from_static(message.as_bytes()),
    };
    let (own, aborted) = (mark("own"), mark("aborted"));
    let mut batch: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(slot, value)| ApplyItem {
            slot: slot as Slot,
            value,
            reply_resp3: Some(true),
            watch_aborted: false,
            mark: None,
        })
        .collect();
    batch[1].mark = Some(&own);
    batch[3].mark = Some(&aborted);
    batch[3].watch_aborted = true;
    let out = applier.apply_batch(&batch).await.unwrap();
    let marked = |out: &[ApplyOutcome]| -> Vec<i64> {
        out.iter()
            .map(|o| match o {
                ApplyOutcome::Applied { marked, .. } => *marked,
                ApplyOutcome::Skipped { .. } => -1,
                ApplyOutcome::ScriptRejected { slot, reason, .. } => {
                    panic!("script at slot {slot} rejected: {reason:?}")
                }
            })
            .collect()
    };
    assert_eq!(marked(&out), [0, 1, 0, 1, 0]);
    assert_eq!(replies(&out[1]), [":1\r\n", ":1\r\n"]);
    assert!(replies(&out[3]).is_empty());
    assert_eq!(
        exchange(&mut pin, &[]).await,
        [
            agg('>', &["message", "c", "before"], None),
            agg('>', &["smessage", "private", "own"], None),
            agg('>', &["message", "c", "own1"], None),
            agg('>', &["message", "c", "own2"], None),
            agg('>', &["message", "c", "between"], None),
            agg('>', &["smessage", "private", "aborted"], None),
            agg('>', &["message", "c", "after"], None),
        ]
    );
    drop(pin);
    let last = [(5, publish("nobody"), false)];
    let mut gone = items(&last);
    gone[0].mark = Some(&own);
    // the backend learns of the closed connection at its next turn of the event loop
    tokio::time::sleep(Duration::from_secs(1)).await;
    let out = applier.apply_batch(&gone).await.unwrap();
    assert_eq!(
        (marked(&out), replies(&out[0])),
        (vec![0], vec![":0\r\n".into()])
    );
}

/// B6: a subscriber that was disconnected is in no count of the next entry, though its side of the
/// connection is still open. the others are, and ids that are gone do no harm
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_disconnected_subscriber_is_counted_no_more() {
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut pins = Vec::new();
    for n in 0..20 {
        let mut pin = pinned(&c.addr, n % 2 == 0).await;
        exchange(&mut pin, &[&["SUBSCRIBE", "c"], &["SSUBSCRIBE", "c"]]).await;
        pins.push(pin);
    }
    let ids: Vec<i64> = pins[1..].iter().map(Pinned::client_id).collect();
    let cmds: &[&[&str]] = &[&["PUBLISH", "c", "m"], &["SPUBLISH", "c", "m"]];
    for (slot, count) in [(0, 20), (1, 1), (2, 1)] {
        if slot > 0 {
            applier.disconnect(&ids).await.unwrap();
        }
        let publish = entry(EntryKind::Txn, slot, now_ms(), 0, &[], cmds);
        let out = applier.apply_batch(&items(&[(slot, publish, false)])).await;
        let count = format!(":{count}\r\n");
        assert_eq!(replies(&out.unwrap()[0]), [count.clone(), count]);
    }
    assert_eq!(exchange(&mut pins[0], &[]).await.len(), 6);
}

/// B4 and B8: a background reap takes part in a batch of marked entries without a mark of its own, and
/// subscribers get nothing from it. a backend with keyspace notifications turned on, which no client
/// can do, sends those of the reap at the reap's place in the order
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_background_reap_has_its_place_among_the_messages() {
    let c = backend();
    let mut applier = Applier::connect(&c.addr, true).await.unwrap();
    let mut pin = pinned(&c.addr, true).await;
    let names = [
        ["SSUBSCRIBE", "private"],
        ["SUBSCRIBE", "c"],
        ["PSUBSCRIBE", "__keyspace@0__:*"],
    ];
    exchange(&mut pin, &names.each_ref().map(|args| &args[..])).await;
    let mut admin = dial(&c.addr).await.unwrap();
    let mark = Mark {
        channel: Bytes::from_static(b"private"),
        message: Bytes::from_static(b"mark"),
    };
    for (round, events) in ["", "KA"].into_iter().enumerate() {
        let set = ["CONFIG", "SET", "notify-keyspace-events", events];
        assert_eq!(&command(&mut admin, &set).await[..], b"+OK\r\n");
        let (t, first) = (now_ms(), 3 * round as Slot);
        let deadline = t.to_string();
        let own: &[&[&str]] = &[
            &["PUBLISH", "c", "own"],
            &["SET", "due", "v", "PXAT", &deadline],
        ];
        let after: &[&[&str]] = &[&["PUBLISH", "c", "after"]];
        let values = [
            entry(EntryKind::Txn, first, t, 0, &[], own),
            entry(EntryKind::Reap, first + 1, t, 0, &["due"], &[]),
            entry(EntryKind::Cmd, first + 2, t, 0, &[], after),
        ];
        let batch: Vec<_> = values
            .iter()
            .zip(first..)
            .map(|(value, slot)| ApplyItem {
                slot,
                value,
                reply_resp3: Some(false),
                watch_aborted: false,
                mark: (slot != first + 1).then_some(&mark),
            })
            .collect();
        let out = applier.apply_batch(&batch).await.unwrap();
        assert_eq!(replies(&out[1]), [format!("*1\r\n:{deadline}\r\n")]);
        assert!(matches!(out[1], ApplyOutcome::Applied { marked: 0, .. }));
        let marked = agg('>', &["smessage", "private", "mark"], None);
        let message = |m: &str| agg('>', &["message", "c", m], None);
        let event = |e: &str| {
            agg(
                '>',
                &["pmessage", "__keyspace@0__:*", "__keyspace@0__:due", e],
                None,
            )
        };
        let mut want = vec![marked.clone(), message("own"), marked, message("after")];
        if !events.is_empty() {
            want.splice(2..2, ["set", "expire", "del"].map(event));
        }
        assert_eq!(exchange(&mut pin, &[]).await, want);
    }
}

/// an ordered ACL call as the origin normalises it (decisions B6): the call, then its RESP encoding
/// appended to the ACL log in db 16
fn acl_entry(slot: Slot, t0: u64, call: &[&str]) -> (Slot, Value, bool) {
    let mut logged = BytesMut::new();
    encode::command(&mut logged, call);
    let logged = String::from_utf8(logged.to_vec()).unwrap();
    let push = ["RPUSH", "__vr:acl:log", logged.as_str()];
    let cmds: [&[&str]; 4] = [call, &["SELECT", "16"], &push, &["SELECT", "0"]];
    (
        slot,
        entry(EntryKind::Cmd, slot, t0 + slot, 0, &[], &cmds),
        false,
    )
}

/// the `vr:` lines of ACL LIST
async fn client_users(pool: &ReadPool) -> Vec<String> {
    let list = pool.exec(0, false, &argv(&["ACL", "LIST"])).await.unwrap();
    let text = String::from_utf8_lossy(&list).into_owned();
    let mut lines: Vec<String> = text
        .split("\r\n")
        .filter(|l| l.starts_with("user vr:"))
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

const HASH: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

/// a backend that lost its ACL users but kept its marker gets the same users from the replay,
/// including a deleted initial user and a failed call in the log (decisions B6, probes D6, D7)
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn acl_log_replay_reproduces_the_client_users() {
    let c = backend();
    let initial = vec![argv(&[
        "ACL",
        "SETUSER",
        "vr:default",
        "on",
        "nopass",
        "~*",
        "&*",
        "+@all",
    ])];
    let t0 = now_ms();
    let hash = format!("#{HASH}");
    let values = vec![
        acl_entry(
            0,
            t0,
            &["ACL", "SETUSER", "vr:alice", "on", &hash, "~k*", "+get"],
        ),
        acl_entry(1, t0, &["ACL", "SETUSER", "vr:alice", "badrule", "+set"]),
        acl_entry(2, t0, &["ACL", "DELUSER", "vr:default"]),
        acl_entry(
            3,
            t0,
            &["ACL", "SETUSER", "vr:bob", "on", "nopass", "+@all", "~*"],
        ),
        acl_entry(4, t0, &["ACL", "SETUSER", "vr:alice", "+set"]),
    ];
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    a.restore_acl(&initial).await.unwrap();
    let out = a.apply_batch(&items(&values)).await.unwrap();
    assert!(replies(&out[1])[0].starts_with("-ERR Error in ACL SETUSER modifier 'badrule'"));
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    let before = client_users(&pool).await;
    assert_eq!(before.len(), 2, "{before:?}");
    assert!(
        before[0].starts_with("user vr:alice on #")
            && before[0].ends_with("~k* resetchannels -@all +get +set")
    );
    assert!(before[1].starts_with("user vr:bob on nopass"));

    // ACL users do not survive a backend restart (probe D6): model the loss and a stray user
    drop(a);
    for cmd in [
        &["ACL", "DELUSER", "vr:alice", "vr:bob"][..],
        &["ACL", "SETUSER", "vr:default", "on", "nopass"],
        &["ACL", "SETUSER", "vr:ghost", "on"],
    ] {
        pool.exec(0, false, &argv(cmd)).await.unwrap();
    }
    let mut b = Applier::connect(&c.addr, true).await.unwrap();
    assert_eq!(b.marker(), Some((4, t0 + 4)), "the marker is retained");
    assert_eq!(b.restore_acl(&initial).await.unwrap(), values.len() as u64);
    assert_eq!(client_users(&pool).await, before);
    let users = pool.exec(0, false, &argv(&["ACL", "USERS"])).await.unwrap();
    assert!(
        users.windows(7).any(|w| w == b"default"),
        "the backend's own user stays"
    );

    // restoring again gives the same users, in one transaction: a password check on another
    // connection never sees alice missing; the retained entries are not applied again
    let stop = Arc::new(AtomicBool::new(false));
    let watcher = tokio::spawn({
        let (addr, stop) = (c.addr.clone(), stop.clone());
        async move {
            let run_id = process(&addr).await;
            let mut auth = AuthCheck::new(&addr);
            let (mut checks, mut refused) = (0, 0);
            while !stop.load(Ordering::Relaxed) {
                checks += 1;
                let judged = auth.check(&run_id, b"vr:alice", b"abc").await.unwrap();
                refused += usize::from(judged != Some(true));
            }
            (checks, refused)
        }
    });
    for _ in 0..20 {
        b.restore_acl(&initial).await.unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    let (checks, refused) = watcher.await.unwrap();
    assert!(checks > 0);
    assert_eq!(refused, 0, "a check saw a half-restored ACL");
    let out = b.apply_batch(&items(&values)).await.unwrap();
    assert!(
        out.iter()
            .all(|o| matches!(o, ApplyOutcome::Skipped { .. }))
    );
    assert_eq!(client_users(&pool).await, before);

    // a log entry the origin never writes is refused, not replayed
    drop(b);
    let mut admin = dial(&c.addr).await.unwrap();
    command(&mut admin, &["SELECT", "16"]).await;
    let mut forged = BytesMut::new();
    encode::command(&mut forged, &["ACL", "SETUSER", "default", "resetpass"]);
    let forged = String::from_utf8(forged.to_vec()).unwrap();
    command(&mut admin, &["RPUSH", "__vr:acl:log", &forged]).await;
    let mut d = Applier::connect(&c.addr, true).await.unwrap();
    assert!(matches!(
        d.restore_acl(&initial).await,
        Err(Error::NeedsRebuild(_))
    ));
    // the refusal leaves the connection usable: the flush and the next restore run on it (A9)
    d.rebuild_backend().await.unwrap();
    d.restore_acl(&initial).await.unwrap();
    assert_eq!(client_users(&pool).await.len(), initial.len());
}

/// the dedicated AUTH connection: right and wrong passwords, a disabled user, and a connection that
/// valkey closes when its current user is deleted (probe D4)
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn auth_check_survives_the_deletion_of_its_user() {
    let c = backend();
    let mut admin = dial(&c.addr).await.unwrap();
    let ok = Bytes::from_static(b"+OK\r\n");
    let hash = format!("#{HASH}");
    assert_eq!(
        command(&mut admin, &["ACL", "SETUSER", "vr:a", "on", &hash]).await,
        ok
    );
    assert_eq!(
        command(&mut admin, &["ACL", "SETUSER", "vr:b", "on", &hash]).await,
        ok
    );
    assert_eq!(
        command(&mut admin, &["ACL", "SETUSER", "vr:off", "off", &hash]).await,
        ok
    );
    let run_id = process(&c.addr).await;
    let mut auth = AuthCheck::new(&c.addr);
    let mut check = async |user: &[u8], password: &[u8]| {
        let judged = auth.check(&run_id, user, password).await.unwrap();
        judged.expect("the same process")
    };
    assert!(check(b"vr:a", b"abc").await);
    assert!(!check(b"vr:a", b"abd").await);
    assert!(!check(b"vr:nobody", b"abc").await);
    assert!(!check(b"vr:off", b"abc").await);
    assert!(check(b"vr:a", b"abc").await);
    assert_eq!(
        command(&mut admin, &["ACL", "DELUSER", "vr:a"]).await,
        Bytes::from_static(b":1\r\n")
    );
    // as above, and then this side has to learn of it
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(check(b"vr:b", b"abc").await, "reopened after the close");
    assert!(!check(b"vr:a", b"abc").await);
    let other = AuthCheck::new(&c.addr)
        .check("another", b"vr:b", b"abc")
        .await;
    assert_eq!(other.unwrap(), None);
}

/// the client lines of ACL LIST: roles and `vr:` users
async fn client_acl(pool: &ReadPool) -> Vec<String> {
    let list = pool.exec(0, false, &argv(&["ACL", "LIST"])).await.unwrap();
    let text = String::from_utf8_lossy(&list).into_owned();
    let mut lines: Vec<String> = text
        .split("\r\n")
        .filter(|l| l.starts_with("user vr:") || l.starts_with("role "))
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

/// roles are ordered ACL writes: the replay gives the roles of the log and their
/// assignment, and removes stray roles after the stray users that hold them
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn acl_log_replay_restores_roles() {
    let c = backend();
    let initial = vec![argv(&[
        "ACL",
        "SETUSER",
        "vr:default",
        "on",
        "nopass",
        "~*",
        "&*",
        "+@all",
    ])];
    let t0 = now_ms();
    let values = vec![
        acl_entry(0, t0, &["ACL", "SETROLE", "reader", "+get", "~r*"]),
        acl_entry(
            1,
            t0,
            &["ACL", "SETUSER", "vr:ru", "on", "nopass", "role=reader"],
        ),
        acl_entry(2, t0, &["ACL", "SETROLE", "writer", "+set"]),
        acl_entry(3, t0, &["ACL", "DELROLE", "writer"]),
        acl_entry(4, t0, &["ACL", "DELROLE", "reader"]),
    ];
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    a.restore_acl(&initial).await.unwrap();
    let out = a.apply_batch(&items(&values)).await.unwrap();
    assert!(replies(&out[4])[0].starts_with("-ERR Role 'reader' is assigned"));
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    let before = client_acl(&pool).await;
    assert_eq!(before.len(), 3, "{before:?}");
    assert!(before[0].starts_with("role reader "));
    assert!(before[2].starts_with("user vr:ru ") && before[2].contains("role=reader"));

    // lose the roles, and leave a stray role held by a stray user
    drop(a);
    for cmd in [
        &["ACL", "DELUSER", "vr:ru"][..],
        &["ACL", "DELROLE", "reader"],
        &["ACL", "SETROLE", "ghost", "+ping"],
        &["ACL", "SETUSER", "vr:ghost", "on", "role=ghost"],
    ] {
        let reply = pool.exec(0, false, &argv(cmd)).await.unwrap();
        assert!(!reply.starts_with(b"-"), "{cmd:?}");
    }
    let mut b = Applier::connect(&c.addr, true).await.unwrap();
    b.restore_acl(&initial).await.unwrap();
    assert_eq!(client_acl(&pool).await, before);
}

/// a stale role the backend refuses to delete (held by a backend user outside `vr:`,
/// which no rebuild removes) fails the restore instead of announcing it; once the role is free,
/// the restore succeeds
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_refused_cleanup_fails_the_restore() {
    let c = backend();
    let initial = vec![argv(&[
        "ACL",
        "SETUSER",
        "vr:default",
        "on",
        "nopass",
        "+@all",
    ])];
    let pool = ReadPool::connect(&c.addr, 1).await.unwrap();
    for cmd in [
        &["ACL", "SETROLE", "held", "+ping"][..],
        &["ACL", "SETUSER", "outsider", "off", "role=held"],
        &["ACL", "SETUSER", "vr:stale", "on", "nopass"],
    ] {
        let reply = pool.exec(0, false, &argv(cmd)).await.unwrap();
        assert!(!reply.starts_with(b"-"), "{cmd:?}");
    }
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    match a.restore_acl(&initial).await {
        Err(Error::Backend(reason)) => {
            assert!(reason.contains("did not remove"), "{reason}");
            assert!(
                reason.contains("is assigned to one or more users"),
                "{reason}"
            );
        }
        other => panic!("the restore announced success over a refused cleanup: {other:?}"),
    }
    let reply = pool
        .exec(0, false, &argv(&["ACL", "DELUSER", "outsider"]))
        .await
        .unwrap();
    assert_eq!(&reply[..], b":1\r\n");
    let mut b = Applier::connect(&c.addr, true).await.unwrap();
    b.restore_acl(&initial).await.unwrap();
    let roles = pool.exec(0, false, &argv(&["ACL", "ROLES"])).await.unwrap();
    assert_eq!(&roles[..], b"*0\r\n", "the stale role is gone");
    let users = pool.exec(0, false, &argv(&["ACL", "USERS"])).await.unwrap();
    let users = String::from_utf8_lossy(&users).into_owned();
    assert!(
        !users.contains("vr:stale") && users.contains("vr:default"),
        "{users}"
    );
}

/// every key of a client database with its deadline, through SCAN steps of `count`
async fn scan_all(reader: &mut FlaggedReader, db: u8, count: u32) -> Vec<(String, i64)> {
    let (mut cursor, mut found) = (0, Vec::new());
    loop {
        let (next, keys) = reader.scan(db, cursor, count).await.unwrap();
        found.extend(
            keys.into_iter()
                .map(|(key, deadline)| (String::from_utf8_lossy(&key).into_owned(), deadline)),
        );
        if next == 0 {
            found.sort_unstable();
            found.dedup();
            return found;
        }
        cursor = next;
    }
}

/// B8: the scan connection lists keys of every type past their deadline, changes nothing, refuses
/// db 16, and INFO keyspace names the client databases worth a scan
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_scan_connection_lists_expired_keys_and_changes_nothing() {
    let c = backend();
    let (t, past) = (now_ms(), (now_ms() - 5000).to_string());
    let writes: [&[&str]; 8] = [
        &["SET", "string", "v"],
        &["RPUSH", "list", "a", "b"],
        &["SADD", "set", "a", "b"],
        &["HSET", "hash", "f", "v"],
        &["ZADD", "zset", "1", "a"],
        &["XADD", "stream", "1-1", "f", "v"],
        &["PFADD", "hll", "a"],
        &["SETBIT", "bits", "7", "1"],
    ];
    let mut cmds: Vec<Vec<&str>> = writes.iter().map(|w| w.to_vec()).collect();
    cmds.extend(writes.iter().map(|w| vec!["PEXPIREAT", w[1], &past]));
    cmds.push(vec!["SET", "live", "v"]);
    let cmds: Vec<&[&str]> = cmds.iter().map(Vec::as_slice).collect();
    let many: Vec<String> = (0..1000).map(|i| format!("k{i}")).collect();
    let mut mset = vec!["MSET"];
    mset.extend(many.iter().flat_map(|k| [k.as_str(), "v"]));
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    // no declared keys: the entries leave their expired keys for the scan
    let values = vec![
        (0, entry(EntryKind::Cmd, 0, t, 3, &[], &cmds), false),
        (1, entry(EntryKind::Cmd, 1, t, 4, &[], &[&mset]), false),
    ];
    a.apply_batch(&items(&values)).await.unwrap();

    let mut probe = dial(&c.addr).await.unwrap();
    command(&mut probe, &["SELECT", "16"]).await;
    let far = (t + 600_000).to_string();
    let state = command(&mut probe, &["SET", "state", "v", "PXAT", &far]).await;
    assert_eq!(&state[..], b"+OK\r\n");
    let digest = command(&mut probe, &["DEBUG", "DIGEST"]).await;
    let mut reader = FlaggedReader::connect(&c.addr).await.unwrap();
    assert_eq!(reader.expiring_dbs().await.unwrap(), [3], "not 4, not 16");
    let mut want: Vec<(String, i64)> = writes
        .iter()
        .map(|w| (w[1].to_string(), past.parse().unwrap()))
        .collect();
    want.push(("live".into(), -1));
    want.sort_unstable();
    assert_eq!(scan_all(&mut reader, 3, 2).await, want);
    assert_eq!(scan_all(&mut reader, 4, 256).await.len(), 1000);
    assert!(reader.scan(16, 0, 10).await.is_err());
    assert!(reader.deadlines(16, &argv(&["x"])).await.is_err());
    assert_eq!(
        reader.deadlines(3, &argv(&["live", "none"])).await.unwrap(),
        [-1, -2],
        "a refused database leaves the connection usable"
    );
    assert_eq!(command(&mut probe, &["DEBUG", "DIGEST"]).await, digest);
    command(&mut probe, &["SELECT", "3"]).await;
    assert_eq!(&command(&mut probe, &["DBSIZE"]).await[..], b":9\r\n");
}

/// B8: what happens to a key between the scan and the apply decides, not the scan. the whole log,
/// replayed on a second backend after every deadline has passed, leaves the same state
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_stale_reap_deletes_only_keys_that_are_expired_at_its_slot() {
    let (ca, cb) = (backend(), backend());
    let t = now_ms();
    let (soon, later) = ((t + 10).to_string(), (t + 600_000).to_string());
    let scanned = [
        "expired",
        "renewed",
        "persisted",
        "extended",
        "recreated",
        "deleted",
        "renamed",
        "moved",
        "flushed",
        "swapped",
    ];
    let reap = |slot, db| {
        let value = entry(EntryKind::Reap, slot, t + 20, db, &scanned, &[]);
        (slot, value, false)
    };
    let cmd = |slot, at, db, cmds: &[&[&str]]| {
        (
            slot,
            entry(EntryKind::Cmd, slot, t + at, db, &[], cmds),
            false,
        )
    };
    let set: Vec<[&str; 5]> = scanned
        .iter()
        .map(|k| ["SET", k, "v", "PXAT", &soon])
        .collect();
    let set: Vec<&[&str]> = set.iter().map(|s| &s[..]).collect();
    let values = vec![
        // what a scan of db 1, 3 and 5 sees, all due at t + 10
        cmd(0, 0, 1, &set),
        cmd(1, 0, 3, &set),
        cmd(2, 0, 5, &set),
        // before the reaps are ordered
        cmd(
            3,
            5,
            1,
            &[
                &["SET", "renewed", "new"],
                &["PERSIST", "persisted"],
                &["PEXPIREAT", "extended", &later],
                &["DEL", "recreated"],
                &["SET", "recreated", "new", "PXAT", &later],
                &["DEL", "deleted"],
                &["RENAME", "renamed", "target"],
                &["MOVE", "moved", "2"],
            ],
        ),
        cmd(
            4,
            5,
            4,
            &[&["SET", "swapped", "other"], &["SWAPDB", "3", "4"]],
        ),
        cmd(5, 5, 5, &[&["FLUSHDB"], &["SET", "flushed", "new"]]),
        reap(6, 1),
        reap(7, 3),
        reap(8, 5),
        // repeated
        reap(9, 1),
    ];
    let mut a = Applier::connect(&ca.addr, true).await.unwrap();
    let out = a.apply_batch(&items(&values)).await.unwrap();
    let reaped: Vec<_> = out[6..].iter().map(replies).collect();
    // "expired", and the keys of db 1 that nothing touched since
    let untouched = format!("*3\r\n{}", format!(":{soon}\r\n").repeat(3));
    assert_eq!(
        reaped,
        [[untouched.as_str()], ["*0\r\n"], ["*0\r\n"], ["*0\r\n"]]
    );

    let mut reader = FlaggedReader::connect(&ca.addr).await.unwrap();
    let due = |key: &str| (key.to_string(), t as i64 + 10);
    let kept = |key: &str, deadline| (key.to_string(), deadline);
    assert_eq!(
        scan_all(&mut reader, 1, 100).await,
        [
            kept("extended", t as i64 + 600_000),
            kept("persisted", -1),
            kept("recreated", t as i64 + 600_000),
            kept("renewed", -1),
            due("target"),
        ]
    );
    assert_eq!(scan_all(&mut reader, 2, 100).await, [due("moved")]);
    assert_eq!(scan_all(&mut reader, 3, 100).await, [kept("swapped", -1)]);
    assert_eq!(scan_all(&mut reader, 4, 100).await.len(), scanned.len());
    assert_eq!(scan_all(&mut reader, 5, 100).await, [kept("flushed", -1)]);

    // one entry at a time, so no reap shares a batch with the writes before it
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut b = Applier::connect(&cb.addr, true).await.unwrap();
    for item in items(&values) {
        b.apply_batch(&[item]).await.unwrap();
    }
    assert_eq!(a.marker(), b.marker());
    assert_eq!(a.marker(), Some((9, t + 20)));
    let mut digests = Vec::new();
    for c in [&ca, &cb] {
        let mut stream = dial(&c.addr).await.unwrap();
        digests.push(command(&mut stream, &["DEBUG", "DIGEST"]).await);
    }
    assert_eq!(digests[0], digests[1]);
}

/// B8: a scan connection is used only after the applier found its published state behind the same
/// address; a backend that lost it needs recovery
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_applier_verifies_the_backend_it_published_to() {
    let c = backend();
    let mut a = Applier::connect(&c.addr, true).await.unwrap();
    a.verify().await.unwrap();
    a.apply_batch(&items(&[logged(0, now_ms(), false)]))
        .await
        .unwrap();
    a.verify().await.unwrap();
    a.apply_batch(&items(&[logged(1, now_ms(), false)]))
        .await
        .expect("verify leaves the applier usable");

    let mut other = dial(&c.addr).await.unwrap();
    command(&mut other, &["FLUSHALL"]).await;
    assert!(matches!(a.verify().await, Err(Error::NeedsRebuild(_))));
    command(
        &mut other,
        &["CLIENT", "KILL", "NAME", "valkeyraft-applier"],
    )
    .await;
    assert!(
        a.verify().await.is_err(),
        "the backend closed the connection"
    );
}

/// entries whose discarded reply carries data, so they are applied in windows of suppressed replies
fn suppressed_log(t0: u64, entries: u64) -> Vec<Value> {
    (0..entries)
        .map(|seq| {
            entry(
                EntryKind::Cmd,
                seq,
                t0,
                0,
                &["k"],
                &[&["GETEX", "k", "PERSIST"]],
            )
        })
        .collect()
}

/// a limit in bytes that no pair fits cuts each pair into two windows of one entry. such windows show
/// nothing about batches, so the failed window is not forgotten (decisions A9)
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn pairs_that_the_window_limit_cuts_heal_nothing() {
    let c = backend();
    let mut applier = rebuilt(&c.addr).await;
    let log = suppressed_log(now_ms(), 300);
    let mut batching = batching::Batching::default();
    assert_eq!(batching.confirmed(0..2), None);
    for (i, pair) in log.chunks(2).enumerate() {
        let items = unreceived(pair, 2 * i as Slot);
        let out = applier.apply_batch_within(&items, 1).await.unwrap();
        assert_eq!(out.len(), 2);
        batching.observe(&out);
    }
    assert_eq!(batching.limit(0, 20), 1, "the failed window is kept");
}

/// the window that each applied outcome names
fn windows(out: &[ApplyOutcome]) -> Vec<Slot> {
    out.iter()
        .filter_map(|outcome| match outcome {
            ApplyOutcome::Applied { window, .. } => Some(*window),
            ApplyOutcome::ScriptRejected { slot, .. } => Some(*slot),
            ApplyOutcome::Skipped { .. } => None,
        })
        .collect()
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn outcomes_name_the_window_that_carried_them() {
    let c = backend();
    let mut applier = rebuilt(&c.addr).await;
    let t0 = now_ms();
    let log = suppressed_log(t0, 517);
    let pair = |from: Slot| unreceived(&log[from as usize..from as usize + 2], from);
    let mut batching = batching::Batching::default();

    // a real pair in one window heals
    assert_eq!(batching.confirmed(0..2), None);
    for from in (0..256).step_by(2) {
        let out = applier.apply_batch(&pair(from)).await.unwrap();
        assert_eq!(windows(&out), [from, from]);
        batching.observe(&out);
    }
    assert_eq!(batching.limit(0, 20), 20);

    // single entries advance an active stretch, also those that the limit cut
    assert_eq!(batching.confirmed(0..2), None);
    assert_eq!(batching.confirmed(2..4), None);
    assert_eq!(batching.confirmed(4..6), Some(256));
    for from in (256..512).step_by(2) {
        let out = applier.apply_batch_within(&pair(from), 1).await.unwrap();
        assert_eq!(windows(&out), [from, from + 1]);
        assert_eq!(batching.observe(&out), from == 510);
    }

    // a native window, and a suppressed one that holds a captured EXEC
    let native = [logged(512, t0, false), logged(513, t0, false)];
    let out = applier.apply_batch(&items(&native)).await.unwrap();
    assert_eq!(windows(&out), [512, 512]);
    let captured = [logged(515, t0, false)];
    let mut mixed = unreceived(&log[514..515], 514);
    mixed.extend(items(&captured));
    let out = applier.apply_batch(&mixed).await.unwrap();
    assert_eq!(windows(&out), [514, 514]);

    // a native window that is refused at its first entry names nothing of its own: what is applied
    // in front of it belongs to the window before it
    let refused = [logged(517, t0, true)];
    let mut cut = unreceived(&log[516..517], 516);
    cut.extend(items(&refused));
    match applier.apply_batch_within(&cut, 1).await {
        Err(Error::Retryable {
            applied,
            failed_slot,
            last_attempted_slot,
            ..
        }) => {
            assert_eq!(windows(&applied), [516]);
            assert_eq!(failed_slot, Some(517));
            assert_eq!(last_attempted_slot, Some(517));
        }
        other => panic!("expected Retryable: {other:?}"),
    }
}
