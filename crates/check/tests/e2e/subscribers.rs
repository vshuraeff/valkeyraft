//! subscribers (decisions B4 and B6): the order of a client's own messages, channel
//! permissions and their revocation, each compared with a valkey container; a backend restarted under
//! a running node; and subscribers that do not read.

use std::time::Duration;

use redis::Value;
use tokio::io::AsyncReadExt;
use tokio::time::{Instant, sleep, timeout};
use valkeyraft_check::{
    client::{CallError, Client},
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT, Secret, Turn},
};

use super::auth::Native;
use super::fences::{pause_writes, unpause, wait_for_blocked_apply};
use super::pubsub::{F, MAX_PINNED, Raw, WAIT, query, subscribe};
use super::reap::reaped;
use super::start;

const ADMIN_PW: &str = "fixture-admin-7f3a";
const ALICE_PW: &str = "fixture-alice-91c2";

/// commands on one connection, each with every frame up to the reply of a PING after it
struct Script {
    raw: Raw,
    rows: Vec<(String, Vec<F>)>,
}

impl Script {
    async fn open(addr: &str, resp3: bool) -> Script {
        Script {
            raw: Raw::open(addr, resp3).await,
            rows: Vec::new(),
        }
    }

    async fn run(&mut self, args: &[&str]) {
        self.run_all(&[args]).await;
    }

    /// commands sent in one pipeline are one row
    async fn run_all(&mut self, cmds: &[&[&str]]) {
        for args in cmds {
            self.raw.send(args).await;
        }
        self.raw.send(&["PING", "end"]).await;
        let pong = F::Array(Some(vec![F::bulk("pong"), F::bulk("end")]));
        let mut frames = Vec::new();
        loop {
            match self.raw.frame().await {
                end if end == F::bulk("end") || end == pong => break,
                frame => frames.push(frame),
            }
        }
        let names: Vec<_> = cmds.iter().map(|args| args.join(" ")).collect();
        self.rows.push((names.join(", "), frames));
    }
}

fn same(valkey: Vec<(String, Vec<F>)>, node: Vec<(String, Vec<F>)>) {
    for (row, frames) in &valkey {
        println!("{row}: {frames:?}");
    }
    assert_eq!(valkey.len(), node.len());
    let differ: Vec<_> = valkey
        .iter()
        .zip(&node)
        .filter(|(valkey, node)| valkey != node)
        .map(|((row, valkey), (_, node))| format!("{row}: valkey {valkey:?}, node {node:?}"))
        .collect();
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// subscribed RESP3 clients that publish to their channels, while others publish there through
/// `others`
async fn own_messages_follow_the_reply(addr: &str, others: &[String]) {
    const CLIENTS: usize = 4;
    let mut subscribed = Vec::new();
    for _ in 0..CLIENTS {
        let mut c = Raw::open(addr, true).await;
        subscribe(&mut c, true, "SUBSCRIBE", "o:c", 1).await;
        subscribe(&mut c, true, "SSUBSCRIBE", "o:s", 1).await;
        subscribed.push(c);
    }
    let publishers: Vec<_> = others
        .iter()
        .enumerate()
        .map(|(i, addr)| {
            let mut p = Client::new(i, addr.clone());
            tokio::spawn(async move {
                let mut n = 0;
                loop {
                    for (cmd, channel) in [("PUBLISH", "o:c"), ("SPUBLISH", "o:s")] {
                        query(&mut p, &[cmd, channel, "other"]).await;
                    }
                    let due = format!("o:due:{i}:{n}");
                    query(&mut p, &["SET", &due, "v", "PX", "1"]).await;
                    n += 1;
                }
            })
        })
        .collect();
    let clients: Vec<_> = subscribed
        .into_iter()
        .enumerate()
        .map(|(id, c)| tokio::spawn(own_messages_of(id, c, addr.to_string())))
        .collect();
    for client in clients {
        client.await.expect("a subscribed client");
    }
    for p in publishers {
        assert!(!p.is_finished(), "a publisher stopped early");
        p.abort();
    }
}

/// the rounds of client `id`: each reply is followed at once by the client's own messages, in order
async fn own_messages_of(id: usize, mut c: Raw, addr: String) {
    const ROUNDS: usize = 10;
    let watched = format!("o:w:{id}");
    let mut pushes = Vec::new();
    let mut writer = Client::new(0, &addr);
    for j in 0..ROUNDS {
        let (one, two) = (format!("{id}:{j}:1"), format!("{id}:{j}:2"));
        let own = async |c: &mut Raw, want: &[&str], after: &str| {
            for want in want {
                let frame = c.frame().await;
                let message = frame.message().expect("a message").2;
                assert_eq!(message, *want, "{addr}: after the reply of {after}");
            }
        };
        c.reply(&["PUBLISH", "o:c", &one], &mut pushes).await;
        own(&mut c, &[&one], "PUBLISH").await;
        c.reply(&["SPUBLISH", "o:s", &one], &mut pushes).await;
        own(&mut c, &[&one], "SPUBLISH").await;
        c.reply(&["MULTI"], &mut pushes).await;
        c.reply(&["PUBLISH", "o:c", &one], &mut pushes).await;
        c.reply(&["SET", "o:k", &one], &mut pushes).await;
        c.reply(&["PUBLISH", "o:c", &two], &mut pushes).await;
        let exec = c.reply(&["EXEC"], &mut pushes).await;
        assert!(
            matches!(&exec, F::Array(Some(r)) if r.len() == 3),
            "{exec:?}"
        );
        own(&mut c, &[&one, &two], "EXEC").await;
        // aborted by WATCH: behind what was published before it, and nothing of its own
        c.reply(&["WATCH", &watched], &mut pushes).await;
        let earlier = format!("{id}:{j}:earlier");
        query(&mut writer, &["SET", &watched, &one]).await;
        query(&mut writer, &["PUBLISH", "o:c", &earlier]).await;
        c.reply(&["MULTI"], &mut pushes).await;
        c.reply(&["PUBLISH", "o:c", "never"], &mut pushes).await;
        assert_eq!(c.reply(&["EXEC"], &mut pushes).await, F::Null);
        let seen = |message: &str| pushes.iter().filter_map(F::message).any(|m| m.2 == message);
        assert!(seen(&earlier) && !seen("never"), "{addr}: aborted EXEC");
    }
    assert!(
        pushes.iter().filter_map(F::message).any(|m| m.2 == "other"),
        "{addr}: nobody else published meanwhile"
    );
}

/// subscribed and publishing: replies, confirmations and pushes frame by frame. `mode`: the ack mode
/// of the node's connection
async fn own_message_rows(addr: &str, resp3: bool, mode: Option<&str>) -> Vec<(String, Vec<F>)> {
    own_message_rows_on(
        Raw::open(addr, resp3).await,
        Raw::open(addr, false).await,
        resp3,
        mode,
    )
    .await
}

pub(super) async fn own_message_rows_on(
    raw: Raw,
    mut other: Raw,
    resp3: bool,
    mode: Option<&str>,
) -> Vec<(String, Vec<F>)> {
    let mut s = Script {
        raw,
        rows: Vec::new(),
    };
    if let Some(mode) = mode {
        s.raw.call(&["RING", "MODE", mode]).await;
    }
    for args in [
        ["UNSUBSCRIBE"].as_slice(),
        &["PUNSUBSCRIBE", "a", "a"],
        &["SUNSUBSCRIBE"],
        &["SUBSCRIBE", "o:c", "o:c"],
        &["SUNSUBSCRIBE"],
        &["PSUBSCRIBE", "o:*"],
        &["SSUBSCRIBE", "o:s", "o:s1", "o:s"],
        &["PUBLISH", "o:c", "m1"],
        &["SPUBLISH", "o:s", "m2"],
        &["PUBLISH", "nobody", "m3"],
        &["SSUBSCRIBE", "o:s2", "o:s3"],
        &["PUBSUB", "SHARDCHANNELS"],
        &["PUBSUB", "SHARDCHANNELS", "o:s?"],
        &["PUBSUB", "SHARDNUMSUB", "o:s", "o:s4", "o:s"],
        &["PUBSUB", "SHARDNUMSUB"],
        &["SUNSUBSCRIBE", "o:s1", "o:s4", "o:s1"],
        &["SSUBSCRIBE", "o:s1"],
        &["SUNSUBSCRIBE"],
        &["SUNSUBSCRIBE"],
        &["SUNSUBSCRIBE", "o:s"],
        &["PUBSUB", "SHARDCHANNELS"],
        &["SPUBLISH", "o:s", "m4"],
        &["SET", "o:k", "v"],
        &["GET", "o:k"],
        &["SELECT", "1"],
        &["GET", "o:k"],
        &["RESET"],
    ] {
        s.run(args).await;
    }
    if resp3 {
        s.raw.call(&["HELLO", "3"]).await;
    }
    if let Some(mode) = mode {
        s.raw.call(&["RING", "MODE", mode]).await;
    }
    for args in [
        ["SUBSCRIBE", "o:c"],
        ["PSUBSCRIBE", "o:*"],
        ["SSUBSCRIBE", "o:s"],
    ] {
        s.run(&args).await;
    }
    s.run_all(&[
        &["MULTI"],
        &["PUBLISH", "o:c", "m5"],
        &["GET", "o:k"],
        &["SPUBLISH", "o:s", "m6"],
        &["PUBSUB", "SHARDNUMSUB", "o:s"],
        &["PUBSUB", "SHARDCHANNELS"],
        &["PUBLISH", "o:c", "m7"],
        &["EXEC"],
    ])
    .await;
    s.run_all(&[
        &["MULTI"],
        &["SET", "o:k", "v"],
        &["PUBLISH", "o:c", "m13"],
        &["EXEC"],
    ])
    .await;
    // two commands of a pipeline that publish, and an EXEC aborted by WATCH behind a message
    s.run_all(&[&["PUBLISH", "o:c", "m8"], &["SPUBLISH", "o:s", "m9"]])
        .await;
    s.run(&["WATCH", "o:w"]).await;
    other.call(&["SET", "o:w", "changed"]).await;
    other.call(&["PUBLISH", "o:c", "m10"]).await;
    s.run_all(&[&["MULTI"], &["PUBLISH", "o:c", "never"], &["EXEC"]])
        .await;
    s.run(&["PUBLISH", "o:c", "m11"]).await;
    s.run(&["UNSUBSCRIBE"]).await;
    s.run(&["PUNSUBSCRIBE"]).await;
    s.run(&["SPUBLISH", "o:s", "m12"]).await;
    s.run_all(&[&["SUNSUBSCRIBE"], &["SUNSUBSCRIBE"]]).await;
    s.rows
}

/// pushes of earlier entries, the command's reply, then the pushes of its own
/// entry; frame by frame as valkey sends them, in every ack mode, and with publishers on every node and
/// a background reap (B8) at the same time
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_own_messages_follow_the_reply_as_in_valkey() {
    let cluster = start(ClusterOpts {
        reap_interval_ms: 20,
        ..Default::default()
    })
    .await;
    let valkey = {
        let native = Native::start(cluster.run_lock()).await;
        let addr = native.addr();
        let rows = [
            own_message_rows(&addr, false, None).await,
            own_message_rows(&addr, true, None).await,
        ];
        own_messages_follow_the_reply(&addr, &vec![addr.clone(); NODES]).await;
        rows
    };
    for mode in ["quorum", "async", "full"] {
        println!("mode {mode}");
        for (resp3, valkey) in [false, true].into_iter().zip(&valkey) {
            let rows = own_message_rows(&cluster.addr(0), resp3, Some(mode)).await;
            same(valkey.clone(), rows);
        }
    }
    let all: Vec<String> = (0..NODES).map(|i| cluster.addr(i)).collect();
    own_messages_follow_the_reply(&cluster.addr(0), &all).await;
    let reaped = reaped(&cluster, 0).await;
    println!("{reaped} keys reaped in the background");
    assert!(reaped > 0, "no Reap entry among the messages");

    // a HELLO 2 inside the transaction: messages after it are RESP2 arrays, and so is the state
    let mut c = Raw::connect(&cluster, 1, true).await;
    subscribe(&mut c, true, "SUBSCRIBE", "o:h", 1).await;
    for args in [
        ["MULTI"].as_slice(),
        &["HELLO", "2"],
        &["PUBLISH", "o:h", "m"],
    ] {
        c.call(args).await;
    }
    assert!(matches!(c.call(&["EXEC"]).await, F::Array(Some(r)) if r[1] == F::Int(1)));
    let message = [F::bulk("message"), F::bulk("o:h"), F::bulk("m")];
    assert_eq!(c.frame().await, F::Array(Some(message.to_vec())));
    assert!(c.call(&["GET", "k"]).await.text().starts_with("ERR Can't"));
}

/// the private shard channels of the pinned RESP3 connections on a backend (decisions B4)
async fn private_channels(backend: &str) -> Vec<String> {
    let mut raw = Raw::open(backend, false).await;
    let listed = raw.call(&["PUBSUB", "SHARDCHANNELS", "__vr:mark:*"]).await;
    let F::Array(Some(names)) = listed else {
        panic!("{listed:?}");
    };
    names.iter().map(|name| name.text().to_string()).collect()
}

/// clients that know the name of `c`'s private shard channel and use it. on valkey, which has none, it
/// is a channel like any other
async fn private_channel_rows(addr: &str, c: Raw, name: &str) -> Vec<(String, Vec<F>)> {
    let mut c = Script {
        raw: c,
        rows: Vec::new(),
    };
    let mut other = Script::open(addr, false).await;
    let questions = async |s: &mut Script| {
        for args in [
            ["PUBSUB", "SHARDCHANNELS"].as_slice(),
            &["PUBSUB", "SHARDCHANNELS", name],
            &["PUBSUB", "shardchannels", "__vr*"],
            &["PUBSUB", "SHARDNUMSUB", name, "p:s", name],
            &["SPUBLISH", name, "m1"],
        ] {
            s.run(args).await;
        }
        s.run_all(&[
            &["MULTI"],
            &["SPUBLISH", name, "m2"],
            &["PUBSUB", "SHARDNUMSUB", name],
            &["PUBSUB", "SHARDCHANNELS", name],
            &["EXEC"],
        ])
        .await;
    };
    questions(&mut other).await;
    questions(&mut c).await;

    // another client subscribes to it as well: it gets what clients send there, and no mark of `c`
    let mut guest = Script::open(addr, true).await;
    guest.run(&["SSUBSCRIBE", name]).await;
    for args in [["PUBLISH", "p:c", "own"], ["SPUBLISH", "p:s", "own"]] {
        c.run(&args).await;
        guest.run(&["ECHO", "nothing"]).await;
    }
    questions(&mut other).await;
    guest.run(&["ECHO", "two messages"]).await;
    questions(&mut c).await;
    guest.run(&["SUNSUBSCRIBE"]).await;

    // then `c` itself, whose marks move to another channel
    c.run(&["SSUBSCRIBE", "p:t", name, "p:t"]).await;
    for args in [["SPUBLISH", name, "own"], ["PUBLISH", "p:c", "own"]] {
        c.run(&args).await;
    }
    questions(&mut c).await;
    questions(&mut other).await;
    c.run(&["SUNSUBSCRIBE"]).await;
    questions(&mut c).await;
    let mut rows = [c.rows, other.rows, guest.rows].concat();
    for (command, frames) in &mut rows {
        // in no order that valkey promises: it lists them as they came to be
        if command.starts_with("PUBSUB SHARDCHANNELS")
            && let [F::Array(Some(names))] = &mut frames[..]
        {
            names.sort_by_key(|name| name.text().to_string());
        }
    }
    rows
}

/// no client sees the private channels or the marks, also one that knows the exact name; a
/// name that clients use is theirs
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_the_private_channel_is_invisible() {
    let cluster = start(ClusterOpts::default()).await;
    let backend = &cluster.backend_addrs()[0];
    let open = async |addr: &str| {
        let mut c = Raw::open(addr, true).await;
        subscribe(&mut c, true, "SUBSCRIBE", "p:c", 1).await;
        subscribe(&mut c, true, "SSUBSCRIBE", "p:s", 1).await;
        c
    };
    let c = open(&cluster.addr(0)).await;
    let names = private_channels(backend).await;
    let [name] = &names[..] else {
        panic!("one private channel: {names:?}");
    };
    let node = private_channel_rows(&cluster.addr(0), c, name).await;
    let native = Native::start(cluster.run_lock()).await;
    let addr = native.addr();
    let valkey = private_channel_rows(&addr, open(&addr).await, name).await;
    same(valkey, node);

    // RESP2 has none, also after a switch
    let mut raw = Raw::connect(&cluster, 0, false).await;
    subscribe(&mut raw, false, "SSUBSCRIBE", "p:s", 1).await;
    let mut raw = open(&cluster.addr(0)).await;
    let names = private_channels(backend).await;
    let left =
        |name: &str, count| F::Push(vec![F::bulk("sunsubscribe"), F::bulk(name), F::Int(count)]);
    raw.send(&["SUNSUBSCRIBE", &names[0]]).await;
    assert_eq!(raw.frame().await, left(&names[0], 1));
    assert_ne!(private_channels(backend).await, names);
    assert_eq!(private_channels(backend).await.len(), 1);
    assert!(matches!(raw.call(&["HELLO", "2"]).await, F::Array(Some(_))));
    assert!(private_channels(backend).await.is_empty());
    let left = F::Array(Some(vec![
        F::bulk("sunsubscribe"),
        F::bulk("p:s"),
        F::Int(0),
    ]));
    assert_eq!(raw.call(&["SUNSUBSCRIBE"]).await, left);
}

/// the subscribers' connections that a backend knows, by id
async fn pubsub_ids(backend: &mut Raw) -> Vec<String> {
    let listed = backend.call(&["CLIENT", "LIST", "TYPE", "pubsub"]).await;
    let id = |line: &str| line.split(' ').next().map(str::to_string);
    listed.text().lines().filter_map(id).collect()
}

/// decisions B4: a client leaves while messages come for it, and the next one gets its connection to the
/// backend, in RESP2 or RESP3: its own confirmations and messages, and nothing of the last client
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_a_kept_connection_brings_nothing_of_its_last_client() {
    let cluster = start(ClusterOpts::default()).await;
    let mut backend = Raw::open(&cluster.backend_addrs()[0], false).await;
    let publishers: Vec<_> = (1..NODES)
        .map(|node| {
            let mut p = cluster.client(node);
            tokio::spawn(async move {
                loop {
                    query(&mut p, &["PUBLISH", "k:a", "to the last one"]).await;
                }
            })
        })
        .collect();
    for how in ["UNSUBSCRIBE", "RESET", "QUIT", "gone"] {
        for resp3 in [false, true] {
            let mut last = Raw::connect(&cluster, 0, true).await;
            subscribe(&mut last, true, "SUBSCRIBE", "k:a", 1).await;
            last.send(&["PSUBSCRIBE", "k:*"]).await;
            let mut messages = 0;
            while messages < 20 {
                messages += usize::from(last.frame().await.message().is_some());
            }
            let ids = pubsub_ids(&mut backend).await;
            assert_eq!(ids.len(), 1, "{ids:?}");
            match how {
                "UNSUBSCRIBE" => {
                    last.send(&["UNSUBSCRIBE"]).await;
                    last.send(&["PUNSUBSCRIBE"]).await;
                }
                "gone" => drop(last),
                how => last.send(&[how]).await,
            }
            let until = Instant::now() + WAIT;
            while !pubsub_ids(&mut backend).await.is_empty() {
                assert!(Instant::now() < until, "{how}: still subscribed");
                sleep(Duration::from_millis(10)).await;
            }
            sleep(Duration::from_millis(200)).await;

            let mut next = Raw::connect(&cluster, 0, resp3).await;
            subscribe(&mut next, resp3, "SUBSCRIBE", "k:b", 1).await;
            assert_eq!(pubsub_ids(&mut backend).await, ids, "{how}: not the same");
            assert_eq!(
                private_channels(&cluster.backend_addrs()[0]).await.len(),
                usize::from(resp3)
            );
            let own = vec![F::bulk("message"), F::bulk("k:b"), F::bulk("own")];
            if resp3 {
                // its own message behind the reply: the mark finds its private channel
                let receivers = next.call(&["PUBLISH", "k:b", "own"]).await;
                assert_eq!(receivers, F::Int(1));
                assert_eq!(next.frame().await, F::Push(own));
                assert_eq!(next.call(&["PING", "end"]).await, F::bulk("end"));
            } else {
                let mut other = cluster.client(0);
                let receivers = query(&mut other, &["PUBLISH", "k:b", "own"]).await;
                assert_eq!(receivers, Value::Int(1));
                assert_eq!(next.frame().await, F::Array(Some(own)));
                let pong = F::Array(Some(vec![F::bulk("pong"), F::bulk("end")]));
                assert_eq!(next.call(&["PING", "end"]).await, pong);
            }
            drop(next);
            sleep(Duration::from_millis(200)).await;
        }
    }
    for p in publishers {
        assert!(!p.is_finished(), "a publisher stopped early");
        p.abort();
    }
}

/// the pinned connection of a client is closed while its PUBLISH is being applied: killed
/// by the backend, revoked by the next entry, or closed by a recovery. the client gets one reply, then
/// the end of the connection
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_an_entry_in_flight_outlives_its_pinned_connection() {
    let mut cluster = start(ClusterOpts::default()).await;
    let addr = cluster.addr(0);
    let mut backend = cluster.backend(0);
    let mut admin = cluster.client(0).with_timeout(WAIT);
    let setuser = [
        "ACL",
        "SETUSER",
        "alice",
        "on",
        PASSWORD_RULE,
        "&*",
        "+@all",
    ];
    assert_eq!(query(&mut admin, &setuser).await, Value::Okay);
    for how in ["killed", "revoked", "recovered"] {
        let names: &[&[&str]] = &[&["SUBSCRIBE", "f:c"]];
        let mut c = subscriber(&addr, true, Some("alice"), names).await;
        pause_writes(&mut backend).await;
        c.send(&["PUBLISH", "f:c", "own"]).await;
        wait_for_blocked_apply(&mut backend).await;
        let mut revocation = None;
        match how {
            "killed" => {
                query(&mut backend, &["CLIENT", "KILL", "TYPE", "pubsub"]).await;
            }
            "revoked" => {
                let mut admin = cluster.client(0).with_timeout(WAIT);
                let revoke = ["ACL", "SETUSER", "alice", "resetchannels"];
                revocation = Some(tokio::spawn(async move {
                    assert_eq!(query(&mut admin, &revoke).await, Value::Okay);
                }));
                sleep(Duration::from_millis(200)).await;
            }
            _ => {
                let kill = ["CLIENT", "KILL", "NAME", "valkeyraft-applier"];
                query(&mut backend, &kill).await;
            }
        }
        unpause(&mut backend).await;
        let started = Instant::now();
        let mut frames = Vec::new();
        while let Some(frame) = c.next().await {
            frames.push(frame);
        }
        println!("{how}: {frames:?} after {:?}", started.elapsed());
        let own = [F::bulk("message"), F::bulk("f:c"), F::bulk("own")];
        let own = F::Push(own.to_vec());
        match (how, &frames[..]) {
            // it can still have the message when the revocation is a later batch
            ("revoked", [F::Int(1)]) => {}
            ("revoked", [F::Int(1), message]) if *message == own => {}
            ("killed", [F::Int(0)]) => {}
            ("recovered", [F::Int(0) | F::Error(_)]) => {}
            _ => panic!("{how}: {frames:?}"),
        }
        if let Some(revocation) = revocation {
            revocation.await.expect("ACL SETUSER");
            assert_eq!(query(&mut admin, &setuser).await, Value::Okay);
        }
        cluster
            .wait_ready(0, READY_TIMEOUT)
            .await
            .expect("node 0 serves");
    }
}

fn acl_text(frames: &[F]) -> Vec<String> {
    let fields = |entry: &F| match entry {
        F::Map(kv) => kv
            .iter()
            .filter(|(k, _)| ["reason", "context", "object", "username"].contains(&k.text()))
            .map(|(_, v)| v.text().to_string())
            .collect::<Vec<_>>()
            .join(" "),
        other => format!("{other:?}"),
    };
    let [F::Array(Some(entries))] = frames else {
        panic!("ACL LOG: {frames:?}");
    };
    entries.iter().map(fields).collect()
}

/// a subscriber as `user`, or as the default user
async fn subscriber(addr: &str, resp3: bool, user: Option<&str>, names: &[&[&str]]) -> Raw {
    let mut raw = Raw::open(addr, resp3 && user.is_none()).await;
    if let Some(user) = user {
        let version = if resp3 { "3" } else { "2" };
        let hello = raw.call(&["HELLO", version, "AUTH", user, ALICE_PW]).await;
        assert!(!matches!(&hello, F::Error(_)), "HELLO AUTH: {hello:?}");
    }
    for args in names {
        let confirmed = raw.call(args).await;
        assert!(
            matches!(&confirmed, F::Push(_) | F::Array(Some(_))),
            "{args:?}: {confirmed:?}"
        );
    }
    raw
}

/// whether the connection is closed; an open one answers a PING
pub(super) async fn closed(raw: &mut Raw) -> bool {
    use tokio::io::AsyncWriteExt;
    let ping = b"*2\r\n$4\r\nPING\r\n$3\r\nend\r\n";
    if raw.stream.write_all(ping).await.is_err() {
        return true;
    }
    while let Some(frame) = raw.next().await {
        // an error when the user may no longer run PING
        if frame == F::bulk("end")
            || matches!(&frame, F::Error(_))
            || matches!(&frame, F::Array(Some(p)) if p[0] == F::bulk("pong"))
        {
            return false;
        }
    }
    true
}

const PASSWORD_RULE: &str = ">fixture-alice-91c2";

/// channel permissions on one side: the replies and the ACL LOG of denials, the subscribed state of
/// RESP2 with container commands, and which ACL changes close which subscribers
async fn permission_rows(addr: &str) -> Vec<(String, Vec<F>)> {
    let mut admin = Script::open(addr, true).await;
    let on = [
        "ACL",
        "SETUSER",
        "alice",
        "on",
        PASSWORD_RULE,
        "resetchannels",
        "resetroles",
    ];
    let commands = [
        "-@all",
        "+@pubsub",
        "+ping",
        "+acl|whoami",
        "+command",
        "+hello",
        "+multi",
        "+exec",
    ];
    let setuser = |channels: &[&'static str]| [&on, channels, &commands].concat();
    admin.run(&setuser(&["&c*", "&lit?"])).await;
    admin.run(&["ACL", "LOG", "RESET"]).await;

    let mut s = Script {
        raw: subscriber(addr, true, Some("alice"), &[]).await,
        rows: Vec::new(),
    };
    for args in [
        ["SUBSCRIBE", "c1", "x1"].as_slice(),
        &["PSUBSCRIBE", "c1*"],
        &["PSUBSCRIBE", "c*", "y*"],
        &["SSUBSCRIBE", "x2"],
        &["PUBLISH", "x3", "m"],
        &["SPUBLISH", "x4", "m"],
        &["SUBSCRIBE", "c1", "lit1"],
        &["PSUBSCRIBE", "c*", "lit?"],
        &["SSUBSCRIBE", "c2"],
        &["PUBLISH", "c1", "m"],
        &["PUBLISH", "x5", "m"],
        &["SUBSCRIBE", "x6"],
        &["UNSUBSCRIBE", "x7"],
        &["GET", "k"],
        &["ACL", "WHOAMI"],
    ] {
        s.run(args).await;
    }
    for args in [["MULTI"].as_slice(), &["PUBLISH", "x8", "m"], &["EXEC"]] {
        s.raw.send(args).await;
        let reply = s.raw.frame().await;
        s.rows.push((args.join(" "), vec![reply]));
    }
    let mut rows = s.rows;

    // RESP2, subscribed: unknown subcommand and arity, then the permission, then the state
    let mut s = Script {
        raw: subscriber(addr, false, Some("alice"), &[&["SUBSCRIBE", "c1"]]).await,
        rows: Vec::new(),
    };
    for args in [
        ["COMMAND"].as_slice(),
        &["COMMAND", "COUNT"],
        &["COMMAND", "BOGUS"],
        &["COMMAND", "GETKEYS"],
        &["ACL", "WHOAMI"],
        &["CLUSTER", "INFO"],
        &["CLUSTER", "BOGUS"],
        &["SCRIPT", "LOAD"],
        &["XGROUP", "CREATE", "s", "g", "0"],
        &["GET", "k"],
        &["GET"],
        &["PUBLISH", "x9", "m"],
        &["PUBLISH", "c1", "m"],
        &["SUBSCRIBE", "x10"],
        &["AUTH"],
        &["AUTH", "alice", "wrong"],
        &["HELLO", "3"],
        &["EXEC"],
    ] {
        s.run(args).await;
    }
    rows.extend(s.rows);
    admin.run(&["ACL", "LOG", "100"]).await;
    let (_, log) = admin.rows.pop().expect("ACL LOG");
    let log = acl_text(&log).into_iter().map(F::Simple).collect();
    rows.push(("ACL LOG".into(), log));

    // each change, and which of alice's subscribers it closes
    let role =
        // one selector must hold both the command and the channel
        |channels: &[&'static str]| [&["ACL", "SETROLE", "r", "-@all", "+@pubsub", "resetchannels"], channels].concat();
    for (change, next) in [
        ("a superset", setuser(&["&c*", "&lit?", "&more"])),
        ("the pattern lit? alone goes", setuser(&["&c*", "&lit1"])),
        ("a wider pattern", setuser(&["&*"])),
        ("every channel goes", setuser(&[])),
        (
            "off and without commands",
            vec!["ACL", "SETUSER", "alice", "off", "-@all"],
        ),
        ("DELUSER", vec!["ACL", "DELUSER", "alice"]),
        ("her role narrows", role(&["&c*"])),
    ] {
        if change.contains("role") {
            admin.run(&role(&["&c*", "&lit?"])).await;
            admin.run(&setuser(&["role=r"])).await;
        } else {
            admin.run(&setuser(&["&c*", "&lit?"])).await;
        }
        let names: [&[&[&str]]; 6] = [
            &[&["SUBSCRIBE", "c1"]],
            &[&["SUBSCRIBE", "lit1"]],
            &[&["SUBSCRIBE", "c1", "lit2"]],
            &[&["PSUBSCRIBE", "lit?"]],
            &[&["PSUBSCRIBE", "c*"]],
            &[&["SSUBSCRIBE", "lit3"]],
        ];
        let mut all = Vec::new();
        for (i, names) in names.into_iter().enumerate() {
            all.push(subscriber(addr, i % 2 == 0, Some("alice"), names).await);
        }
        // another user's subscription to the same channel is not alice's business
        all.push(subscriber(addr, false, None, &[&["SUBSCRIBE", "lit1"]]).await);
        // subscribed as default, then signed in as alice: judged as alice
        let mut raw = subscriber(addr, true, None, &[&["SUBSCRIBE", "c1", "lit2"]]).await;
        raw.frame().await;
        let auth = raw.call(&["AUTH", "alice", ALICE_PW]).await;
        assert_eq!(auth, F::Simple("OK".into()));
        all.push(raw);
        admin.run(&next).await;
        let mut states = Vec::new();
        for raw in &mut all {
            states.push(F::Simple(
                if closed(raw).await { "closed" } else { "open" }.into(),
            ));
        }
        rows.push((change.into(), states));
    }
    // whom a revocation closes is in no count behind it, in the same pipeline too
    for _ in 0..20 {
        admin.run(&setuser(&["&n*"])).await;
        let names: [&[&str]; 3] = [
            &["SUBSCRIBE", "n1"],
            &["PSUBSCRIBE", "n*"],
            &["SSUBSCRIBE", "n1"],
        ];
        let _subscribers = [
            subscriber(addr, false, Some("alice"), &names).await,
            subscriber(addr, true, Some("alice"), &names).await,
        ];
        admin
            .run_all(&[
                &["PUBLISH", "n1", "m"],
                &setuser(&[]),
                &["PUBLISH", "n1", "m"],
                &["SPUBLISH", "n1", "m"],
                &["PUBSUB", "NUMSUB", "n1"],
                &["PUBSUB", "SHARDNUMSUB", "n1"],
            ])
            .await;
    }
    admin.run(&setuser(&["&c*"])).await;
    // a subscriber that revokes its own permission gets the reply, then the close
    let grant = ["ACL", "SETUSER", "alice", "+acl"];
    admin.run(&grant).await;
    let mut own = subscriber(addr, true, Some("alice"), &[&["SUBSCRIBE", "c1"]]).await;
    let reply = own
        .call(&["ACL", "SETUSER", "alice", "resetchannels"])
        .await;
    let state = if closed(&mut own).await {
        "closed"
    } else {
        "open"
    };
    rows.push((
        "its own revocation".into(),
        vec![reply, F::Simple(state.into())],
    ));
    rows.extend(admin.rows);
    rows
}

/// B6: SUBSCRIBE, PSUBSCRIBE (a pattern must be one of the user's, literally), SSUBSCRIBE, PUBLISH
/// and SPUBLISH are refused, logged and revoked as valkey does
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_channel_permissions_match_valkey() {
    let cluster = start(ClusterOpts::default()).await;
    let valkey = {
        let native = Native::start(cluster.run_lock()).await;
        permission_rows(&native.addr()).await
    };
    same(valkey, permission_rows(&cluster.addr(1)).await);
}

/// B6 on every node: nothing of the subscribe path answers a connection that is not signed in; a
/// permission revoked through node 0 closes the subscribers on nodes 1 and 2, and none of them
/// receives a message published after the revocation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_a_revocation_closes_subscribers_on_every_node() {
    let cluster = start(ClusterOpts {
        password: Some(Secret(ADMIN_PW.into())),
        ..ClusterOpts::default()
    })
    .await;
    let noauth = F::Error("NOAUTH Authentication required.".into());
    for args in [
        ["SUBSCRIBE", "r:c"].as_slice(),
        &["PSUBSCRIBE", "r:*"],
        &["SSUBSCRIBE", "r:c"],
        &["UNSUBSCRIBE"],
        &["PUBLISH", "r:c", "m"],
    ] {
        let mut raw = Raw::connect(&cluster, 1, false).await;
        assert_eq!(raw.call(args).await, noauth, "{args:?}");
    }
    let mut admin = cluster.client(0);
    let sync = async || {
        for i in 0..NODES {
            cluster.client(i).sync().await.expect("RING SYNC");
        }
    };
    let grant = [
        "ACL",
        "SETUSER",
        "alice",
        "on",
        PASSWORD_RULE,
        "resetchannels",
        "&r:*",
        "-@all",
        "+subscribe",
        "+psubscribe",
        "+ssubscribe",
        "+ping",
    ];
    assert_eq!(query(&mut admin, &grant).await, Value::Okay);
    sync().await;
    let mut revoked = Vec::new();
    let mut kept = Vec::new();
    for node in 1..NODES {
        let addr = cluster.addr(node);
        for (i, names) in [
            ["SUBSCRIBE", "r:c"],
            ["PSUBSCRIBE", "r:*"],
            ["SSUBSCRIBE", "r:c"],
        ]
        .iter()
        .enumerate()
        {
            revoked.push(subscriber(&addr, i == 0, Some("alice"), &[names]).await);
        }
        let mut raw = Raw::open(&addr, false).await;
        let auth = raw.call(&["AUTH", ADMIN_PW]).await;
        assert_eq!(auth, F::Simple("OK".into()));
        subscribe(&mut raw, false, "SUBSCRIBE", "r:c", 1).await;
        kept.push(raw);
    }
    let publish = async |admin: &mut Client, message: &str| {
        query(admin, &["PUBLISH", "r:c", message]).await;
        query(admin, &["SPUBLISH", "r:c", message]).await;
    };
    // chosen and not proposed: soon after the start a peer can close the slot of an entry, which gets another one then
    let before_chosen = admin.info().await.unwrap().num("chosen_total").unwrap();
    let refused = admin
        .query(redis::cmd("ACL").arg(&[
            "SETUSER",
            "alice",
            "resetchannels",
            "role=missing-fixture-role",
        ]))
        .await;
    assert!(
        matches!(&refused, Err(CallError::Failed(reason)) if reason.contains("role")),
        "{refused:?}"
    );
    assert_eq!(
        admin.info().await.unwrap().num("chosen_total"),
        Some(before_chosen + 1)
    );
    sync().await;
    publish(&mut admin, "after refusal").await;
    for raw in revoked.iter_mut().chain(&mut kept) {
        let got = raw.messages(1).await;
        assert_eq!(got[0].2, "after refusal");
    }
    publish(&mut admin, "before").await;
    let revoke = ["ACL", "SETUSER", "alice", "resetchannels", "&other"];
    assert_eq!(query(&mut admin, &revoke).await, Value::Okay);
    publish(&mut admin, "after").await;
    for raw in &mut revoked {
        let mut got = Vec::new();
        while let Some(frame) = raw.next().await {
            got.push(frame.message().expect("a message").2);
        }
        // a closed client can lose what was queued for it, never see what came after
        assert!(got.is_empty() || got == ["before"], "{got:?}");
    }
    for raw in &mut kept {
        let got = raw.messages(2).await;
        assert_eq!([&got[0].2, &got[1].2], ["before", "after"]);
    }
}

/// the backend is restarted under a running node, and the first traffic after it is a
/// subscription and a read on its pinned connection. the acknowledged key is there once the node
/// serves the subscriber; until then it answers LOADING
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_a_subscriber_never_reads_a_restarted_backend() {
    const VICTIM: usize = 0;
    // signed in and judged before the restart, and no background reap, so that nothing but the
    // subscription asks the backend
    let cluster = start(ClusterOpts {
        reap_interval_ms: 0,
        ..Default::default()
    })
    .await;
    let mut c = Raw::connect(&cluster, VICTIM, true).await;
    let ok = F::Simple("OK".into());
    assert_eq!(c.call(&["SET", "r:k", "acknowledged"]).await, ok);
    cluster.client(VICTIM).sync().await.expect("RING SYNC");
    cluster
        .restart_backend_under_node(VICTIM)
        .await
        .expect("empty backend");
    let until = Instant::now() + WAIT;
    let mut refused = 0;
    loop {
        match c.call(&["SUBSCRIBE", "r:c"]).await {
            F::Push(_) => break,
            F::Error(e) if e.starts_with("LOADING") => refused += 1,
            other => panic!("{other:?}"),
        }
        assert!(Instant::now() < until, "still LOADING");
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(c.call(&["GET", "r:k"]).await, F::bulk("acknowledged"));
    assert!(refused > 0, "the restart went unnoticed");
}

/// subscribes on node 0 until the node accepts it or `within` is over; how long it took
async fn slot_free(cluster: &Cluster, within: Duration) -> (Raw, Duration) {
    let started = Instant::now();
    let mut raw = Raw::connect(cluster, 0, false).await;
    while !takes_slot(&mut raw).await {
        assert!(started.elapsed() < within, "no slot after {within:?}");
        sleep(Duration::from_millis(100)).await;
    }
    (raw, started.elapsed())
}

/// whether the node has a slot for this connection, which holds it then
async fn takes_slot(raw: &mut Raw) -> bool {
    match raw.call(&["SUBSCRIBE", "idle"]).await {
        F::Array(Some(_)) => true,
        F::Error(e) if e == "ERR max number of clients reached" => false,
        other => panic!("{other:?}"),
    }
}

/// with every slot of node 0 taken: a subscriber that ends its subscription, does
/// not read, or loses its backend side frees its slot, and nobody else notices
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_stalled_subscribers_release_their_slots() {
    const MINUTE: Duration = Duration::from_secs(60);
    let cluster = start(ClusterOpts {
        // it waits for limits of a minute; the bounds on them leave seconds, which its neighbours do
        // not use up
        turn: Turn::First,
        ..ClusterOpts::default()
    })
    .await;
    let mut idle = Vec::new();
    for _ in 3..MAX_PINNED {
        let mut raw = Raw::connect(&cluster, 0, false).await;
        subscribe(&mut raw, false, "SUBSCRIBE", "idle", 1).await;
        idle.push(raw);
    }
    let payload = "x".repeat(1 << 20);
    let mut publisher = cluster.client(1);
    let mut publish = async |channel: &str, count: usize| {
        for _ in 0..count {
            query(&mut publisher, &["PUBLISH", channel, &payload]).await;
        }
    };
    let stall = async |channel: &str| {
        let mut raw = Raw::connect(&cluster, 0, true).await;
        subscribe(&mut raw, true, "SUBSCRIBE", channel, 1).await;
        raw
    };

    // comparison N4: the slot is free once the client has the reply that ends its subscription, in a
    // pipeline too
    let (mut raw, _) = slot_free(&cluster, WAIT).await;
    let (_second, _) = slot_free(&cluster, WAIT).await;
    let (_third, _) = slot_free(&cluster, WAIT).await;
    let mut next = Raw::connect(&cluster, 0, false).await;
    assert!(!takes_slot(&mut next).await, "every slot is taken");
    for round in 0..60 {
        let last = ["UNSUBSCRIBE", "PUNSUBSCRIBE", "RESET"][round % 3];
        if last == "PUNSUBSCRIBE" {
            raw.call(&["PSUBSCRIBE", "idle*"]).await;
            raw.call(&["UNSUBSCRIBE"]).await;
        }
        if round % 2 == 0 {
            raw.call(&[last]).await;
        } else {
            raw.send(&[last]).await;
            raw.send(&["SET", "idle:k", "v"]).await;
            raw.frame().await;
        }
        assert!(takes_slot(&mut next).await, "{round}: no slot after {last}");
        if round % 2 == 1 {
            raw.frame().await;
        }
        std::mem::swap(&mut raw, &mut next);
    }
    assert_eq!(raw.call(&["QUIT"]).await, F::Simple("OK".into()));
    assert!(takes_slot(&mut next).await, "no slot after QUIT");
    drop((next, _second, _third));
    sleep(Duration::from_secs(1)).await;

    // by size: more than the bound and the socket buffers hold
    let holders = [
        slot_free(&cluster, WAIT).await.0,
        slot_free(&cluster, WAIT).await.0,
    ];
    let stalled = stall("big").await;
    publish("big", 64).await;
    let (raw, took) = slot_free(&cluster, WAIT).await;
    println!("by size: {took:?}");
    drop((stalled, raw, holders));
    sleep(Duration::from_secs(1)).await;

    // by time: one that never holds less than the soft limit though it reads, one that holds less and
    // does not read; and one that holds less and reads a little, which stays
    let mut slow = stall("slow").await;
    let silent = stall("still").await;
    let mut reads = stall("still").await;
    let started = Instant::now();
    publish("slow", 24).await;
    publish("still", 7).await;
    let mut waiting = Raw::connect(&cluster, 0, false).await;
    let mut freed = Vec::new();
    let mut later = Vec::new();
    while started.elapsed() < MINUTE + Duration::from_secs(20) {
        for raw in [&mut slow, &mut reads] {
            let mut part = vec![0; 128 * 1024];
            // a closed connection reads nothing
            let _ = timeout(Duration::from_millis(50), raw.stream.read(&mut part)).await;
        }
        if freed.len() < 2 && takes_slot(&mut waiting).await {
            freed.push(started.elapsed());
            later.push(std::mem::replace(
                &mut waiting,
                Raw::connect(&cluster, 0, false).await,
            ));
        }
        sleep(Duration::from_secs(1)).await;
    }
    println!("by time: {freed:?}");
    assert_eq!(freed.len(), 2);
    let expected = MINUTE - Duration::from_secs(2)..MINUTE + Duration::from_secs(15);
    assert!(freed.iter().all(|t| expected.contains(t)), "{freed:?}");
    assert!(
        !takes_slot(&mut waiting).await,
        "the one that reads is closed"
    );
    drop((slow, silent, reads, waiting, later));
    sleep(Duration::from_secs(1)).await;

    // every other subscriber is still there
    publish("idle", 1).await;
    for raw in &mut idle {
        assert_eq!(raw.messages(1).await[0].2, payload);
    }

    // the backend side closes under a client that does not read
    let stalled = stall("big").await;
    publish("big", 24).await;
    let mut backend = cluster.backend(0);
    query(&mut backend, &["CLIENT", "KILL", "TYPE", "pubsub"]).await;
    let mut fresh = Vec::new();
    for _ in 0..MAX_PINNED {
        fresh.push(slot_free(&cluster, WAIT).await.0);
    }
    drop(stalled);
    for raw in &mut idle {
        assert_eq!(raw.next().await, None);
    }
}

/// with a total far below what the stalled subscribers of a node would hold, those that
/// hold most are closed, and one that reads gets every message
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_the_memory_of_all_subscribers_is_bounded() {
    const MESSAGES: usize = 28;
    let cluster = start(ClusterOpts {
        subscriber_memory_mb: 64,
        ..ClusterOpts::default()
    })
    .await;
    let mut stalled = Vec::new();
    for _ in 0..8 {
        let mut raw = Raw::connect(&cluster, 0, true).await;
        subscribe(&mut raw, true, "SUBSCRIBE", "big", 1).await;
        stalled.push(raw);
    }
    let mut reader = Raw::connect(&cluster, 0, true).await;
    subscribe(&mut reader, true, "SUBSCRIBE", "big", 1).await;
    let reader = tokio::spawn(async move {
        let got = reader.messages(MESSAGES).await;
        (reader, got.len())
    });
    // each stays below its own limit: 8 x 28 MiB would be held without the total
    let payload = "x".repeat(1 << 20);
    let mut publisher = cluster.client(1);
    for _ in 0..MESSAGES {
        query(&mut publisher, &["PUBLISH", "big", &payload]).await;
    }
    let (mut reader, got) = reader.await.expect("the reader");
    assert_eq!(got, MESSAGES);
    assert_eq!(reader.call(&["PING", "end"]).await, F::bulk("end"));
    let mut open = 0;
    for raw in &mut stalled {
        let mut received = 0;
        while received < MESSAGES && raw.next().await.is_some() {
            received += 1;
        }
        open += usize::from(received == MESSAGES);
    }
    println!("{open} of {} stalled subscribers stay", stalled.len());
    assert!((1..=4).contains(&open), "{open}");
}
