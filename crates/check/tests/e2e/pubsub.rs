//! pub/sub (decisions B4): ordered PUBLISH and SPUBLISH, subscribers on pinned backend
//! connections, valkey's subscribed-state rules, and the close of subscribers on a rebuild

use std::collections::BTreeMap;
use std::time::Duration;

use redis::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use valkeyraft_check::{
    client::Client,
    cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT},
    converge,
};

use super::fences::{pause_writes, unpause, wait_for_blocked_apply};
use super::{assert_converged, start};

pub(super) const WAIT: Duration = Duration::from_secs(20);
/// MAX_PINNED of the node (crates/server/src/pinned.rs)
pub(super) const MAX_PINNED: usize = 128;

/// one RESP2 or RESP3 reply frame
#[derive(Clone, Debug, PartialEq)]
pub(super) enum F {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<String>),
    Array(Option<Vec<F>>),
    Set(Vec<F>),
    Push(Vec<F>),
    Map(Vec<(F, F)>),
    Null,
}

impl F {
    pub(super) fn bulk(s: &str) -> F {
        F::Bulk(Some(s.into()))
    }

    pub(super) fn text(&self) -> &str {
        match self {
            F::Simple(s) | F::Error(s) | F::Bulk(Some(s)) => s,
            other => panic!("no text in {other:?}"),
        }
    }

    fn is_push(&self) -> bool {
        matches!(self, F::Push(_))
    }

    /// (kind, channel, payload) of a message; RESP2 arrays and RESP3 pushes alike
    pub(super) fn message(&self) -> Option<(String, String, String)> {
        let (F::Push(parts) | F::Array(Some(parts))) = self else {
            return None;
        };
        match parts.first().map(F::text) {
            Some(kind @ ("message" | "smessage")) if parts.len() == 3 => {
                Some((kind.into(), parts[1].text().into(), parts[2].text().into()))
            }
            Some("pmessage") if parts.len() == 4 => Some((
                "pmessage".into(),
                parts[2].text().into(),
                parts[3].text().into(),
            )),
            _ => None,
        }
    }
}

/// parses one frame from the start of buf: None when more bytes are needed
fn parse(buf: &[u8]) -> Option<(F, usize)> {
    let end = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = std::str::from_utf8(&buf[1..end]).expect("utf-8 header");
    let mut pos = end + 2;
    let n = || line.parse::<i64>().expect("length");
    let items = |count: i64, pos: &mut usize| -> Option<Vec<F>> {
        let mut out = Vec::new();
        for _ in 0..count {
            let (f, used) = parse(&buf[*pos..])?;
            out.push(f);
            *pos += used;
        }
        Some(out)
    };
    let frame = match buf[0] {
        // a double, as ACL LOG has, is text here
        b'+' | b',' => F::Simple(line.into()),
        b'-' => F::Error(line.into()),
        b':' => F::Int(n()),
        b'_' => F::Null,
        b'$' if n() < 0 => F::Bulk(None),
        b'$' => {
            let len = n() as usize;
            if buf.len() < pos + len + 2 {
                return None;
            }
            let s = String::from_utf8_lossy(&buf[pos..pos + len]).into_owned();
            pos += len + 2;
            F::Bulk(Some(s))
        }
        b'*' if n() < 0 => F::Array(None),
        b'*' => F::Array(Some(items(n(), &mut pos)?)),
        b'~' => F::Set(items(n(), &mut pos)?),
        b'>' => F::Push(items(n(), &mut pos)?),
        b'%' => {
            let flat = items(2 * n(), &mut pos)?;
            F::Map(
                flat.chunks(2)
                    .map(|kv| (kv[0].clone(), kv[1].clone()))
                    .collect(),
            )
        }
        other => panic!("unexpected frame type {}", other as char),
    };
    Some((frame, pos))
}

/// a raw RESP client that sees every push
pub(super) struct Raw {
    pub(super) stream: Box<dyn Stream>,
    buf: Vec<u8>,
}

pub(super) trait Stream:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
{
}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Stream for T {}

impl Raw {
    pub(super) async fn connect(cluster: &Cluster, node: usize, resp3: bool) -> Raw {
        Raw::open(&cluster.addr(node), resp3).await
    }

    pub(super) async fn open(addr: &str, resp3: bool) -> Raw {
        let stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|e| panic!("connect {addr}: {e}"));
        Self::over(stream, resp3).await
    }

    pub(super) async fn over(stream: impl Stream + 'static, resp3: bool) -> Raw {
        let mut raw = Raw {
            stream: Box::new(stream),
            buf: Vec::new(),
        };
        if resp3 {
            assert!(matches!(raw.call(&["HELLO", "3"]).await, F::Map(_)));
        }
        raw
    }

    pub(super) async fn send(&mut self, args: &[&str]) {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
        }
        self.send_packed(&out).await;
    }

    pub(super) async fn send_packed(&mut self, out: &[u8]) {
        self.stream.write_all(out).await.expect("send");
        self.stream.flush().await.expect("flush");
    }

    /// the next frame, None at end of stream
    pub(super) async fn next(&mut self) -> Option<F> {
        timeout(WAIT, async {
            loop {
                if let Some((f, used)) = parse(&self.buf) {
                    self.buf.drain(..used);
                    return Some(f);
                }
                let mut chunk = [0; 4096];
                match self.stream.read(&mut chunk).await {
                    Ok(0) | Err(_) => return None,
                    Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                }
            }
        })
        .await
        .expect("frame within the wait")
    }

    pub(super) async fn frame(&mut self) -> F {
        self.next().await.expect("connection open")
    }

    pub(super) async fn call(&mut self, args: &[&str]) -> F {
        self.send(args).await;
        self.frame().await
    }

    /// sends a command and reads up to its reply: the first frame that is not a RESP3 push
    pub(super) async fn reply(&mut self, args: &[&str], pushes: &mut Vec<F>) -> F {
        self.send(args).await;
        loop {
            let f = self.frame().await;
            if !f.is_push() {
                return f;
            }
            pushes.push(f);
        }
    }

    /// messages until `count` have arrived
    pub(super) async fn messages(&mut self, count: usize) -> Vec<(String, String, String)> {
        let mut out = Vec::new();
        while out.len() < count {
            let f = self.frame().await;
            out.push(
                f.message()
                    .unwrap_or_else(|| panic!("not a message: {f:?}")),
            );
        }
        out
    }
}

fn confirm(resp3: bool, kind: &str, channel: &str, count: i64) -> F {
    let parts = vec![F::bulk(kind), F::bulk(channel), F::Int(count)];
    if resp3 {
        F::Push(parts)
    } else {
        F::Array(Some(parts))
    }
}

pub(super) async fn subscribe(raw: &mut Raw, resp3: bool, kind: &str, channel: &str, count: i64) {
    assert_eq!(
        raw.call(&[kind, channel]).await,
        confirm(resp3, kind.to_ascii_lowercase().as_str(), channel, count)
    );
}

pub(super) async fn query(c: &mut Client, args: &[&str]) -> Value {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    c.query(&cmd)
        .await
        .unwrap_or_else(|e| panic!("{args:?}: {e}"))
}

fn strings(v: &[&str]) -> Value {
    Value::Array(
        v.iter()
            .map(|s| Value::BulkString(s.as_bytes().to_vec()))
            .collect(),
    )
}

/// subscribers on every node, RESP2 and RESP3, channel, pattern and shard, with unequal
/// counts per node; publishers on every node at once, some inside MULTI. every subscriber sees
/// every acknowledged message once, all in one order (the log's), each publisher's in its own order
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_messages_exactly_once_in_log_order() {
    const N: usize = 60;
    let cluster = start(ClusterOpts::default()).await;
    let mut channel = Vec::new();
    let mut pattern = Vec::new();
    let mut shard = Vec::new();
    for node in 0..NODES {
        for resp3 in [false, true] {
            let mut raw = Raw::connect(&cluster, node, resp3).await;
            subscribe(&mut raw, resp3, "SUBSCRIBE", "b4:ch", 1).await;
            channel.push(raw);
        }
        // unequal counts: node i holds i more channel subscribers
        for _ in 0..node {
            let mut raw = Raw::connect(&cluster, node, false).await;
            subscribe(&mut raw, false, "SUBSCRIBE", "b4:ch", 1).await;
            channel.push(raw);
        }
        for resp3 in [false, true] {
            let mut raw = Raw::connect(&cluster, node, resp3).await;
            subscribe(&mut raw, resp3, "PSUBSCRIBE", "b4:c*", 1).await;
            pattern.push(raw);
            let mut raw = Raw::connect(&cluster, node, resp3).await;
            subscribe(&mut raw, resp3, "SSUBSCRIBE", "b4:sh", 1).await;
            shard.push(raw);
        }
    }
    for node in 0..NODES {
        let mut c = cluster.client(node);
        assert_eq!(
            query(&mut c, &["PUBSUB", "NUMSUB", "b4:ch", "none"]).await,
            Value::Array(vec![
                Value::BulkString(b"b4:ch".to_vec()),
                Value::Int(2 + node as i64),
                Value::BulkString(b"none".to_vec()),
                Value::Int(0),
            ]),
            "NUMSUB on node {node}"
        );
        // distinct patterns, not subscriptions
        assert_eq!(query(&mut c, &["PUBSUB", "NUMPAT"]).await, Value::Int(1));
        assert_eq!(
            query(&mut c, &["PUBSUB", "CHANNELS", "b4:*"]).await,
            strings(&["b4:ch"])
        );
        assert_eq!(
            query(&mut c, &["PUBSUB", "SHARDCHANNELS"]).await,
            strings(&["b4:sh"])
        );
        assert_eq!(
            query(&mut c, &["PUBSUB", "SHARDNUMSUB", "b4:sh"]).await,
            Value::Array(vec![Value::BulkString(b"b4:sh".to_vec()), Value::Int(2)])
        );
    }

    // the origin answers with its own receiver count: channel and pattern subscribers
    let publishers: Vec<_> = (0..NODES)
        .map(|node| {
            let mut c = cluster.client(node);
            tokio::spawn(async move {
                let receivers = 4 + node as i64;
                for j in 0..N {
                    let msg = format!("p{node}:{j}");
                    if j % 5 == 4 {
                        let mut pipe = redis::pipe();
                        pipe.atomic()
                            .cmd("PUBLISH")
                            .arg("b4:ch")
                            .arg(&msg)
                            .cmd("SPUBLISH")
                            .arg("b4:sh")
                            .arg(&msg);
                        let reply = c.query_pipe(&pipe).await.expect("MULTI PUBLISH");
                        assert_eq!(
                            reply,
                            Value::Array(vec![Value::Int(receivers), Value::Int(2)]),
                            "EXEC on node {node}"
                        );
                    } else {
                        for (cmd, channel, want) in
                            [("PUBLISH", "b4:ch", receivers), ("SPUBLISH", "b4:sh", 2)]
                        {
                            let reply = c
                                .query(redis::cmd(cmd).arg(channel).arg(&msg))
                                .await
                                .expect("PUBLISH");
                            assert_eq!(reply, Value::Int(want), "{cmd} on node {node}");
                        }
                    }
                }
            })
        })
        .collect();
    for p in publishers {
        p.await.expect("publisher");
    }

    let total = N * NODES;
    let mut orders = BTreeMap::<&str, Vec<Vec<String>>>::new();
    for (kind, group) in [
        ("message", &mut channel),
        ("pmessage", &mut pattern),
        ("smessage", &mut shard),
    ] {
        for raw in group.iter_mut() {
            let got = raw.messages(total).await;
            assert!(got.iter().all(|(k, _, _)| k == kind), "{got:?}");
            let payloads: Vec<String> = got.into_iter().map(|(_, _, p)| p).collect();
            orders.entry(kind).or_default().push(payloads);
        }
    }
    let first = orders["message"][0].clone();
    for (kind, seqs) in &orders {
        for seq in seqs {
            // channel and pattern subscribers see PUBLISH in one log order; the shard channel its own
            if *kind != "smessage" {
                assert_eq!(seq, &first, "{kind} order differs");
            } else {
                assert_eq!(seq, &orders["smessage"][0], "smessage order differs");
            }
            let mut sorted = seq.clone();
            sorted.sort();
            let mut want: Vec<String> = (0..NODES)
                .flat_map(|n| (0..N).map(move |j| format!("p{n}:{j}")))
                .collect();
            want.sort();
            assert_eq!(sorted, want, "{kind}: each message exactly once");
            for node in 0..NODES {
                let own: Vec<usize> = seq
                    .iter()
                    .filter_map(|p| p.strip_prefix(&format!("p{node}:")))
                    .map(|j| j.parse().unwrap())
                    .collect();
                assert_eq!(own, (0..N).collect::<Vec<_>>(), "publisher {node} order");
            }
        }
    }
    // nothing beyond the published messages
    for raw in channel.iter_mut().chain(&mut pattern).chain(&mut shard) {
        let reply = raw.call(&["PING", "end"]).await;
        assert!(
            matches!(&reply, F::Array(Some(p)) if p[0] == F::bulk("pong"))
                || reply == F::bulk("end"),
            "{reply:?}"
        );
    }
    // the receiver counts differ per node; the data must not
    assert_converged(&cluster).await;
}

/// a subscribed RESP3 client reads and writes, its replies interleaved with pushes in valkey's
/// order; a subscribed RESP2 client follows valkey's context rules; the pinned connections of a
/// node are bounded
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_subscribed_clients_follow_valkey_rules() {
    const ROUNDS: usize = 20;
    let cluster = start(ClusterOpts::default()).await;
    let mut c = Raw::connect(&cluster, 0, true).await;
    subscribe(&mut c, true, "SUBSCRIBE", "b4r:ch", 1).await;
    let mut pushes = Vec::new();
    assert_eq!(
        c.reply(&["SET", "b4r:k", "1"], &mut pushes).await,
        F::Simple("OK".into())
    );
    assert_eq!(c.reply(&["GET", "b4r:k"], &mut pushes).await, F::bulk("1"));
    // a self-publish: the receiver count, then the message
    c.send(&["PUBLISH", "b4r:ch", "self"]).await;
    assert_eq!(c.frame().await, F::Int(1));
    assert_eq!(c.frame().await.message().unwrap().2, "self");

    let other = {
        let mut p = cluster.client(1);
        tokio::spawn(async move {
            for j in 0..ROUNDS {
                let reply = p
                    .query(redis::cmd("PUBLISH").arg("b4r:ch").arg(format!("o:{j}")))
                    .await
                    .expect("PUBLISH on node 1");
                // no subscriber on node 1
                assert_eq!(reply, Value::Int(0));
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    for j in 0..ROUNDS {
        let n = j as i64 + 1;
        assert_eq!(c.reply(&["INCR", "b4r:n"], &mut pushes).await, F::Int(n));
        assert_eq!(
            c.reply(&["GET", "b4r:n"], &mut pushes).await,
            F::bulk(&n.to_string())
        );
        assert_eq!(
            c.reply(&["MULTI"], &mut pushes).await,
            F::Simple("OK".into())
        );
        let mine = format!("s:{j}");
        for args in [["PUBLISH", "b4r:ch", mine.as_str()], ["INCR", "b4r:n", ""]] {
            let args: Vec<&str> = args.into_iter().filter(|a| !a.is_empty()).collect();
            assert_eq!(
                c.reply(&args, &mut pushes).await,
                F::Simple("QUEUED".into())
            );
        }
        let exec = c.reply(&["EXEC"], &mut pushes).await;
        assert_eq!(exec, F::Array(Some(vec![F::Int(1), F::Int(n + 1)])));
        // the push of the transaction's own PUBLISH comes right after its EXEC reply
        let own = c.frame().await;
        assert_eq!(own.message().expect("own push").2, mine, "round {j}");
        pushes.push(own);
        assert_eq!(c.reply(&["DECR", "b4r:n"], &mut pushes).await, F::Int(n));
    }
    other.await.expect("publisher");
    let mut seen: Vec<String> = pushes.iter().filter_map(F::message).map(|m| m.2).collect();
    while seen.iter().filter(|p| p.starts_with("o:")).count() < ROUNDS {
        seen.push(c.frame().await.message().expect("message").2);
    }
    let others: Vec<String> = seen
        .iter()
        .filter(|p| p.starts_with("o:"))
        .cloned()
        .collect();
    assert_eq!(
        others,
        (0..ROUNDS).map(|j| format!("o:{j}")).collect::<Vec<_>>()
    );
    let mine: Vec<String> = seen
        .iter()
        .filter(|p| p.starts_with("s:"))
        .cloned()
        .collect();
    assert_eq!(
        mine,
        (0..ROUNDS).map(|j| format!("s:{j}")).collect::<Vec<_>>()
    );

    // reads follow the client's SELECT on the pinned connection
    pushes.clear();
    let ok = F::Simple("OK".into());
    assert_eq!(c.reply(&["SELECT", "3"], &mut pushes).await, ok);
    assert_eq!(c.reply(&["SET", "b4r:db", "v3"], &mut pushes).await, ok);
    assert_eq!(
        c.reply(&["GET", "b4r:db"], &mut pushes).await,
        F::bulk("v3")
    );
    assert_eq!(c.reply(&["SELECT", "0"], &mut pushes).await, ok);
    assert_eq!(c.reply(&["GET", "b4r:db"], &mut pushes).await, F::Null);
    assert!(pushes.is_empty(), "{pushes:?}");
    // HELLO 2 while subscribed: RESP2 messages and the RESP2 subscribed state from then on
    let hello = c.call(&["HELLO", "2"]).await;
    assert!(
        matches!(&hello, F::Array(Some(f)) if f.len() == 14),
        "{hello:?}"
    );
    assert!(
        c.call(&["GET", "b4r:k"])
            .await
            .text()
            .starts_with("ERR Can't execute 'get'")
    );
    let reply = query(&mut cluster.client(1), &["PUBLISH", "b4r:ch", "h2"]).await;
    assert_eq!(reply, Value::Int(0));
    assert_eq!(
        c.frame().await,
        F::Array(Some(vec![
            F::bulk("message"),
            F::bulk("b4r:ch"),
            F::bulk("h2")
        ]))
    );

    // RESP2: only the subscribe family, PING, QUIT and RESET while subscribed
    let mut d = Raw::connect(&cluster, 2, false).await;
    assert_eq!(d.call(&["MULTI"]).await, F::Simple("OK".into()));
    assert_eq!(
        d.call(&["SUBSCRIBE", "x"]).await,
        F::Error("ERR command inside MULTI is not supported".into())
    );
    assert!(d.call(&["EXEC"]).await.text().starts_with("EXECABORT"));
    subscribe(&mut d, false, "SUBSCRIBE", "b4r:ch", 1).await;
    subscribe(&mut d, false, "SSUBSCRIBE", "b4r:sh", 1).await;
    let context = |name: &str| {
        F::Error(format!(
            "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
        ))
    };
    assert_eq!(d.call(&["GET", "b4r:k"]).await, context("get"));
    assert_eq!(d.call(&["SET", "b4r:k", "2"]).await, context("set"));
    assert_eq!(d.call(&["CLIENT", "ID"]).await, context("client|id"));
    assert_eq!(
        d.call(&["PING"]).await,
        F::Array(Some(vec![F::bulk("pong"), F::bulk("")]))
    );
    assert_eq!(
        d.call(&["UNSUBSCRIBE"]).await,
        confirm(false, "unsubscribe", "b4r:ch", 0)
    );
    // still subscribed to a shard channel
    assert_eq!(d.call(&["GET", "b4r:k"]).await, context("get"));
    assert_eq!(
        d.call(&["SUNSUBSCRIBE", "b4r:sh"]).await,
        confirm(false, "sunsubscribe", "b4r:sh", 0)
    );
    assert_eq!(d.call(&["PING"]).await, F::Simple("PONG".into()));
    assert_eq!(d.call(&["GET", "b4r:k"]).await, F::bulk("1"));
    subscribe(&mut d, false, "PSUBSCRIBE", "b4r:*", 1).await;
    assert_eq!(d.call(&["RESET"]).await, F::Simple("RESET".into()));
    assert_eq!(d.call(&["GET", "b4r:k"]).await, F::bulk("1"));
    subscribe(&mut d, false, "SUBSCRIBE", "b4r:ch", 1).await;
    assert_eq!(d.call(&["QUIT"]).await, F::Simple("OK".into()));
    assert_eq!(d.next().await, None);

    // the bound: MAX_PINNED subscribers on node 1, then the next is refused until one leaves
    let mut held = Vec::new();
    for _ in 0..MAX_PINNED {
        let mut raw = Raw::connect(&cluster, 1, false).await;
        subscribe(&mut raw, false, "SUBSCRIBE", "b4r:bound", 1).await;
        held.push(raw);
    }
    let mut extra = Raw::connect(&cluster, 1, false).await;
    assert_eq!(
        extra.call(&["SUBSCRIBE", "b4r:bound"]).await,
        F::Error("ERR max number of clients reached".into())
    );
    // a connection without a subscription leaves nothing, and needs no pinned connection for it
    assert_eq!(
        extra.call(&["UNSUBSCRIBE", "x"]).await,
        confirm(false, "unsubscribe", "x", 0)
    );
    assert_eq!(
        held[0].call(&["UNSUBSCRIBE"]).await,
        confirm(false, "unsubscribe", "b4r:bound", 0)
    );
    subscribe(&mut extra, false, "SUBSCRIBE", "b4r:bound", 1).await;
}

/// a backend that needs a rebuild closes the node's subscribers before the replay, so a replayed
/// PUBLISH reaches nobody; subscribers on the other nodes keep receiving
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_backend_rebuild_closes_subscribers() {
    const VICTIM: usize = 0;
    let mut cluster = start(ClusterOpts::default()).await;
    let mut victims = Vec::new();
    for resp3 in [false, true] {
        let mut raw = Raw::connect(&cluster, VICTIM, resp3).await;
        subscribe(&mut raw, resp3, "SUBSCRIBE", "b4x:ch", 1).await;
        victims.push(raw);
    }
    let mut redirects = Vec::new();
    for (resp3, broadcast) in [(true, false), (true, true), (false, false)] {
        redirects
            .push(super::client_admin::bare_redirect(&cluster, VICTIM, resp3, broadcast).await);
    }
    let mut survivor = Raw::connect(&cluster, 1, false).await;
    subscribe(&mut survivor, false, "SUBSCRIBE", "b4x:ch", 1).await;
    let mut publisher = cluster.client(1);
    let publish = |msg: &'static str| {
        let mut cmd = redis::cmd("PUBLISH");
        cmd.arg("b4x:ch").arg(msg);
        cmd
    };
    publisher
        .query(&publish("before"))
        .await
        .expect("PUBLISH before");
    for raw in &mut victims {
        assert_eq!(raw.messages(1).await[0].2, "before");
    }

    // a pending marker and a lost applier connection: the next apply finds the backend unverified
    let mut backend = cluster.backend(VICTIM);
    for cmd in [
        redis::cmd("SELECT").arg(16).clone(),
        redis::cmd("SET")
            .arg(converge::MARKER)
            .arg("pending")
            .clone(),
        redis::cmd("CLIENT")
            .arg("KILL")
            .arg("NAME")
            .arg("valkeyraft-applier")
            .clone(),
    ] {
        backend.query(&cmd).await.expect("prepare the backend");
    }
    publisher
        .query(&publish("during"))
        .await
        .expect("PUBLISH during");
    cluster
        .wait_log(VICTIM, "backend flushed", WAIT)
        .await
        .expect("node 0 rebuilds its backend");
    for (i, raw) in victims.iter_mut().enumerate() {
        assert_eq!(
            raw.next().await,
            None,
            "subscriber {i} on the rebuilt node is closed"
        );
    }
    for (mut origin, mut target) in redirects {
        assert_eq!(origin.next().await, None);
        assert_eq!(target.next().await, None);
    }
    cluster
        .wait_ready(VICTIM, READY_TIMEOUT)
        .await
        .expect("node 0 serves again");
    let mut fresh = Raw::connect(&cluster, VICTIM, true).await;
    subscribe(&mut fresh, true, "SUBSCRIBE", "b4x:ch", 1).await;
    publisher
        .query(&publish("after"))
        .await
        .expect("PUBLISH after");
    // the replay of earlier messages reached nobody
    assert_eq!(fresh.messages(1).await[0].2, "after");
    let got: Vec<String> = survivor
        .messages(3)
        .await
        .into_iter()
        .map(|m| m.2)
        .collect();
    assert_eq!(got, ["before", "during", "after"]);
    // the rebuilt backend replayed every publish to nobody and holds the same data
    assert_converged(&cluster).await;
}

/// a read of a subscribed RESP3 client runs on its pinned connection inside a store turn, so it
/// waits for an apply batch as a pool read does (A9, extended to pinned connections by B0)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b4_pinned_read_waits_for_apply_batch() {
    let cluster = start(ClusterOpts::default()).await;
    let mut backend = cluster.backend(0);
    let mut c = Raw::connect(&cluster, 0, true).await;
    subscribe(&mut c, true, "SUBSCRIBE", "b4f:ch", 1).await;
    let mut pushes = Vec::new();
    let set = ["SET", "b4f:k", "old"];
    assert_eq!(c.reply(&set, &mut pushes).await, F::Simple("OK".into()));

    pause_writes(&mut backend).await;
    let mut writer = cluster.client(0).with_timeout(WAIT * 2);
    let write = tokio::spawn(async move {
        writer
            .query(redis::cmd("SET").arg("b4f:k").arg("new"))
            .await
    });
    wait_for_blocked_apply(&mut backend).await;
    c.send(&["GET", "b4f:k"]).await;
    let early = timeout(Duration::from_millis(100), c.frame()).await;
    assert!(
        early.is_err(),
        "pinned GET during a blocked apply: {early:?}"
    );
    // the backend itself answers reads during the write-only pause: the node held the GET back
    assert_eq!(
        query(&mut backend, &["GET", "b4f:k"]).await,
        Value::BulkString(b"old".to_vec())
    );
    unpause(&mut backend).await;
    assert_eq!(c.frame().await, F::bulk("new"));
    assert_eq!(write.await.expect("write task").expect("SET"), Value::Okay);
}
