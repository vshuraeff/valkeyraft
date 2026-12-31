//! decisions B6 end to end: NOAUTH and the clients that authenticate, an ACL user enforced on every
//! node, the ACL after a node or backend restart, and no password in node logs or WALs.
//! the passwords below are fixtures; no assertion message prints them.

use std::{
    collections::BTreeMap,
    io::Write,
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use redis::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, ToSocketAddrs},
    time::sleep,
};
use valkeyraft_check::{
    client::{CallError, Client},
    cluster::{
        Cluster, ClusterOpts, IMAGE, NODES, PROFILE_OPTS, READY_TIMEOUT, RunLock, Secret, docker,
        valkey_flags,
    },
    converge,
};
use valkeyraft_resp::{frame_len, parse_bulk, split_array};
use valkeyraft_testbed::{IDENTITY, LastWill};

use super::{assert_converged, pubsub, save_backend, start, valkey_cli_command};

const ADMIN_PW: &str = "fixture-admin-7f3a";
const ALICE_PW: &str = "fixture-alice-91c2";
const OPS_PW: &str = "fixture-ops-4d10";
const READER_PW: &str = "fixture-reader-25e8";
const BOB_PW: &str = "fixture-bob-c71d";
/// passwords that the origin refuses inside a rule: they must reach no log or file
const PCT_PW: &str = "fixture-pct-3e8a";
const ESC_PW: &str = "fixture-esc-61d4";
const USER_PW: &str = "fixture-user-5e21";
/// of a `default` whose password nobody knows any more, and the next one
const LOST_PW: &str = "fixture-lost-b83e";
const NEXT_PW: &str = "fixture-next-09fa";
const PASSWORDS: [&str; 10] = [
    ADMIN_PW, ALICE_PW, OPS_PW, READER_PW, BOB_PW, PCT_PW, ESC_PW, USER_PW, LOST_PW, NEXT_PW,
];

fn opts() -> ClusterOpts {
    ClusterOpts {
        password: Some(Secret(ADMIN_PW.into())),
        // the leak check reads everything the nodes log
        log_filter: Some("debug".into()),
        ..ClusterOpts::default()
    }
}

/// valkey-cli takes commands on stdin so passwords stay out of argv
fn valkey_cli(cluster: &Cluster, node: usize, input: &str) -> String {
    let mut child = valkey_cli_command(cluster, node)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("valkey-cli");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let out = child.wait_with_output().expect("valkey-cli");
    assert!(out.status.success(), "valkey-cli failed");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn failed(result: Result<Value, CallError>) -> String {
    match result {
        Err(CallError::Failed(message)) => message,
        other => panic!("expected an error reply, got {other:?}"),
    }
}

async fn strings(c: &mut Client, args: &[&str]) -> Vec<String> {
    let mut cmd = redis::cmd(args[0]);
    for a in &args[1..] {
        cmd.arg(*a);
    }
    let mut v: Vec<String> = c.query_as(&cmd).await.expect("string array");
    v.sort();
    v
}

async fn sync_all(cluster: &Cluster) {
    for i in 0..NODES {
        cluster.client(i).sync().await.expect("RING SYNC");
    }
}

/// no fixture password in any node log, and none in any file of the run: configs, WALs (B6)
fn assert_no_password_leaked(cluster: &Cluster) {
    for i in 0..NODES {
        let log = cluster.log(i);
        assert!(!log.is_empty(), "node {i} logged nothing");
        for (n, pw) in PASSWORDS.iter().enumerate() {
            assert!(
                !log.contains(pw),
                "node {i} log holds fixture password #{n}"
            );
        }
    }
    fn walk(dir: &Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, files);
            } else if path.is_file() {
                files.push(path);
            }
        }
    }
    let mut files = Vec::new();
    walk(cluster.dir(), &mut files);
    let mut logs = std::collections::BTreeSet::new();
    for file in files {
        // the password file is the fixture itself
        if file.file_name().is_some_and(|n| n == "password") {
            continue;
        }
        if file.extension().is_some_and(|ext| ext == "seg") {
            logs.insert(file.parent().unwrap().to_owned());
        }
        let bytes = std::fs::read(&file).unwrap();
        for (n, pw) in PASSWORDS.iter().enumerate() {
            assert!(
                !bytes.windows(pw.len()).any(|w| w == pw.as_bytes()),
                "{} holds fixture password #{n}",
                file.display()
            );
        }
    }
    for node in 0..NODES {
        assert!(logs.contains(&cluster.dir().join(format!("node{node}/log"))));
    }
}

/// (a) NOAUTH as in valkey, then redis-rs and valkey-cli authenticate; (b) a user created through
/// node 0 is enforced on nodes 1 and 2 and its deletion closes its connections; (d) no password leaks
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_authentication_and_users_on_every_node() {
    // the other scenarios read the log as text
    let cluster = start(ClusterOpts {
        log_format: "json",
        ..opts()
    })
    .await;
    b6_password_rules_valkey_reads_differently_are_refused(&cluster).await;
    let addr = cluster.addr(1);

    // (a) without authentication
    let noauth = "-NOAUTH Authentication required.\r\n";
    assert_eq!(fresh(&addr, b"PING\r\n").await, noauth);
    assert_eq!(fresh(&addr, b"GET k\r\n").await, noauth);
    assert_eq!(fresh(&addr, b"NOSUCH\r\n").await, noauth);
    assert!(
        fresh(&addr, b"HELLO 3\r\n")
            .await
            .starts_with("-NOAUTH HELLO must be called")
    );
    assert_eq!(
        fresh(&addr, b"AUTH default wrong\r\n").await,
        "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
    );
    assert_eq!(fresh(&addr, b"RESET\r\n").await, "+RESET\r\n");
    let anonymous = Client::new(1, addr.clone())
        .query(&redis::cmd("PING"))
        .await;
    assert!(anonymous.is_err(), "an unauthenticated client cannot PING");

    // redis-rs over RESP2 (AUTH) and RESP3 (HELLO 3 AUTH)
    let mut admin = cluster.client(0);
    assert_eq!(
        admin.query_as::<String>(&redis::cmd("PING")).await.unwrap(),
        "PONG"
    );
    let mut r3 = cluster.client(2).with_resp3();
    assert_eq!(
        r3.query_as::<String>(redis::cmd("ACL").arg("WHOAMI"))
            .await
            .unwrap(),
        "default"
    );
    // valkey-cli from inside a backend container, the password on stdin
    let cli = valkey_cli(
        &cluster,
        1,
        &format!("AUTH default {ADMIN_PW}\nPING\nACL WHOAMI\n"),
    );
    assert_eq!(cli.lines().collect::<Vec<_>>(), ["OK", "PONG", "default"]);
    let cli = valkey_cli(
        &cluster,
        2,
        &format!("HELLO 3 AUTH default {ADMIN_PW}\nPING\n"),
    );
    assert!(
        cli.lines().any(|l| l == "PONG"),
        "HELLO AUTH through valkey-cli"
    );

    // (b) a user created through node 0
    let setuser = redis::cmd("ACL")
        .arg(&["SETUSER", "alice", "on"])
        .arg(format!(">{ALICE_PW}"))
        .arg(&["~a:*", "+get", "+set", "+ping", "+acl|whoami"])
        .clone();
    assert_eq!(admin.query(&setuser).await.unwrap(), Value::Okay);
    sync_all(&cluster).await;
    let lists: Vec<Vec<String>> = {
        let mut v = Vec::new();
        for i in 0..NODES {
            v.push(strings(&mut cluster.client(i), &["ACL", "LIST"]).await);
        }
        v
    };
    assert!(
        lists.iter().all(|l| l == &lists[0]),
        "ACL LIST differs between nodes"
    );
    assert!(lists[0].iter().any(|l| l.starts_with("user alice on #")));
    assert!(
        lists[0].iter().all(|l| !l.contains("vr:")),
        "names are shown without vr:"
    );

    let mut alices = Vec::new();
    for i in 1..NODES {
        let mut alice = Client::new(i, cluster.addr(i)).with_auth("alice", ALICE_PW);
        assert_eq!(
            alice
                .query(redis::cmd("SET").arg(format!("a:{i}")).arg("v"))
                .await
                .unwrap(),
            Value::Okay
        );
        assert_eq!(
            alice
                .query_as::<String>(redis::cmd("GET").arg(format!("a:{i}")))
                .await
                .unwrap(),
            "v"
        );
        assert_eq!(
            failed(alice.query(redis::cmd("SET").arg("b:1").arg("v")).await),
            "NOPERM No permissions to access a key"
        );
        assert_eq!(
            failed(alice.query(redis::cmd("DEL").arg("a:1")).await),
            "NOPERM User alice has no permissions to run the 'del' command"
        );
        assert_eq!(
            alice
                .query_as::<String>(redis::cmd("ACL").arg("WHOAMI"))
                .await
                .unwrap(),
            "alice"
        );
        let wrong = Client::new(i, cluster.addr(i)).with_auth("alice", "not-it");
        let mut wrong = wrong;
        assert!(wrong.query(&redis::cmd("PING")).await.is_err());
        alices.push(alice);
    }
    // this node's own log of denials
    let Value::Array(log) = cluster
        .client(1)
        .query(redis::cmd("ACL").arg("LOG"))
        .await
        .unwrap()
    else {
        panic!("ACL LOG is not an array");
    };
    let text = format!("{log:?}");
    for needle in ["\"key\"", "\"command\"", "\"auth\"", "\"alice\"", "\"del\""] {
        assert!(text.contains(needle), "ACL LOG lacks {needle}");
    }

    // deletion through node 0 closes alice's connections on nodes 1 and 2
    assert_eq!(
        admin
            .query(redis::cmd("ACL").arg("DELUSER").arg("alice"))
            .await
            .unwrap(),
        Value::Int(1)
    );
    // a node that has answered it has applied the deletion, and serves none of her connections after that
    sync_all(&cluster).await;
    for alice in &mut alices {
        assert!(
            alice.query(&redis::cmd("PING")).await.is_err(),
            "deleted user still served"
        );
    }
    assert_no_password_leaked(&cluster);
    for node in 0..NODES {
        let log = cluster.log(node);
        let json = log
            .lines()
            .all(|l| l.starts_with("{\"timestamp\"") && l.ends_with('}'));
        assert!(json, "node {node} wrote a line that is not json");
        assert!(log.contains("\"level\":\"DEBUG\""), "node {node}");
        for event in ["start", "peer_up", "ready"] {
            assert!(
                log.contains(&format!("\"event\":\"{event}\"")),
                "node {node}: no {event}"
            );
        }
    }
}

/// (c) a node restarted at a retained marker, and one whose persisted backend restarted, get the ACL
/// of the others back, with the initial user disabled and a failed SETUSER in the log; (d) no
/// password leaks
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_acl_after_node_and_backend_restarts() {
    const VICTIM: usize = 0;
    let mut cluster = start(ClusterOpts {
        // it loads what it has saved
        private_backends: &[VICTIM],
        ..opts()
    })
    .await;
    let mut admin = cluster.client(1);
    let ops_rule = format!(">{OPS_PW}");
    let alice_rule = format!(">{ALICE_PW}");
    let ops = ["SETUSER", "ops", "on", &ops_rule, "~*", "&*", "+@all"];
    assert_eq!(admin.query(&acl(&ops)).await.unwrap(), Value::Okay);
    let alice = ["SETUSER", "alice", "on", &alice_rule, "~a:*", "+get"];
    assert_eq!(admin.query(&acl(&alice)).await.unwrap(), Value::Okay);
    let refused = failed(
        admin
            .query(&acl(&["SETUSER", "alice", "+set", "role=missing"]))
            .await,
    );
    assert!(refused.ends_with("The specified ACL role does not exist"));
    // mixed names are refused atomically; disabling the initial user is permitted. a reply says that its own
    // node has applied the user, and the others can lack him until they answer a sync
    sync_all(&cluster).await;
    cluster.set_credentials("ops", Secret(OPS_PW.into()));
    let mut ops_client = cluster.client(2);
    assert_eq!(
        failed(
            ops_client
                .query(&acl(&["DELUSER", "alice", "default"]))
                .await
        ),
        "ERR The 'default' user cannot be removed"
    );
    assert_eq!(
        ops_client
            .query(&acl(&["SETUSER", "default", "off"]))
            .await
            .unwrap(),
        Value::Okay
    );
    sync_all(&cluster).await;
    let mut lists = Vec::new();
    for i in 0..NODES {
        lists.push(strings(&mut cluster.client(i), &["ACL", "LIST"]).await);
    }
    assert!(lists.iter().all(|l| l == &lists[0]));
    assert_eq!(lists[0].len(), 3, "alice, default and ops");
    assert!(
        lists[0]
            .iter()
            .any(|l| l.starts_with("user alice on #") && l.ends_with("-@all +get"))
    );

    // the backend process stays: the node resumes at the marker and restores the ACL from db 16. a kill in the
    // middle of a batch would leave a marker that it cannot resume at
    cluster.quiesce(READY_TIMEOUT).await.expect("quiesce");
    let boot = cluster.log_len(VICTIM);
    cluster.restart(VICTIM).await.expect("node restart");
    let log = cluster.log(VICTIM).split_off(boot);
    assert!(
        log.contains("resuming at the backend marker"),
        "the backend was rebuilt"
    );
    let restored = strings(&mut cluster.client(VICTIM), &["ACL", "LIST"]).await;
    assert_eq!(restored, lists[0], "ACL LIST at the retained marker");

    // persist the backend with its node stopped, then restart it: the marker and db 16 stay,
    // the ACL users do not (probe D6). the node rebuilds that backend (A9)
    cluster.kill(VICTIM);
    let backend = cluster.backend_addrs()[VICTIM].clone();
    save_backend(&cluster, VICTIM).await;
    cluster
        .restart_backend(VICTIM)
        .await
        .expect("restart backend");
    let snapshot = converge::snapshot(&backend).await.expect("inspect backend");
    assert!(snapshot.marker.is_some(), "the marker is retained");
    let users: Vec<String> = cluster
        .backend(VICTIM)
        .query_as(redis::cmd("ACL").arg("USERS"))
        .await
        .unwrap();
    assert_eq!(users, ["default"], "the restart dropped the client users");

    cluster.restart(VICTIM).await.expect("node restart");
    let restored = strings(&mut cluster.client(VICTIM), &["ACL", "LIST"]).await;
    assert_eq!(restored, lists[0], "ACL LIST after the replay");
    let disabled = Client::new(VICTIM, cluster.addr(VICTIM))
        .with_auth("default", ADMIN_PW)
        .query(&redis::cmd("PING"))
        .await;
    assert!(
        failed(disabled).starts_with("connect"),
        "the disabled initial user cannot sign in"
    );
    let mut alice = Client::new(VICTIM, cluster.addr(VICTIM)).with_auth("alice", ALICE_PW);
    for name in ["default", "default\0x"] {
        assert_eq!(
            failed(alice.query(&acl(&["DELUSER", name])).await),
            "NOPERM User alice has no permissions to run the 'acl|deluser' command"
        );
    }
    assert_eq!(
        failed(alice.query(redis::cmd("SET").arg("a:1").arg("v")).await),
        "NOPERM User alice has no permissions to run the 'set' command",
        "the failed SETUSER changed nothing"
    );
    assert_no_password_leaked(&cluster);
}

/// a raw RESP connection: bytes read past one reply stay for the next
struct Raw {
    stream: TcpStream,
    input: Vec<u8>,
}

impl Raw {
    async fn connect(addr: impl ToSocketAddrs) -> std::io::Result<Raw> {
        Ok(Raw {
            stream: TcpStream::connect(addr).await?,
            input: Vec::new(),
        })
    }
}

/// one command on an open connection: its whole reply frame, read within two seconds; `<closed>`
/// when the connection ends first, `<no reply>` after the deadline (a reply can span
/// several reads, and one read can hold the start of the next reply)
async fn line_reply(s: &mut Raw, command: &[u8]) -> String {
    if s.stream.write_all(command).await.is_err() {
        return "<closed>".into();
    }
    let read = async {
        loop {
            match frame_len(&s.input) {
                Ok(Some(len)) => {
                    let frame: Vec<u8> = s.input.drain(..len).collect();
                    return String::from_utf8_lossy(&frame).into_owned();
                }
                Ok(None) => {}
                Err(_) => return "<invalid reply>".into(),
            }
            let mut buf = [0; 4096];
            match s.stream.read(&mut buf).await {
                Ok(n) if n > 0 => s.input.extend_from_slice(&buf[..n]),
                _ => return "<closed>".into(),
            }
        }
    };
    tokio::time::timeout(READY_TIMEOUT, read)
        .await
        .unwrap_or_else(|_| "<no reply>".into())
}

/// a reply longer than one read, written in two parts with the next reply behind it,
/// comes back whole, and the next one from the bytes already read
#[tokio::test]
async fn line_reply_reads_whole_frames() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let long = format!("${}\r\n{}\r\n", 600, "x".repeat(600));
    let server = tokio::spawn({
        let long = long.clone();
        async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0; 64];
            let _ = s.read(&mut buf).await.unwrap();
            s.write_all(&long.as_bytes()[..300]).await.unwrap();
            s.flush().await.unwrap();
            sleep(Duration::from_millis(100)).await;
            let rest = [&long.as_bytes()[300..], b"+OK\r\n"].concat();
            s.write_all(&rest).await.unwrap();
            // hold the connection until the client has read both replies
            let _ = s.read(&mut buf).await;
        }
    });
    let mut s = Raw::connect(addr).await.unwrap();
    assert_eq!(line_reply(&mut s, b"GET long\r\n").await, long);
    assert_eq!(line_reply(&mut s, b"PING\r\n").await, "+OK\r\n");
    drop(s);
    server.await.unwrap();
}

/// a node that comes back on an empty backend replays
/// its log and then catches up with its peers; until it is ready no connection may sign in. here
/// the node missed the entries that gave the nopass `default` a password and rotated alice's, and
/// its peers stay paused, so its ACL is behind the decided log for as long as the test likes. a
/// connection opened then must not keep that stale sign-in once the node is ready
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_no_sign_in_while_the_acl_is_behind() {
    const VICTIM: usize = 2;
    const OLD_PW: &str = "fixture-alice-old-0b9e";
    let mut cluster = start(ClusterOpts::default()).await;
    let mut admin = cluster.client(0);
    let old_rule = format!(">{OLD_PW}");
    let alice = ["SETUSER", "alice", "on", &old_rule, "~*", "+@all"];
    assert_eq!(admin.query(&acl(&alice)).await.unwrap(), Value::Okay);
    sync_all(&cluster).await;

    // the victim misses the password changes
    cluster.kill(VICTIM);
    let new_rule = format!(">{ALICE_PW}");
    let rotate = ["SETUSER", "alice", "resetpass", &new_rule];
    assert_eq!(admin.query(&acl(&rotate)).await.unwrap(), Value::Okay);
    let admin_rule = format!(">{ADMIN_PW}");
    assert_eq!(
        admin
            .query(&acl(&["SETUSER", "default", &admin_rule]))
            .await
            .unwrap(),
        Value::Okay
    );
    cluster.set_credentials("default", Secret(ADMIN_PW.into()));
    let mut admin = cluster.client(0);
    assert_eq!(
        admin
            .query(redis::cmd("SET").arg("secret").arg("s3cr3t"))
            .await
            .unwrap(),
        Value::Okay
    );

    // cold start on an empty backend while the peers are paused
    cluster
        .restart_backend(VICTIM)
        .await
        .expect("restart backend");
    for peer in (0..NODES).filter(|&i| i != VICTIM) {
        cluster.pause(peer).expect("pause peer");
    }
    cluster.start_node(VICTIM).expect("start node");
    let addr = cluster.addr(VICTIM);
    let until = Instant::now() + Duration::from_secs(4);
    let mut opened = Vec::new();
    let mut replies: BTreeMap<String, usize> = BTreeMap::new();
    let old_auth = format!("AUTH alice {OLD_PW}\r\n");
    // a busy host can start the node so late that it answers nothing in that time: go on until it has
    // said LOADING once. it stays behind as long as its peers are paused. one limit holds for all of
    // it, because each call can wait that long for its reply
    let observed = tokio::time::timeout(READY_TIMEOUT, async {
        while Instant::now() < until || !replies.contains_key("-LOADING") {
            for command in [b"PING\r\n".as_slice(), old_auth.as_bytes()] {
                let Ok(mut s) = Raw::connect(&addr).await else {
                    continue;
                };
                let reply = line_reply(&mut s, command).await;
                let kind = reply.split([' ', '\r']).next().unwrap_or_default();
                *replies.entry(kind.to_string()).or_default() += 1;
                opened.push(s);
            }
            // fewer connections than the node's limit
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let missing = if replies.contains_key("-LOADING") {
        "reply to the last command"
    } else {
        "-LOADING reply"
    };
    assert!(
        observed.is_ok(),
        "no {missing} from node {VICTIM} within {READY_TIMEOUT:?}: {replies:?}"
    );
    for peer in (0..NODES).filter(|&i| i != VICTIM) {
        cluster.resume(peer).expect("resume peer");
    }
    cluster
        .wait_ready(VICTIM, READY_TIMEOUT)
        .await
        .expect("node ready");
    // every connection opened while the node was behind is still unauthenticated
    let mut later: BTreeMap<String, usize> = BTreeMap::new();
    for s in &mut opened {
        let reply = line_reply(s, b"GET secret\r\n").await;
        let kind = if reply.contains("s3cr3t") {
            "read the key"
        } else {
            reply.split([' ', '\r']).next().unwrap_or_default()
        };
        *later.entry(kind.to_string()).or_default() += 1;
    }
    println!("replies while node {VICTIM} was behind: {replies:?}, once ready: {later:?}");
    assert_eq!(
        later.keys().collect::<Vec<_>>(),
        ["-NOAUTH"],
        "connections opened while the ACL was behind"
    );
    assert_eq!(
        fresh(&addr, b"PING\r\n").await,
        "-NOAUTH Authentication required.\r\n"
    );
    assert_eq!(
        fresh(&addr, old_auth.as_bytes()).await,
        "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
    );
}

/// what a restricted reader (+get ~own:*) and a user with a role may do on one node:
/// RING MODE and RING SYNC, its own keys, and NOPERM for other keys, RING INFO and RING DEBUG; a
/// SORT pattern is refused without read access to every key (probe S1); AUTH queued in MULTI
/// switches the user for the elements after it
async fn restricted_users(cluster: &Cluster, node: usize) {
    let addr = cluster.addr(node);
    let mut reader = Client::new(node, addr.clone()).with_auth("reader", READER_PW);
    let mode: String = reader
        .query_as(redis::cmd("RING").arg("MODE"))
        .await
        .expect("RING MODE");
    assert_eq!(mode, "quorum", "node {node}");
    reader.sync().await.expect("RING SYNC");
    let own: Option<String> = reader
        .query_as(redis::cmd("GET").arg("own:1"))
        .await
        .expect("GET own:1");
    assert_eq!(own.as_deref(), Some("mine"), "node {node}");
    assert_eq!(
        failed(reader.query(redis::cmd("GET").arg("v:1")).await),
        "NOPERM No permissions to access a key"
    );
    let ring = "NOPERM User reader has no permissions to run the 'ring' command";
    assert_eq!(
        failed(reader.query(redis::cmd("RING").arg("INFO")).await),
        ring
    );
    assert_eq!(
        failed(reader.failpoint("none", 1).await.map(|()| Value::Nil)),
        ring
    );
    assert_eq!(
        failed(
            reader
                .query(redis::cmd("SORT").arg("own:l").arg("BY").arg("w*"))
                .await
        ),
        "ERR BY option of SORT denied due to insufficient ACL permissions."
    );

    let mut viewer = Client::new(node, addr.clone()).with_auth("viewer", READER_PW);
    let v: Option<String> = viewer
        .query_as(redis::cmd("GET").arg("v:1"))
        .await
        .expect("GET v:1 through the role");
    assert_eq!(v.as_deref(), Some("seen"));
    assert_eq!(
        failed(viewer.query(redis::cmd("GET").arg("own:1")).await),
        "NOPERM No permissions to access a key"
    );

    let mut s = Raw::connect(&addr).await.expect("connect");
    let admin = format!("AUTH default {ADMIN_PW}\r\n");
    assert_eq!(line_reply(&mut s, admin.as_bytes()).await, "+OK\r\n");
    assert_eq!(line_reply(&mut s, b"MULTI\r\n").await, "+OK\r\n");
    let auth = format!("AUTH reader {READER_PW}\r\n");
    for cmd in [auth.as_bytes(), b"GET own:1\r\n", b"GET v:1\r\n"] {
        assert_eq!(line_reply(&mut s, cmd).await, "+QUEUED\r\n");
    }
    assert_eq!(
        line_reply(&mut s, b"EXEC\r\n").await,
        "*3\r\n+OK\r\n$4\r\nmine\r\n-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to touch the specified keys\r\n",
        "node {node}"
    );
    // the connection is reader's now, who may not run ACL WHOAMI
    assert_eq!(
        line_reply(&mut s, b"ACL WHOAMI\r\n").await,
        "-NOPERM User reader has no permissions to run the 'acl|whoami' command\r\n"
    );
}

/// roles, DIGEST and the client ACL agree on every node
async fn acl_agrees(cluster: &Cluster) -> String {
    let mut digests = Vec::new();
    let mut roles = Vec::new();
    let mut lists = Vec::new();
    for i in 0..NODES {
        let mut c = cluster.client(i);
        digests.push(
            c.query_as::<String>(redis::cmd("ACL").arg("DIGEST"))
                .await
                .expect("DIGEST"),
        );
        roles.push((
            strings(&mut c, &["ACL", "ROLES"]).await,
            c.query(redis::cmd("ACL").arg("GETROLE").arg("viewer"))
                .await
                .expect("GETROLE"),
        ));
        lists.push(strings(&mut c, &["ACL", "LIST"]).await);
    }
    assert!(digests.iter().all(|d| d == &digests[0]), "{digests:?}");
    assert_eq!(digests[0].len(), 64);
    assert!(roles.iter().all(|r| r == &roles[0]));
    assert_eq!(roles[0].0, ["viewer"]);
    assert!(lists.iter().all(|l| l == &lists[0]));
    assert!(lists[0].iter().any(|l| l.starts_with("role viewer ")));
    assert!(
        lists[0].iter().all(|l| !l.contains("vr:")),
        "client names only"
    );
    digests.swap_remove(0)
}

/// ACL permissions across the cluster and through a rebuild of one backend: RING for a restricted
/// reader, roles as ordered ACL writes, DIGEST equal on every node; a user deleted and
/// created again in one pipelined batch (one transaction cannot hold both) closes the
/// sessions signed in before
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_rings_roles_digest_and_rebuild() {
    const VICTIM: usize = 0;
    let mut cluster = start(opts()).await;
    let mut admin = cluster.client(1);
    let reader_rule = format!(">{READER_PW}");
    for call in [
        &[
            "SETUSER",
            "reader",
            "on",
            &reader_rule,
            "+get",
            "+sort",
            "~own:*",
        ][..],
        &["SETROLE", "viewer", "+get", "~v:*"],
        &["SETROLE", "scratch", "+ping"],
        &["SETUSER", "viewer", "on", &reader_rule, "role=viewer"],
    ] {
        assert_eq!(
            admin.query(&acl(call)).await.unwrap(),
            Value::Okay,
            "{call:?}"
        );
    }
    assert_eq!(
        admin
            .query(&acl(&["DELROLE", "scratch", "nosuch"]))
            .await
            .unwrap(),
        Value::Int(1)
    );
    assert_eq!(
        failed(admin.query(&acl(&["DELROLE", "viewer"])).await),
        "ERR Role 'viewer' is assigned to one or more users. Remove it from them first."
    );
    for (key, value) in [("own:1", "mine"), ("v:1", "seen")] {
        assert_eq!(
            admin
                .query(redis::cmd("SET").arg(key).arg(value))
                .await
                .unwrap(),
            Value::Okay
        );
    }
    sync_all(&cluster).await;
    let digest = acl_agrees(&cluster).await;
    for node in 0..NODES {
        restricted_users(&cluster, node).await;
    }

    // bob signs in on node 2, then is deleted and created again with the same password, both
    // pipelined on node 0 so that one apply batch can hold both (one transaction cannot);
    // the old session closes, a new one signs in
    let bob_rule = format!(">{BOB_PW}");
    let bob = ["SETUSER", "bob", "on", &bob_rule, "+@all", "~*"];
    assert_eq!(admin.query(&acl(&bob)).await.unwrap(), Value::Okay);
    sync_all(&cluster).await;
    let mut old = Raw::connect(cluster.addr(2)).await.expect("connect");
    let auth = format!("AUTH bob {BOB_PW}\r\n");
    assert_eq!(line_reply(&mut old, auth.as_bytes()).await, "+OK\r\n");
    let mut pipe = redis::pipe();
    pipe.add_command(acl(&["DELUSER", "bob"]))
        .add_command(acl(&bob));
    assert_eq!(
        admin.query_pipe(&pipe).await.unwrap(),
        Value::Array(vec![Value::Int(1), Value::Okay])
    );
    // a node that has answered it has applied the deletion
    sync_all(&cluster).await;
    assert_eq!(
        line_reply(&mut old, b"PING\r\n").await,
        "<closed>",
        "the session from before the deletion is still served"
    );
    let mut new = Raw::connect(cluster.addr(2)).await.expect("connect");
    assert_eq!(line_reply(&mut new, auth.as_bytes()).await, "+OK\r\n");
    assert_eq!(line_reply(&mut new, b"PING\r\n").await, "+PONG\r\n");
    // an AUTH queued behind WATCH is the only element: it runs when the watch holds, and an
    // aborted EXEC runs nothing, so the connection keeps its user
    let admin_auth = format!("AUTH default {ADMIN_PW}\r\n");
    let reader_auth = format!("AUTH reader {READER_PW}\r\n");
    for (touch, exec, get) in [
        (
            false,
            "*1\r\n+OK\r\n",
            "-NOPERM No permissions to access a key\r\n",
        ),
        (true, "*-1\r\n", "$4\r\nseen\r\n"),
    ] {
        let mut s = Raw::connect(cluster.addr(2)).await.expect("connect");
        assert_eq!(line_reply(&mut s, admin_auth.as_bytes()).await, "+OK\r\n");
        assert_eq!(line_reply(&mut s, b"WATCH own:1\r\n").await, "+OK\r\n");
        if touch {
            assert_eq!(
                admin
                    .query(redis::cmd("SET").arg("own:1").arg("mine"))
                    .await
                    .unwrap(),
                Value::Okay
            );
            sync_all(&cluster).await;
        }
        assert_eq!(line_reply(&mut s, b"MULTI\r\n").await, "+OK\r\n");
        assert_eq!(
            line_reply(&mut s, reader_auth.as_bytes()).await,
            "+QUEUED\r\n"
        );
        assert_eq!(
            line_reply(&mut s, b"EXEC\r\n").await,
            exec,
            "touched {touch}"
        );
        assert_eq!(
            line_reply(&mut s, b"GET v:1\r\n").await,
            get,
            "touched {touch}"
        );
    }

    let digest_with_bob = acl_agrees(&cluster).await;
    assert_ne!(digest_with_bob, digest);

    // rebuild the victim's backend: an unverified marker on its stopped backend
    cluster.kill(VICTIM);
    let mut backend = cluster.backend(VICTIM);
    backend
        .query(redis::cmd("CLIENT").arg("IMPORT-SOURCE").arg("ON"))
        .await
        .expect("enable import source");
    backend
        .query(redis::cmd("SELECT").arg(16))
        .await
        .expect("select db 16");
    assert_eq!(
        backend
            .query(redis::cmd("SET").arg(converge::MARKER).arg("pending"))
            .await
            .expect("seed a pending marker"),
        Value::Okay
    );
    drop(backend);
    cluster
        .restart(VICTIM)
        .await
        .expect("restart into a rebuild");
    cluster
        .wait_log(VICTIM, "rebuilding unverified backend", READY_TIMEOUT)
        .await
        .expect("the backend was rebuilt");
    cluster.settled(0..NODES).await.expect("settled");
    assert_eq!(
        acl_agrees(&cluster).await,
        digest_with_bob,
        "after the rebuild"
    );
    restricted_users(&cluster, VICTIM).await;
    assert_no_password_leaked(&cluster);
}

/// ACL with the given arguments
fn acl(args: &[&str]) -> redis::Cmd {
    let mut cmd = redis::cmd("ACL");
    cmd.arg(args);
    cmd
}

/// one command on a fresh connection; the raw reply, or a marker when there is none
async fn fresh(addr: &str, command: &[u8]) -> String {
    match Raw::connect(addr).await {
        Ok(mut s) => line_reply(&mut s, command).await,
        Err(_) => "<refused>".into(),
    }
}

/// a command in RESP, for arguments that inline commands would split or unquote
fn resp(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend(format!("${}\r\n{a}\r\n", a.len()).bytes());
    }
    out
}

/// the error code or reply type that starts a raw reply
fn kind(reply: &str) -> String {
    match reply.as_bytes().first() {
        Some(b'%') => "map".into(),
        _ => reply.split([' ', '\r']).next().unwrap_or_default().into(),
    }
}

/// a node cut off from its peers loses sign-in readiness; once the quorum is back it fixes
/// a sign-in target from fresh witness heartbeats and answers sign-ins with LOADING until it has
/// applied every slot below it. the majority gave the nopass `default` a password and rotated
/// alice's while node 2 was cut off; the peers delay their frames to node 2 by a second, so its
/// catch-up ends about a second after the quorum is back
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_no_sign_in_below_the_target_after_a_partition() {
    const VICTIM: usize = 2;
    const OLD_PW: &str = "fixture-alice-old-0b9e";
    // the sign-in target lines are info lines, whatever the caller's RUST_LOG
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        // heartbeats that come a second late have to keep the lease, on a busy host too
        lease_ms: 4000,
        log_filter: Some("info".into()),
        ..ClusterOpts::default()
    })
    .await;
    let peers: Vec<usize> = (0..NODES).filter(|&i| i != VICTIM).collect();
    let mut admin = cluster.client(0);
    let old_rule = format!(">{OLD_PW}");
    let alice = ["SETUSER", "alice", "on", &old_rule, "~*", "+@all"];
    assert_eq!(admin.query(&acl(&alice)).await.unwrap(), Value::Okay);
    sync_all(&cluster).await;
    let addr = cluster.addr(VICTIM);
    assert_eq!(fresh(&addr, b"PING\r\n").await, "+PONG\r\n");

    // the peers cut their links to node 2 until it sees no quorum
    for &p in &peers {
        cluster.client(p).isolate(VICTIM).await.expect("isolate");
    }
    let until = Instant::now() + READY_TIMEOUT;
    while !fresh(&addr, b"PING\r\n").await.starts_with("-CLUSTERDOWN") {
        assert!(Instant::now() < until, "node {VICTIM} kept its quorum");
        sleep(Duration::from_millis(100)).await;
    }
    let new_rule = format!(">{ALICE_PW}");
    let rotate = ["SETUSER", "alice", "resetpass", &new_rule];
    assert_eq!(admin.query(&acl(&rotate)).await.unwrap(), Value::Okay);
    let admin_rule = format!(">{ADMIN_PW}");
    let password = ["SETUSER", "default", &admin_rule];
    assert_eq!(admin.query(&acl(&password)).await.unwrap(), Value::Okay);
    cluster.set_credentials("default", Secret(ADMIN_PW.into()));
    for &p in &peers {
        cluster.client(p).sync().await.expect("RING SYNC");
        cluster.client(p).delay(VICTIM, 1000).await.expect("delay");
    }

    let from = cluster.log_len(VICTIM);
    for &p in &peers {
        cluster.client(p).heal(Some(VICTIM)).await.expect("heal");
    }
    let old_auth = format!("AUTH alice {OLD_PW}\r\n");
    let old_hello = format!("HELLO 3 AUTH alice {OLD_PW}\r\n");
    let probes = [
        ("PING", b"PING\r\n".as_slice()),
        ("AUTH", old_auth.as_bytes()),
        ("HELLO AUTH", old_hello.as_bytes()),
    ];
    let mut seen: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let until = Instant::now() + READY_TIMEOUT;
    loop {
        let mut caught_up = true;
        for (name, command) in probes {
            let reply = kind(&fresh(&addr, command).await);
            caught_up &= matches!(reply.as_str(), "-NOAUTH" | "-WRONGPASS");
            let replies = seen.entry(name).or_default();
            if replies.last() != Some(&reply) {
                replies.push(reply);
            }
        }
        if caught_up || Instant::now() > until {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    for &p in &peers {
        cluster.client(p).delay(VICTIM, 0).await.expect("delay");
    }
    // the replies in the order they changed: no fixture password in them
    println!("replies of node {VICTIM} after the heal: {seen:?}");
    for (name, replies) in &seen {
        let last = if *name == "PING" {
            "-NOAUTH"
        } else {
            "-WRONGPASS"
        };
        assert!(
            replies
                .iter()
                .all(|r| ["-CLUSTERDOWN", "-LOADING", last].contains(&r.as_str())),
            "{name}: a sign-in against the stale ACL: {replies:?}"
        );
        assert!(
            replies.iter().any(|r| r == "-LOADING"),
            "{name}: the catch-up was not observed: {replies:?}"
        );
        assert_eq!(replies.last().map(String::as_str), Some(last), "{name}");
    }
    let log = cluster.log(VICTIM);
    let since = log.get(from..).unwrap_or_default();
    let line = |needle: &str| {
        let at = since
            .find(needle)
            .unwrap_or_else(|| panic!("no {needle:?} log line"));
        let start = since[..at].rfind('\n').map_or(0, |n| n + 1);
        let line = since[start..].lines().next().unwrap_or_default();
        (at, line.to_string())
    };
    let (fixed, reached) = (line("sign-in target fixed"), line("sign-in target reached"));
    println!("node {VICTIM}: {}\nnode {VICTIM}: {}", fixed.1, reached.1);
    assert!(fixed.0 < reached.0);
    let auth = format!("AUTH alice {ALICE_PW}\r\n");
    assert_eq!(fresh(&addr, auth.as_bytes()).await, "+OK\r\n");
    assert_eq!(
        fresh(&addr, old_auth.as_bytes()).await,
        "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
    );
}

/// one-way delays of `ms` on the frames between `node` and each of `peers`, in both directions.
/// `node` takes them on a connection it signed in before (`own`): while it catches up after the
/// heal it admits no new sign-in
async fn delay_between(cluster: &Cluster, own: &mut Client, node: usize, peers: &[usize], ms: u64) {
    for &p in peers {
        own.delay(p, ms).await.expect("delay");
        cluster.client(p).delay(node, ms).await.expect("delay");
    }
}

/// the sign-in target comes from fresh evidence also when the partition keeps the peer
/// connections open. node 2 and its peers delay their frames to each other far beyond the lease
/// instead of cutting the links, so node 2 loses its quorum while every heartbeat sent to it
/// during the outage waits in a live connection. the majority writes a backlog, then gives the nopass
/// `default` a password and rotates alice's; at the heal the queued frames arrive oldest first
/// and the peers keep a residual delay well below the lease. the sign-in target node 2 logs must
/// lie above the majority's slot of the ACL writes, and no sign-in may use the old ACL
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_buffered_heartbeats_do_not_fix_the_sign_in_target() {
    const VICTIM: usize = 2;
    const OLD_PW: &str = "fixture-alice-old-71c2";
    const OUTAGE_MS: u64 = 600_000;
    const RESIDUAL_MS: u64 = 300;
    // the sign-in target lines are info lines, whatever the caller's RUST_LOG
    let mut cluster = start(ClusterOpts {
        debug_faults: true,
        log_filter: Some("info".into()),
        ..ClusterOpts::default()
    })
    .await;
    let peers: Vec<usize> = (0..NODES).filter(|&i| i != VICTIM).collect();
    let mut admin = cluster.client(0);
    let old_rule = format!(">{OLD_PW}");
    let alice = ["SETUSER", "alice", "on", &old_rule, "~*", "+@all"];
    assert_eq!(admin.query(&acl(&alice)).await.unwrap(), Value::Okay);
    sync_all(&cluster).await;
    let addr = cluster.addr(VICTIM);
    assert_eq!(fresh(&addr, b"PING\r\n").await, "+PONG\r\n");

    // the links stay up; the frames between node 2 and its peers stop arriving
    let mut own = cluster.client(VICTIM);
    delay_between(&cluster, &mut own, VICTIM, &peers, OUTAGE_MS).await;
    let until = Instant::now() + READY_TIMEOUT;
    while !fresh(&addr, b"PING\r\n").await.starts_with("-CLUSTERDOWN") {
        assert!(Instant::now() < until, "node {VICTIM} kept its quorum");
        sleep(Duration::from_millis(100)).await;
    }
    // a backlog before the ACL writes, so that the catch-up takes a while. each reply waits for the
    // disks of a majority, and a busy host takes a quarter of a second for one
    let mut writer = cluster.client(0).with_timeout(READY_TIMEOUT);
    for chunk in 0..10 {
        let mut pipe = redis::pipe();
        for i in 0..25 {
            pipe.cmd("SET")
                .arg(format!("m1:{chunk}:{i}"))
                .arg("v")
                .ignore();
        }
        writer.query_pipe(&pipe).await.expect("backlog");
    }
    let new_rule = format!(">{ALICE_PW}");
    let rotate = ["SETUSER", "alice", "resetpass", &new_rule];
    assert_eq!(admin.query(&acl(&rotate)).await.unwrap(), Value::Okay);
    let admin_rule = format!(">{ADMIN_PW}");
    let password = ["SETUSER", "default", &admin_rule];
    assert_eq!(admin.query(&acl(&password)).await.unwrap(), Value::Okay);
    cluster.set_credentials("default", Secret(ADMIN_PW.into()));
    for &p in &peers {
        cluster.client(p).sync().await.expect("RING SYNC");
    }
    let acl_slot = cluster
        .client(0)
        .info()
        .await
        .expect("RING INFO")
        .num("applied")
        .expect("applied");
    assert!(
        fresh(&addr, b"PING\r\n").await.starts_with("-CLUSTERDOWN"),
        "node {VICTIM} regained its quorum during the outage"
    );

    let from = cluster.log_len(VICTIM);
    delay_between(&cluster, &mut own, VICTIM, &peers, RESIDUAL_MS).await;
    let old_auth = format!("AUTH alice {OLD_PW}\r\n");
    let old_hello = format!("HELLO 3 AUTH alice {OLD_PW}\r\n");
    let probes = [
        ("PING", b"PING\r\n".as_slice()),
        ("AUTH", old_auth.as_bytes()),
        ("HELLO AUTH", old_hello.as_bytes()),
    ];
    let mut seen: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let until = Instant::now() + READY_TIMEOUT;
    loop {
        let mut caught_up = true;
        for (name, command) in probes {
            let reply = kind(&fresh(&addr, command).await);
            caught_up &= matches!(reply.as_str(), "-NOAUTH" | "-WRONGPASS");
            let replies = seen.entry(name).or_default();
            if replies.last() != Some(&reply) {
                replies.push(reply);
            }
        }
        if caught_up || Instant::now() > until {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    delay_between(&cluster, &mut own, VICTIM, &peers, 0).await;
    let log = cluster.log(VICTIM);
    let log = log.get(from..).unwrap_or_default();
    let reached = log
        .lines()
        .position(|l| l.contains("sign-in target reached"))
        .expect("no sign-in target reached after the heal");
    let fixed = log
        .lines()
        .take(reached)
        .filter(|l| l.contains("sign-in target fixed"))
        .last();
    let fixed = fixed.expect("no sign-in target fixed before it was reached");
    println!("replies of node {VICTIM} after the heal: {seen:?}");
    println!("node {VICTIM}: {fixed}\nmajority applied through the ACL writes: {acl_slot}");
    let target: i64 = fixed
        .split("target=")
        .nth(1)
        .and_then(|t| t.split_whitespace().next())
        .and_then(|t| t.parse().ok())
        .expect("target in the log line");
    assert!(
        target > acl_slot,
        "the sign-in target {target} does not cover the ACL writes at or below {acl_slot}"
    );
    for (name, replies) in &seen {
        let last = if *name == "PING" {
            "-NOAUTH"
        } else {
            "-WRONGPASS"
        };
        assert!(
            replies
                .iter()
                .all(|r| ["-CLUSTERDOWN", "-LOADING", last].contains(&r.as_str())),
            "{name}: a sign-in against the stale ACL: {replies:?}"
        );
        assert!(
            replies.iter().any(|r| r == "-LOADING"),
            "{name}: the catch-up was not observed: {replies:?}"
        );
        assert_eq!(replies.last().map(String::as_str), Some(last), "{name}");
    }
    let auth = format!("AUTH alice {ALICE_PW}\r\n");
    assert_eq!(fresh(&addr, auth.as_bytes()).await, "+OK\r\n");
}

const X_ADM: &str = "fixture-x-adm-44dd";
const ACL_WRITE_ALONE: &str = "-EXECABORT Transaction discarded: an ACL write (SETUSER, DELUSER, SETROLE or DELROLE) must be the only command of its transaction\r\n";

/// how many entries the ACL LOG of `node` holds
async fn acl_log_len(cluster: &Cluster, node: usize) -> usize {
    let entries: Vec<Value> = cluster
        .client(node)
        .query_as(redis::cmd("ACL").arg("LOG"))
        .await
        .expect("ACL LOG");
    entries.len()
}

/// an ACL write is the only element of its transaction. transactions
/// with an ACL write next to other elements are refused whole at EXEC: no data or ACL change, no
/// ACL LOG entry, and the connection leaves MULTI as the user it was
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_an_acl_write_is_alone_in_its_transaction() {
    const NODE: usize = 1;
    let cluster = start(opts()).await;
    let mut admin = cluster.client(0);
    let rule = |p: &str| format!(">{p}");
    let (adm, user) = (rule(X_ADM), rule(USER_PW));
    for setuser in [
        vec!["SETUSER", "xu", "on", &user, "~*", "+@all"],
        vec!["SETUSER", "xadm", "on", &adm, "~*", "&*", "+@all"],
        vec!["SETUSER", "xdel", "on", &user, "~*", "+@all"],
    ] {
        assert_eq!(admin.query(&acl(&setuser)).await.unwrap(), Value::Okay);
    }
    admin
        .query(redis::cmd("SET").arg("k").arg("vk"))
        .await
        .unwrap();
    sync_all(&cluster).await;
    let addr = cluster.addr(NODE);
    let digest: String = admin
        .query_as(redis::cmd("ACL").arg("DIGEST"))
        .await
        .unwrap();
    let logged = acl_log_len(&cluster, NODE).await;

    let new2 = rule("fixture-x-new2-33cc");
    let rows: Vec<(&str, &str, Vec<Vec<&str>>)> = vec![
        (
            "x2",
            "xadm",
            vec![
                vec!["ACL", "SETUSER", "xadm", "-get"],
                vec!["GET", "k"],
                vec!["ACL", "SETUSER", "xadm", "+get"],
                vec!["GET", "k"],
            ],
        ),
        (
            "x2b",
            "xadm",
            vec![
                vec!["ACL", "SETUSER", "xadm", "resetkeys", "~a*"],
                vec!["GET", "k"],
                vec!["SET", "k", "x2b"],
            ],
        ),
        (
            "x4",
            "default",
            vec![
                vec!["ACL", "SETUSER", "xu", "resetpass", &new2],
                vec!["AUTH", "xu", USER_PW],
                vec!["ACL", "WHOAMI"],
                vec!["GET", "k"],
            ],
        ),
        (
            "x5",
            "default",
            vec![
                vec!["ACL", "DELUSER", "xdel"],
                vec!["AUTH", "xdel", USER_PW],
                vec!["ACL", "WHOAMI"],
                vec!["GET", "k"],
            ],
        ),
        (
            "x8",
            "default",
            vec![
                vec!["ACL", "SETUSER", "xu", "off"],
                vec!["AUTH", "xu", USER_PW],
                vec!["ACL", "WHOAMI"],
            ],
        ),
        (
            "data first",
            "default",
            vec![
                vec!["SET", "k", "before"],
                vec!["ACL", "SETUSER", "xu", "-get"],
            ],
        ),
        (
            "two writes",
            "default",
            vec![
                vec!["ACL", "SETROLE", "xr", "+get"],
                vec!["ACL", "SETUSER", "xnew", "on", "nopass"],
            ],
        ),
    ];
    for (row, who, queued) in &rows {
        let mut s = Raw::connect(&addr).await.expect("connect");
        let pw = if *who == "default" { ADMIN_PW } else { X_ADM };
        let auth = resp(&["AUTH", who, pw]);
        assert_eq!(line_reply(&mut s, &auth).await, "+OK\r\n", "{row}");
        assert_eq!(line_reply(&mut s, b"MULTI\r\n").await, "+OK\r\n", "{row}");
        for cmd in queued {
            assert_eq!(line_reply(&mut s, &resp(cmd)).await, "+QUEUED\r\n", "{row}");
        }
        assert_eq!(
            line_reply(&mut s, b"EXEC\r\n").await,
            ACL_WRITE_ALONE,
            "{row}"
        );
        // out of MULTI, signed in as before
        let whoami = format!("${}\r\n{who}\r\n", who.len());
        assert_eq!(line_reply(&mut s, b"ACL WHOAMI\r\n").await, whoami, "{row}");
        assert_eq!(
            line_reply(&mut s, b"GET k\r\n").await,
            "$2\r\nvk\r\n",
            "{row}"
        );
        assert_eq!(
            line_reply(&mut s, b"EXEC\r\n").await,
            "-ERR EXEC without MULTI\r\n",
            "{row}"
        );
    }
    sync_all(&cluster).await;
    let after: String = admin
        .query_as(redis::cmd("ACL").arg("DIGEST"))
        .await
        .unwrap();
    assert_eq!(after, digest, "a refused transaction changed the ACL");
    assert_eq!(acl_log_len(&cluster, NODE).await, logged, "ACL LOG");
    let mut xu = Client::new(NODE, addr.clone()).with_auth("xu", USER_PW);
    assert!(xu.ping().await, "xu keeps its password");

    // one ACL write alone is a transaction like any other
    let mut s = Raw::connect(&addr).await.expect("connect");
    let auth = resp(&["AUTH", "default", ADMIN_PW]);
    assert_eq!(line_reply(&mut s, &auth).await, "+OK\r\n");
    assert_eq!(line_reply(&mut s, b"MULTI\r\n").await, "+OK\r\n");
    let setuser = resp(&["ACL", "SETUSER", "xu", "-get"]);
    assert_eq!(line_reply(&mut s, &setuser).await, "+QUEUED\r\n");
    assert_eq!(line_reply(&mut s, b"EXEC\r\n").await, "*1\r\n+OK\r\n");
    sync_all(&cluster).await;
    assert_eq!(
        failed(xu.query(redis::cmd("GET").arg("k")).await),
        "NOPERM User xu has no permissions to run the 'get' command"
    );
}

/// a password in a % rule without ~, or in a quoted or escaped selector form, is
/// refused at the origin and reaches no log or WAL
async fn b6_password_rules_valkey_reads_differently_are_refused(cluster: &Cluster) {
    let mut admin = cluster.client(0);
    // L-C: refused at the origin, so no node logs or stores these passwords
    let pct = format!("%R>{PCT_PW}");
    let quoted = format!("(~a* \">{ESC_PW}\")");
    let escaped = format!("(~a* \"\\x3e{ESC_PW}\")");
    for bad in [pct.as_str(), quoted.as_str(), escaped.as_str()] {
        let r = admin
            .query(&acl(&["SETUSER", "lc", "on", bad, "+get"]))
            .await;
        assert!(
            matches!(r, Err(CallError::Failed(_))),
            "a password rule was accepted"
        );
    }
    let users = strings(&mut admin, &["ACL", "USERS"]).await;
    assert!(!users.iter().any(|u| u == "lc"));

    sync_all(cluster).await;
    assert_no_password_leaked(cluster);
}

/// D1 of the second probe: a signed-out connection to a node without quorum gets the refusal of a
/// data command, never NOAUTH
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_signed_out_without_quorum_gets_the_data_refusal() {
    let cluster = start(ClusterOpts {
        debug_faults: true,
        ..opts()
    })
    .await;
    // D1: node 0 without quorum; a signed-out connection gets CLUSTERDOWN, never NOAUTH
    let mut kept = cluster.client(0);
    kept.sync().await.expect("RING SYNC");
    for p in 1..NODES {
        cluster.client(p).isolate(0).await.expect("isolate");
    }
    let until = Instant::now() + READY_TIMEOUT;
    while kept.info().await.expect("RING INFO").num("fenced") != Some(1) {
        assert!(Instant::now() < until, "node 0 kept its quorum");
        sleep(Duration::from_millis(100)).await;
    }
    let addr0 = cluster.addr(0);
    for command in [
        b"PING\r\n".as_slice(),
        b"GET k\r\n",
        b"HELLO 3\r\n",
        b"RING INFO\r\n",
        b"CLIENT SETNAME n\r\n",
    ] {
        let reply = fresh(&addr0, command).await;
        assert!(
            reply.starts_with("-CLUSTERDOWN"),
            "{}: {reply}",
            String::from_utf8_lossy(command).trim()
        );
    }
    for p in 1..NODES {
        cluster.client(p).heal(Some(0)).await.expect("heal");
    }
    let until = Instant::now() + READY_TIMEOUT;
    loop {
        let reply = fresh(&addr0, b"PING\r\n").await;
        if reply == "-NOAUTH Authentication required.\r\n" {
            break;
        }
        // nothing else may be seen on the way back
        let refused = ["-CLUSTERDOWN", "-LOADING"];
        assert!(refused.iter().any(|r| reply.starts_with(r)), "{reply}");
        assert!(Instant::now() < until, "node 0 did not come back");
        sleep(Duration::from_millis(100)).await;
    }
}

/// a valkey container configured as the backends, without a password, on localhost, in the lane of a
/// cluster; removed on drop by its id
pub(super) struct Native {
    id: String,
    /// removes it when this process is killed
    _will: LastWill,
    lock: RunLock,
}

impl Native {
    pub(super) async fn start(lock: RunLock) -> Native {
        let lane = lock.lane();
        let name = lane.native_name();
        let conf = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/valkey.conf"
        ))
        .expect("deploy/valkey.conf");
        let port = format!("127.0.0.1:{}:6379", lane.native_port());
        let flags = valkey_flags(&conf);
        let mut args = vec!["--name", &name, "-p", &port];
        args.extend(PROFILE_OPTS);
        args.extend([IMAGE, "valkey-server"]);
        args.extend(flags.iter().map(String::as_str));
        let identity = format!("--{IDENTITY}");
        args.extend([&*identity, &name]);
        let mut will = lock.will().expect("a last will");
        let id = will
            .create(&args)
            .unwrap_or_else(|e| panic!("{name} (is a leftover there? docker rm -f it): {e:#}"));
        // owned from here on, so a start that fails (port in use) is cleaned up too
        let native = Native {
            id,
            _will: will,
            lock,
        };
        docker(&["start", &native.id]).unwrap_or_else(|e| panic!("{name}: {e:#}"));
        // docker does not always say when it could not publish the port
        let mut c = Client::new(0, native.addr()).with_identity(&*name);
        let until = Instant::now() + READY_TIMEOUT;
        while !c.ping().await {
            assert!(Instant::now() < until, "{name} does not answer");
            sleep(Duration::from_millis(100)).await;
        }
        native
    }

    pub(super) fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.lock.lane().native_port())
    }
}

impl Drop for Native {
    fn drop(&mut self) {
        let _ = docker(&["rm", "-f", "-v", &self.id]);
    }
}

fn render(r: Result<Value, CallError>) -> String {
    match r {
        Ok(v) => format!("{v:?}"),
        Err(CallError::Failed(m) | CallError::Unknown(m)) => format!("error {m}"),
    }
}

/// the SORT rows of probe S1 on one side: `addrs` are the admin's, the users' and the late
/// session's server; a cluster (`proxy`) is synced after each write
async fn sort_rows(addrs: [&str; 3], proxy: bool) -> Vec<(String, String)> {
    let client = |addr: &str| {
        let c = Client::new(0, addr);
        if proxy {
            c.with_auth("default", ADMIN_PW)
        } else {
            c
        }
    };
    let settle = || async {
        if proxy {
            for addr in addrs {
                client(addr).sync().await.expect("RING SYNC");
            }
        }
    };
    let command = |args: &[&str]| {
        let mut cmd = redis::cmd(args[0]);
        cmd.arg(&args[1..]);
        cmd
    };
    let mut admin = client(addrs[0]);
    let mut rows = Vec::new();
    for args in [
        ["ACL", "SETROLE", "r11", "~*", "+@all"].as_slice(),
        &["ACL", "SETROLE", "r11s", "(~* +sort +sort_ro)"],
        &["ACL", "SETROLE", "r11n", "~a*", "+sort", "+sort_ro"],
        &["SET", "b1", "s1"],
        &["SET", "wb1", "5"],
        &["SET", "a1w", "3"],
        &["RPUSH", "alist", "1"],
        &["HSET", "bh1", "f", "h1"],
    ] {
        rows.push((args.join(" "), render(admin.query(&command(args)).await)));
    }
    let user = format!(">{USER_PW}");
    let users: Vec<(&str, Vec<&str>)> = vec![
        ("u11a", vec!["~a*", "&*", "+@all"]),
        ("u11r", vec!["%R~*", "&*", "+@all"]),
        ("u11w", vec!["%W~*", "%R~a*", "&*", "+@all"]),
        ("u11wall", vec!["%W~*", "&*", "+@all"]),
        ("u11full", vec!["~*", "&*", "+@all", "-flushall"]),
        ("u11fast", vec!["~*", "&*", "+@all", "alldbs"]),
        ("u11alias", vec!["allkeys", "allchannels", "allcommands"]),
        ("u11dup", vec!["~a*", "~*", "&*", "+@all"]),
        ("u11star2", vec!["~**", "&*", "+@all"]),
        ("u11sel", vec!["resetkeys", "+@all", "(~* +@all)"]),
        (
            "u11selsort",
            vec!["resetkeys", "-@all", "+ping", "(~* +sort +sort_ro)"],
        ),
        (
            "u11selread",
            vec!["resetkeys", "-@all", "+ping", "(%R~* +sort +sort_ro)"],
        ),
        (
            "u11rootnosort",
            vec![
                "~*",
                "&*",
                "+@all",
                "-sort",
                "-sort_ro",
                "(+sort +sort_ro ~a*)",
            ],
        ),
        ("u11rootsel", vec!["~*", "&*", "+@all", "(+get ~a*)"]),
        (
            "u11rootreadsel",
            vec!["%R~*", "-@all", "+sort", "+sort_ro", "(+get ~a*)"],
        ),
        ("u11akeysel", vec!["~a*", "+@all", "(~* +get)"]),
        ("u11minus", vec!["~*", "&*", "+@all", "-sort"]),
        ("u11role", vec!["role=r11"]),
        ("u11rolea", vec!["~a*", "+@all", "role=r11s"]),
        (
            "u11rolenarrow",
            vec!["~*", "&*", "+@all", "-sort", "-sort_ro", "role=r11n"],
        ),
        (
            "u11dbroot",
            vec!["~*", "+@all", "resetdbs", "db=1", "(~a* +@all alldbs)"],
        ),
        ("u11rstore", vec!["%R~*", "%W~adest", "&*", "+@all"]),
        (
            "u11rsplit",
            vec!["%R~*", "&*", "+@all", "(%R~alist %W~adest +@all)"],
        ),
        (
            "u11rfirst",
            vec!["%R~*", "%W~adest", "+@all", "-sort", "+sort|alist"],
        ),
        // allkeys in its GETUSER text, but not for an empty key name
        ("u11rw", vec!["%RW~*", "&*", "+@all"]),
        ("u11late", vec!["~a*", "+@all"]),
    ];
    for (u, rules) in &users {
        let mut args = vec!["ACL", "SETUSER", *u, "on", user.as_str()];
        args.extend(rules.iter().copied());
        let label = format!("SETUSER {u} {}", rules.join(" "));
        rows.push((label, render(admin.query(&command(&args)).await)));
    }
    settle().await;
    let commands: Vec<Vec<&str>> = vec![
        vec!["GET", "b1"],
        vec!["GET", ""],
        vec!["SORT", "alist"],
        vec!["SORT", "alist", "BY", "nosort"],
        vec!["SORT", "alist", "BY", "a1*"],
        vec!["SORT", "alist", "BY", "wb*"],
        vec!["sort", "alist", "by", "wb*"],
        vec!["SORT", "alist", "GET", "#"],
        vec!["SORT", "alist", "BY", "nosort", "GET", "b*"],
        vec!["SORT", "alist", "LIMIT", "0", "1", "GET", "b*"],
        vec!["SORT", "alist", "ALPHA", "DESC", "GET", "b*"],
        vec!["SORT", "alist", "LIMIT", "x", "y", "GET", "b*"],
        vec!["SORT", "alist", "GET", "b*", "LIMIT", "x", "y"],
        vec!["SORT", "alist", "LIMIT", "0", "y", "BY", "wb*"],
        vec!["SORT", "alist", "BY", "bh*->f"],
        vec!["SORT", "alist", "BY", "nosort", "GET", "bh*->f"],
        vec!["SORT", "alist", "GET", "b*", "STORE", "adest"],
        vec!["SORT", "alist", "GET", "b*", "STORE", "other"],
        vec!["SORT", "alist", "GET", "b*", "FOO", "STORE", "adest"],
        vec!["SORT", "alist", "FOO", "GET", "b*"],
        vec!["SORT_RO", "alist", "GET", "b*"],
        vec!["SORT_RO", "alist", "BY", "wb*"],
        vec!["SORT_RO", "alist", "STORE", "x", "GET", "b*"],
        vec!["MULTI"],
        vec!["SORT", "alist", "GET", "b*"],
        vec!["SORT", "alist", "GET", "b*", "STORE", "adest"],
        vec!["SORT_RO", "alist", "BY", "wb*"],
        vec!["EXEC"],
    ];
    for (u, _) in &users {
        let mut c = Client::new(1, addrs[1]).with_auth(*u, USER_PW);
        for args in &commands {
            let label = format!("{u}: {}", args.join(" "));
            rows.push((label, render(c.query(&command(args)).await)));
        }
    }
    // full access when queued, ~a* at EXEC
    for (node, place) in [(0, "same node"), (1, "other node")] {
        let reset = [
            "SETUSER",
            "u11q",
            "reset",
            "on",
            &user,
            "~*",
            "&*",
            "+@all",
            "-flushall",
        ];
        rows.push((
            format!("u11q[{place}] reset"),
            render(admin.query(&acl(&reset)).await),
        ));
        settle().await;
        let mut c = Client::new(node, addrs[node]).with_auth("u11q", USER_PW);
        for args in [
            ["MULTI"].as_slice(),
            &["SORT", "alist", "GET", "b*"],
            &["SORT", "alist", "BY", "wb*"],
            &["SORT", "alist"],
        ] {
            let label = format!("u11q[{place}] {}", args.join(" "));
            rows.push((label, render(c.query(&command(args)).await)));
        }
        let narrow = ["SETUSER", "u11q", "resetkeys", "~a*"];
        rows.push((
            format!("u11q[{place}] ~a*"),
            render(admin.query(&acl(&narrow)).await),
        ));
        settle().await;
        let exec = render(c.query(&redis::cmd("EXEC")).await);
        rows.push((format!("u11q[{place}] EXEC"), exec));
    }
    // the role gives full key access on an open session, then is taken away
    let mut late = Client::new(2, addrs[2]).with_auth("u11late", USER_PW);
    let get = command(&["SORT", "alist", "GET", "b*"]);
    rows.push(("u11late before".into(), render(late.query(&get).await)));
    for change in ["role=r11", "resetroles"] {
        let r = admin.query(&acl(&["SETUSER", "u11late", change])).await;
        rows.push((format!("SETUSER u11late {change}"), render(r)));
        settle().await;
        rows.push((
            format!("u11late after {change}"),
            render(late.query(&get).await),
        ));
    }
    rows
}

/// who may sort by or get through a pattern,
/// with selectors and roles, and the order of the LIMIT and pattern errors, against valkey 9.2.2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_sort_patterns_as_valkey() {
    let cluster = start(opts()).await;
    let native_rows = {
        let native = Native::start(cluster.run_lock()).await;
        let addr = native.addr();
        sort_rows([&addr, &addr, &addr], false).await
    };
    let (a0, a1, a2) = (cluster.addr(0), cluster.addr(1), cluster.addr(2));
    let proxy_rows = sort_rows([&a0, &a1, &a2], true).await;
    let mut differ = Vec::new();
    for (native, proxy) in native_rows.iter().zip(&proxy_rows) {
        if native != proxy {
            differ.push(format!(
                "{}\n    valkey: {}\n    cluster: {}",
                native.0, native.1, proxy.1
            ));
        }
    }
    assert_eq!(native_rows.len(), proxy_rows.len());
    assert!(
        differ.is_empty(),
        "{} rows differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(
        proxy_rows
            .iter()
            .any(|(_, r)| r.contains("denied due to insufficient ACL permissions")),
        "no row was refused"
    );
    assert_no_password_leaked(&cluster);
}

/// a raw reply as the native comparison reads it: an ACL LOG entry by the fields that name neither a
/// connection nor a time, a bulk string of hex digits (a random ACL GENPASS password) by its length
fn shape(reply: &[u8]) -> String {
    let text = String::from_utf8_lossy(reply).trim_end().to_string();
    let Ok(items) = split_array(reply) else {
        return match parse_bulk(reply) {
            Some(bulk) if bulk.iter().all(u8::is_ascii_hexdigit) => {
                format!("hex of {}", bulk.len())
            }
            Some(bulk) => String::from_utf8_lossy(bulk).into_owned(),
            None => text,
        };
    };
    if items.len() == 20 && parse_bulk(items[0]) == Some(b"count".as_slice()) {
        let fields: Vec<String> = [1, 3, 5, 7, 9].iter().map(|&at| shape(items[at])).collect();
        return format!("entry({})", fields.join(" "));
    }
    let items: Vec<String> = items.iter().map(|item| shape(item)).collect();
    format!("[{}]", items.join(", "))
}

/// on one server: ACL LOG elements of a transaction after an entry, a reset,
/// a denial and a failed AUTH of the same transaction, and the integers of ACL LOG, HELLO and ACL
/// GENPASS. `admin` signs the connection in on a cluster node
async fn log_rows(addr: &str, admin: Option<&str>) -> Vec<(String, String)> {
    let mut s = Raw::connect(addr).await.expect("connect");
    let mut rows = Vec::new();
    if let Some(password) = admin {
        let auth = line_reply(&mut s, &resp(&["AUTH", "default", password])).await;
        assert_eq!(auth, "+OK\r\n");
    }
    let auditor = format!(">{USER_PW}");
    let wrong = || async {
        fresh(addr, &resp(&["AUTH", "auditor", "fixture-wrong"])).await;
    };
    let call = async |s: &mut Raw, rows: &mut Vec<(String, String)>, args: &[&str]| {
        let reply = line_reply(s, &resp(args)).await;
        let row = args
            .iter()
            .map(|a| if a.contains("fixture-") { "<pw>" } else { a })
            .collect::<Vec<_>>()
            .join(" ");
        rows.push((row, shape(reply.as_bytes())));
    };
    for args in [
        [
            "ACL", "SETUSER", "auditor", "on", &auditor, "~own:*", "+get",
        ]
        .as_slice(),
        &["ACL", "SETUSER", "auditor", "+acl|log", "+acl|whoami"],
        &["ACL", "LOG", "RESET"],
    ] {
        call(&mut s, &mut rows, args).await;
    }
    for count in [
        "+1",
        "01",
        "-0",
        "",
        " 1",
        "-1",
        "0",
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        call(&mut s, &mut rows, &["ACL", "LOG", count]).await;
    }
    // the arity error quotes the subcommand as typed
    for sub in ["acl log 1 2", "ACL LOG 1 2", "acl Log 1 2"] {
        let args: Vec<&str> = sub.split(' ').collect();
        call(&mut s, &mut rows, &args).await;
    }
    for version in [
        "+3",
        "03",
        "-0",
        "4",
        "1",
        "-1",
        "99999999999999999999",
        "3 ",
    ] {
        call(&mut s, &mut rows, &["HELLO", version]).await;
    }
    for bits in ["+64", "064", "64", "0", "-1", "1", "4096", "4097", "x"] {
        call(&mut s, &mut rows, &["ACL", "GENPASS", bits]).await;
    }
    // an entry, then the reset and a read in one transaction; then the read before the reset
    for _ in 0..2 {
        wrong().await;
        for args in [
            ["MULTI"].as_slice(),
            &["ACL", "LOG"],
            &["ACL", "LOG", "RESET"],
            &["ACL", "LOG"],
            &["EXEC"],
            &["ACL", "LOG"],
        ] {
            call(&mut s, &mut rows, args).await;
        }
    }
    wrong().await;
    for args in [
        ["MULTI"].as_slice(),
        &["ACL", "LOG", "RESET"],
        &["ACL", "LOG"],
        &["EXEC"],
    ] {
        call(&mut s, &mut rows, args).await;
    }
    // a denial and a failed AUTH earlier in the transaction, as the user the AUTH before them gave
    for args in [
        ["MULTI"].as_slice(),
        &["AUTH", "auditor", USER_PW],
        &["ACL", "WHOAMI"],
        &["GET", "v:1"],
        &["ACL", "LOG"],
        &["AUTH", "auditor", "fixture-wrong"],
        &["ACL", "LOG", "1"],
        &["ACL", "LOG", "01"],
        &["acl", "Log", "1", "2"],
        &["EXEC"],
        &["ACL", "LOG"],
    ] {
        call(&mut s, &mut rows, args).await;
    }
    rows
}

/// against valkey 9.2.2: an ACL LOG element of a transaction shows the
/// entries and resets of the elements before it, and the integers the proxy reads itself (ACL LOG
/// count, HELLO version) follow valkey's grammar, as ACL GENPASS does on the backend
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_acl_log_in_exec_and_integers_as_valkey() {
    let cluster = start(opts()).await;
    let native_rows = {
        let native = Native::start(cluster.run_lock()).await;
        log_rows(&native.addr(), None).await
    };
    let proxy_rows = log_rows(&cluster.addr(1), Some(ADMIN_PW)).await;
    for (native, proxy) in native_rows.iter().zip(&proxy_rows) {
        println!(
            "{}\n    valkey: {}\n    cluster: {}",
            native.0, native.1, proxy.1
        );
    }
    assert_eq!(native_rows.len(), proxy_rows.len());
    let differ: Vec<_> = native_rows
        .iter()
        .zip(&proxy_rows)
        .filter(|(native, proxy)| native != proxy)
        .map(|(native, proxy)| format!("{}: valkey {} cluster {}", native.0, native.1, proxy.1))
        .collect();
    assert!(
        differ.is_empty(),
        "{} rows differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(
        proxy_rows
            .iter()
            .any(|(_, r)| r.contains("entry(:1 key multi v:1 auditor)")),
        "no denial was shown inside the transaction"
    );
    assert_no_password_leaked(&cluster);
}

/// the node program with the file of node 0: its exit code, and all that it printed
fn program(cluster: &Cluster, command: &str, options: &[&str]) -> (Option<i32>, String) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let bin = std::env::var_os("VR_BIN")
        .map_or_else(|| root.join("target/release/valkeyraft"), |p| root.join(p));
    let out = Command::new(bin)
        .args([command, "--config"])
        .arg(cluster.dir().join("node0.toml"))
        .args(options)
        .output()
        .expect("run the node program");
    let said = [out.stdout, out.stderr].concat();
    let said = String::from_utf8(said).expect("text");
    for pw in PASSWORDS {
        assert!(!said.contains(pw), "{command} prints a fixture password");
    }
    (out.status.code(), said)
}

/// recover-access on node 0 until it is refused with this word, as it must be within a while
async fn recovery_refused(cluster: &Cluster, word: &str) {
    let asked = Instant::now();
    loop {
        let (code, said) = program(cluster, "recover-access", &[]);
        assert_eq!(code, Some(1), "{said}");
        if said.contains(&format!("the node refused: {word}")) {
            assert!(said.contains("; nothing was ordered"), "{said}");
            return;
        }
        assert!(asked.elapsed() < READY_TIMEOUT, "no {word}: {said}");
        sleep(Duration::from_millis(50)).await;
    }
}

/// every node ends before one starts again
async fn restart_all(cluster: &mut Cluster) {
    for i in 0..NODES {
        cluster.kill(i);
    }
    for i in 0..NODES {
        cluster.start_node(i).expect("start");
    }
    for i in 0..NODES {
        cluster.wait_ready(i, READY_TIMEOUT).await.expect("ready");
    }
    cluster.settled(0..NODES).await.expect("settled");
}

/// ACL LIST of `default` with this password on a node
async fn list_as_default(cluster: &Cluster, node: usize, pw: &str) -> Result<Value, CallError> {
    let client = Client::new(node, cluster.addr(node));
    let mut client = client.with_auth("default", pw);
    client.query(&acl(&["LIST"])).await
}

/// how a node ends the way of `default` to ACL LIST with each password that somebody knows: the codes of
/// its refusals
async fn answers(cluster: &Cluster, node: usize) -> [String; 2] {
    let mut answers = [ADMIN_PW, NEXT_PW].map(String::from);
    for answer in &mut answers {
        let auth = resp(&["AUTH", "default", answer]);
        *answer = match Raw::connect(cluster.addr(node)).await {
            Ok(mut client) => match kind(&line_reply(&mut client, &auth).await) {
                signed_in if signed_in == "+OK" => {
                    kind(&line_reply(&mut client, &resp(&["ACL", "LIST"])).await)
                }
                refused => refused,
            },
            Err(_) => "<refused>".into(),
        };
    }
    answers
}

/// each password is refused as this closing refuses it, and not for another reason
fn is_closed(answers: &[String; 2], refusals: [&str; 2]) -> bool {
    answers == &refusals
}

async fn assert_closed(cluster: &Cluster, refusals: [&str; 2]) {
    sync_all(cluster).await;
    for node in 0..NODES {
        let answers = answers(cluster, node).await;
        assert!(is_closed(&answers, refusals), "node {node}: {answers:?}");
    }
}

/// `default` administers every node with this password, the ACL of all is this list, and their data are equal
async fn assert_open(cluster: &mut Cluster, pw: &str, wanted: &[String]) {
    sync_all(cluster).await;
    for node in 0..NODES {
        let list = list_as_default(cluster, node, pw).await;
        let list = list.unwrap_or_else(|_| panic!("default cannot sign in on node {node}"));
        let mut list: Vec<String> = redis::from_redis_value(list).expect("lines");
        list.sort();
        assert!(list == wanted, "another ACL LIST on node {node}");
    }
    // the comparison reads RING INFO, which bob may not
    cluster.set_credentials("default", Secret(pw.into()));
    assert_converged(cluster).await;
    cluster.set_credentials("bob", Secret(BOB_PW.into()));
}

/// each way to lose the administrators outlasts a restart of every node, and one command on
/// one node opens the cluster again on all of them, for good and for nobody else
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_recover_access_opens_a_closed_cluster() {
    let mut cluster = start(opts()).await;
    let bob = format!(">{BOB_PW}");
    let bob = ["SETUSER", "bob", "on", &bob, "~bob:*", "+get", "+ping"];
    let mut admin = cluster.client(0);
    assert_eq!(admin.query(&acl(&bob)).await.unwrap(), Value::Okay);
    let first = strings(&mut admin, &["ACL", "LIST"]).await;
    drop(admin);
    let line = |pw: &str| format!("user default on {pw} ~* &* +@all");
    let with_default = |rule: &str| {
        let lines = first.iter().map(|user| match user {
            user if user.starts_with("user default ") => line(rule),
            user => user.clone(),
        });
        let mut lines: Vec<String> = lines.collect();
        lines.sort();
        lines
    };
    // the harness needs a user who can always sign in, on every node
    sync_all(&cluster).await;
    cluster.set_credentials("bob", Secret(BOB_PW.into()));

    // as an operator who has not set it before
    let node0 = cluster.dir().join("node0.toml");
    let (code, said) = program(&cluster, "recover-access", &[]);
    assert!(
        code == Some(2) && said.contains("control_socket is not set"),
        "{said}"
    );
    let control = cluster.dir().join("c");
    let set = format!(
        "control_socket = {:?}\n",
        control.join("s").display().to_string()
    );
    let text = std::fs::read_to_string(&node0).unwrap();
    std::fs::write(&node0, set + &text).unwrap();
    let (code, said) = program(&cluster, "check-config", &[]);
    assert!(code == Some(0) && !control.exists(), "{said}");

    // assert_no_password_leaked leaves out a file of this name
    std::fs::create_dir(cluster.dir().join("next")).unwrap();
    let next = cluster.dir().join("next/password");
    std::fs::write(&next, format!("{NEXT_PW}\n")).unwrap();
    let next = next.display().to_string();
    let lost = format!(">{LOST_PW}");
    let hash = |list: &[String]| {
        let hashes = list.iter().filter_map(|user| user.split_once(" #"));
        let hashes = hashes.map(|(_, rest)| rest[..64].to_owned());
        hashes.collect::<Vec<_>>()
    };
    let mut hashes = hash(&first);
    let mut present = ADMIN_PW;
    let no_password = ["-WRONGPASS"; 2];
    for (closing, refusals, options, source, pw) in [
        (&["off"][..], no_password, &[][..], "file", ADMIN_PW),
        (
            &["resetpass", &lost],
            no_password,
            &["--password-file", &next],
            "option",
            NEXT_PW,
        ),
        // the password of the recovery before still signs in, and may do nothing
        (
            &["-@all"],
            ["-WRONGPASS", "-NOPERM"],
            &["--nopass"],
            "none",
            "any",
        ),
    ] {
        let mut admin = Client::new(1, cluster.addr(1)).with_auth("default", present);
        let mut data = redis::cmd("SET");
        data.arg(format!("before-{source}")).arg(source);
        assert_eq!(admin.query(&data).await.unwrap(), Value::Okay);
        let close = [&["SETUSER", "default"][..], closing].concat();
        assert_eq!(admin.query(&acl(&close)).await.unwrap(), Value::Okay);
        assert_closed(&cluster, refusals).await;
        if source == "option" {
            // without a quorum, and before the node is ready. until it has noticed the loss it proposes what
            // it is asked for, and that would be ordered later
            cluster.kill(1);
            cluster.kill(2);
            let killed = Instant::now();
            while cluster.client(0).ping().await {
                assert!(killed.elapsed() < READY_TIMEOUT, "node 0 keeps its quorum");
                sleep(Duration::from_millis(50)).await;
            }
            recovery_refused(&cluster, "CLUSTERDOWN").await;
            // neither a node without a quorum nor one that is not there passes for a closed one
            for (node, reason) in [(0, "-CLUSTERDOWN"), (1, "<refused>")] {
                let answers = answers(&cluster, node).await;
                assert_eq!(answers, [reason; 2]);
                assert!(!is_closed(&answers, refusals), "node {node}: {reason}");
            }
            cluster.kill(0);
            cluster.start_node(0).expect("start");
            recovery_refused(&cluster, "LOADING").await;
        }
        let boot = cluster.log_len(0);
        restart_all(&mut cluster).await;
        assert_closed(&cluster, refusals).await;

        let (code, said) = program(&cluster, "recover-access", options);
        assert_eq!(code, Some(0), "{said}");
        for part in ["this node, which has applied", "as it catches up"] {
            assert!(said.contains(part), "{said}");
        }
        let rule = match source {
            "none" => "nopass".into(),
            _ => {
                let mut client = Client::new(0, cluster.addr(0)).with_auth("default", pw);
                let own = strings(&mut client, &["ACL", "LIST"]).await;
                let own = own.iter().find(|user| user.starts_with("user default "));
                let own = hash(&[own.expect("default").clone()]).remove(0);
                hashes.push(own.clone());
                format!("#{own}")
            }
        };
        let wanted = with_default(&rule);
        assert_eq!(wanted == first, source == "file", "{source}");
        assert_open(&mut cluster, pw, &wanted).await;
        let log = cluster.log(0).split_off(boot);
        let told: Vec<_> = log
            .lines()
            .filter(|line| line.contains("access_recovered"))
            .collect();
        assert_eq!(told.len(), 1, "{told:?}");
        for part in [
            " WARN ",
            " uid=",
            " pid=",
            " slot=",
            &format!(" password=\"{source}\""),
        ] {
            assert!(told[0].contains(part), "no {part}: {}", told[0]);
        }
        for node in 0..NODES {
            let (_, metrics) = cluster.admin(node, "/metrics").await.expect("/metrics");
            let count = u8::from(node == 0);
            let count = format!("valkeyraft_access_recoveries_total {count}");
            assert!(metrics.lines().any(|line| line == count), "node {node}");
        }

        restart_all(&mut cluster).await;
        assert_open(&mut cluster, pw, &wanted).await;
        present = pw;
    }

    // a second time, over an open cluster, under the eyes of a monitor on this node and on another one
    let mut monitors = Vec::new();
    for (node, user) in [(0, "default"), (1, "vr:default")] {
        let mut monitor = pubsub::Raw::connect(&cluster, node, false).await;
        assert_eq!(monitor.call(&["MONITOR"]).await.text(), "OK");
        monitors.push((monitor, user));
    }
    let (code, said) = program(&cluster, "recover-access", &[]);
    assert_eq!(code, Some(0), "{said}");
    for (monitor, user) in &mut monitors {
        let line = loop {
            let line = monitor.frame().await.text().to_owned();
            if line.contains("\"SETUSER\"") {
                break line;
            }
        };
        let shown = format!(
            " \"ACL\" \"SETUSER\" \"{user}\" \"reset\" \"on\" \"(redacted)\" \"~*\" \"&*\" \"+@all\""
        );
        assert!(line.ends_with(&shown), "{line}");
        assert_eq!(line.contains(" [0 unix:/"), *user == "default", "{line}");
    }
    assert_open(&mut cluster, ADMIN_PW, &first).await;

    assert_no_password_leaked(&cluster);
    assert_eq!(hashes.len(), 4, "bob, default, and the two that were set");
    for node in 0..NODES {
        let log = cluster.log(node);
        assert!(
            hashes.iter().all(|hash| !log.contains(hash)),
            "node {node} logs a hash"
        );
    }
}
