//! the grammar of ACL rules at the origin (decisions B6): a password typed without its '>' is ordered
//! nowhere and shown nowhere, and a rule that valkey takes and cannot print ends no backend.

use std::hash::{BuildHasher, RandomState};
use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt;
use valkeyraft_check::cluster::{Cluster, ClusterOpts, NODES, READY_TIMEOUT, Secret};
use valkeyraft_testbed::IDENTITY;

use super::pubsub::{F, Raw, subscribe};
use super::start;

/// generated for this run, and no word of any other line
fn password(n: usize) -> String {
    format!("{:016x}", RandomState::new().hash_one(n))
}

/// a signed-in connection. the admin's password is not looked for: the nodes' config holds it
async fn signed_in(addr: &str, user: &str, password: &str) -> Raw {
    let mut raw = Raw::open(addr, false).await;
    assert_eq!(raw.call(&["AUTH", user, password]).await, ok());
    raw
}

fn ok() -> F {
    F::Simple("OK".into())
}

/// arguments that are not all UTF-8
async fn call(raw: &mut Raw, args: &[&[u8]]) -> F {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend(format!("\x24{}\r\n", arg.len()).bytes());
        out.extend_from_slice(arg);
        out.extend(b"\r\n");
    }
    raw.stream.write_all(&out).await.expect("send");
    raw.frame().await
}

async fn sync_all(admins: &mut [Raw]) {
    for admin in admins {
        assert_eq!(admin.call(&["RING", "SYNC"]).await, ok());
    }
}

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// the passwords by number that the bytes hold, also as text of a nested command
fn held(bytes: &[u8], words: &[String]) -> Vec<usize> {
    (0..words.len())
        .filter(|&n| bytes.windows(16).any(|w| w == words[n].as_bytes()))
        .collect()
}

/// every command line with a password in a place where its '>' can be missing or misplaced
fn mistyped(pw: &str) -> Vec<Vec<String>> {
    let rules = [
        pw.to_string(),
        format!("on {pw}"),
        format!("on{pw}"),
        format!("on >{pw}"),
        format!("{pw}>"),
        format!(" >{pw}"),
        format!("#{pw}"),
        format!("!{pw}"),
        format!("+{pw}"),
        format!("-{pw}"),
        format!("+@{pw}"),
        format!("+config|{pw}"),
        format!("+sort|a {pw}"),
        format!("db={pw}x"),
        format!("%{pw}"),
        format!("%R>{pw}"),
        format!("({pw})"),
        format!("(>{pw} ~*)"),
        format!("(+get \"\\x3e{pw}\")"),
        format!("(+get \"{pw})"),
        format!("(+get {pw}"),
        format!("on\0{pw}"),
        format!("role={pw},"),
    ];
    let mut lines = Vec::new();
    for rule in rules {
        for sub in ["SETUSER", "SETROLE"] {
            let line = ["ACL", sub, "typo", "~*", &rule, "+get"];
            lines.push(line.map(String::from).to_vec());
        }
    }
    for line in [
        ["ACL", "SETUSER", &format!("typo {pw}"), "on"],
        ["ACL", "SETUSER", &format!("typo\n{pw}"), "on"],
        ["ACL", "SETROLE", &format!("typo {pw}"), "+get"],
        ["ACL", "SETROLE", "typo", &format!(">{pw}")],
        ["ACL", "SETROLE", "typo", &format!("<{pw}")],
    ] {
        lines.push(line.map(String::from).to_vec());
    }
    lines
}

/// the mistyped passwords of three nodes are in no WAL, no ACL log, no MONITOR feed, no slow log (of the
/// node or of its backend itself), no ACL LOG and no node log, at the most verbose level of the node. the same
/// search finds what was ordered
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_a_mistyped_password_is_ordered_and_shown_nowhere() {
    let cluster = start(ClusterOpts {
        password: Some(Secret(password(0))),
        log_filter: Some("trace".into()),
        ..ClusterOpts::default()
    })
    .await;
    let root = match &cluster.opts.password {
        Some(Secret(password)) => password.clone(),
        None => unreachable!(),
    };
    // the backends log every command, also its large arguments
    let mut backends = Vec::new();
    for (node, addr) in cluster.backend_addrs().iter().enumerate() {
        let mut raw = Raw::open(addr, false).await;
        // it is the scenario's own before a setting is changed
        let own = [IDENTITY, cluster.backend_identity(node)].map(F::bulk);
        let found = raw.call(&["CONFIG", "GET", IDENTITY]).await;
        assert_eq!(found, F::Array(Some(own.into())));
        for (name, value) in [
            ("commandlog-execution-slower-than", "0"),
            ("commandlog-request-larger-than", "0"),
            ("commandlog-reply-larger-than", "0"),
            ("commandlog-slow-execution-max-len", "100000"),
            ("commandlog-large-request-max-len", "100000"),
            ("commandlog-large-reply-max-len", "100000"),
        ] {
            assert_eq!(raw.call(&["CONFIG", "SET", name, value]).await, ok());
        }
        backends.push(raw);
    }
    let mut admins = Vec::new();
    let mut feeds = Vec::new();
    for node in 0..NODES {
        admins.push(signed_in(&cluster.addr(node), "default", &root).await);
        let mut feed = signed_in(&cluster.addr(node), "default", &root).await;
        assert_eq!(feed.call(&["MONITOR"]).await, ok());
        feeds.push(feed);
    }

    // what is in order: a user with a password, whose hash the search finds
    let known = password(1);
    let rule = format!(">{known}");
    let line = [
        "ACL",
        "SETUSER",
        "known",
        "on",
        &rule,
        "~k*",
        "+get",
        "+acl|setuser",
        "+acl|dryrun",
    ];
    assert_eq!(admins[0].call(&line).await, ok());
    sync_all(&mut admins).await;

    let mut words = vec![known.clone()];
    for (node, admin) in admins.iter_mut().enumerate() {
        let count = mistyped("").len();
        for i in 0..count {
            let pw = password(words.len());
            words.push(pw.clone());
            let line = mistyped(&pw).swap_remove(i);
            let args: Vec<&str> = line.iter().map(String::as_str).collect();
            let alone = admin.call(&args).await;
            assert!(matches!(&alone, F::Error(_)), "line {i} was taken");
            // in EXEC the refusal is the element
            assert_eq!(admin.call(&["MULTI"]).await, ok());
            assert_eq!(
                admin.call(&args).await,
                F::Simple("QUEUED".into()),
                "line {i}"
            );
            assert_eq!(
                admin.call(&["EXEC"]).await,
                F::Array(Some(vec![alone])),
                "line {i}"
            );
            // the question whether somebody may run it
            let mut dryrun = vec!["ACL", "DRYRUN", "known"];
            dryrun.extend(&args);
            admin.call(&dryrun).await;
        }
        // the refusals that depend on the stored user come from the backend, with the hash
        for (bad, why) in [
            (format!("<{}", words[0]), "does not exist"),
            ("role=nosuch".into(), "role does not exist"),
            ("~*".into(), ""),
            ("~late".into(), "list of patterns"),
        ] {
            let reply = admin.call(&["ACL", "SETUSER", "state", &bad]).await;
            match (&reply, why) {
                (F::Error(e), why) if !why.is_empty() => assert!(e.ends_with(why), "{e}"),
                (reply, why) => assert!(why.is_empty() && *reply == ok(), "{why}: {reply:?}"),
            }
        }
        assert_eq!(admin.call(&["ACL", "DELUSER", "state"]).await, F::Int(1));
        // a user without the right: ACL LOG gets an entry
        let mut limited = signed_in(&cluster.addr(node), "known", &known).await;
        let pw = password(words.len());
        words.push(pw.clone());
        let denied = limited.call(&["ACL", "SETROLE", "typo", &pw]).await;
        assert!(denied.text().starts_with("NOPERM"), "node {node}");
    }
    sync_all(&mut admins).await;

    let mut seen = Vec::new();
    for node in 0..NODES {
        // what the clients of the node sent, and what it applied for the other nodes
        let last = format!("end of feed {node}");
        admins[node].call(&["ECHO", &last]).await;
        let mut text = String::new();
        while !text.contains(&last) {
            text += feeds[node].frame().await.text();
            text.push('\n');
        }
        for part in [
            r#""ACL" "DRYRUN" "known" "ACL" "SET"#,
            r#""ACL" "SETUSER" "vr:state""#,
            r#""AUTH" "(redacted)""#,
        ] {
            assert!(text.contains(part), "{part} in the feed of node {node}");
        }
        seen.push((format!("MONITOR on node {node}"), text.into_bytes()));
        // through the node, plain, in EXEC and subscribed
        let mut pushed = signed_in(&cluster.addr(node), "default", &root).await;
        assert!(matches!(pushed.call(&["HELLO", "3"]).await, F::Map(_)));
        subscribe(&mut pushed, true, "SUBSCRIBE", "c", 1).await;
        for args in [
            &["SLOWLOG", "GET", "-1"][..],
            &["COMMANDLOG", "GET", "-1", "slow"],
            &["COMMANDLOG", "GET", "-1", "large-request"],
            &["COMMANDLOG", "GET", "-1", "large-reply"],
        ] {
            assert_eq!(admins[node].call(&["MULTI"]).await, ok());
            admins[node].call(args).await;
            for reply in [
                admins[node].call(&["EXEC"]).await,
                admins[node].call(args).await,
                pushed.call(args).await,
            ] {
                let text = format!("{reply:?}");
                assert!(!matches!(&reply, F::Error(_)), "{args:?}: {text}");
                if args[0] == "SLOWLOG" {
                    assert!(text.contains("RPUSH") && text.contains("__vr:acl:log"));
                }
                // the log of ACL calls is an encoded command
                assert!(!text.contains("$7\\r\\nSETUSER"), "{args:?} on node {node}");
                seen.push((format!("{args:?} on node {node}"), text.into_bytes()));
            }
            // and what the backend itself kept
            let text = format!("{:?}", backends[node].call(args).await);
            seen.push((format!("{args:?} on backend {node}"), text.into_bytes()));
        }
        let text = format!("{:?}", admins[node].call(&["ACL", "LOG", "-1"]).await);
        let text = text + &format!("{:?}", admins[node].call(&["ACL", "LOG", "1000"]).await);
        assert!(text.contains("acl|setrole"), "ACL LOG of node {node}");
        seen.push((format!("ACL LOG of node {node}"), text.into_bytes()));
        assert_eq!(backends[node].call(&["SELECT", "16"]).await, ok());
        let log = ["LRANGE", "__vr:acl:log", "0", "-1"];
        let text = format!("{:?}", backends[node].call(&log).await);
        assert!(text.contains("vr:known"), "the ACL log of backend {node}");
        seen.push((format!("the ACL log of backend {node}"), text.into_bytes()));
    }
    let mut paths = Vec::new();
    files(cluster.dir(), &mut paths);
    let mut found = std::collections::BTreeSet::new();
    for path in paths {
        let bytes = std::fs::read(&path).unwrap();
        if path.extension().is_some_and(|ext| ext == "seg")
            && bytes.windows(8).any(|w| w == b"vr:known")
        {
            found.insert(path.parent().unwrap().to_owned());
        }
        seen.push((path.display().to_string(), bytes));
    }
    for node in 0..NODES {
        assert!(
            found.contains(&cluster.dir().join(format!("node{node}/log"))),
            "the search finds what was ordered on node {node}"
        );
        assert!(
            cluster.log(node).contains("DEBUG"),
            "node {node} logs little"
        );
        seen.push((format!("log of node {node}"), cluster.log(node).into()));
    }
    for (place, bytes) in &seen {
        assert_eq!(held(bytes, &words), Vec::<usize>::new(), "{place}");
    }
}

async fn run_id(addr: &str) -> String {
    let info = Raw::open(addr, false).await.call(&["INFO", "server"]).await;
    let line = info.text().lines().find(|l| l.starts_with("run_id:"));
    line.expect("run_id").into()
}

async fn backend_ids(cluster: &Cluster) -> Vec<String> {
    let mut ids = Vec::new();
    for addr in cluster.backend_addrs() {
        ids.push(run_id(&addr).await);
    }
    ids
}

/// the rules that valkey takes and then cannot print are refused on each node, alone and in EXEC, and no
/// backend ends. ordinary users, roles and selectors are the same on every node, also after a backend
/// and a node were started again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn b6_a_rule_that_ends_valkey_is_refused_and_the_acl_survives_restarts() {
    let mut cluster = start(ClusterOpts::default()).await;
    let ids = backend_ids(&cluster).await;
    let mut admins = Vec::new();
    for node in 0..NODES {
        admins.push(Raw::connect(&cluster, node, false).await);
    }
    for (n, line) in [
        &["SETROLE", "reader", "+@read", "~r:*", "&news"][..],
        &[
            "SETUSER",
            "a",
            "on",
            ">pw one",
            "~a>b",
            "%R~k:*",
            "+get",
            "+config|get",
        ],
        &[
            "SETUSER",
            "b'c",
            "nopass",
            "on",
            "role=reader",
            "(+sort ~s:*)",
            "(+set",
            "~t:*)",
        ],
        &["SETUSER", "q", "~say\"it\"", "~it's", "+select|0", "db=0,1"],
    ]
    .iter()
    .enumerate()
    {
        let args = [&["ACL"], *line].concat();
        assert_eq!(admins[n % NODES].call(&args).await, ok(), "{line:?}");
    }
    for admin in &mut admins {
        for sub in ["SETUSER", "SETROLE"] {
            for rule in [
                &b"+sort|a b"[..],
                b"+get|x +sort",
                b"+sort|a\tb",
                b"+sort|\"",
                b"+sort|'",
                b"+sort|\xff",
                b"(\"+sort|a b\")",
                b"(\"+sort|a\\x27b\")",
            ] {
                let args = [b"ACL", sub.as_bytes(), b"a", rule];
                let reply = call(admin, &args).await;
                let F::Error(text) = &reply else {
                    panic!("{sub} {} was taken", rule.escape_ascii());
                };
                assert!(
                    text.starts_with(&format!("ERR ACL {sub}: a first argument"))
                        && text.ends_with("is not supported by ValkeyRaft"),
                    "{text}"
                );
                assert_eq!(admin.call(&["MULTI"]).await, ok());
                call(admin, &args).await;
                let exec = admin.call(&["EXEC"]).await;
                assert_eq!(exec, F::Array(Some(vec![reply])));
            }
        }
    }
    let mut lists = Vec::new();
    for admin in &mut admins {
        assert_eq!(admin.call(&["RING", "SYNC"]).await, ok());
        for user in ["a", "b'c", "q"] {
            let fields = admin.call(&["ACL", "GETUSER", user]).await;
            assert!(
                matches!(fields, F::Array(Some(f)) if !f.is_empty()),
                "{user}"
            );
        }
        lists.push(admin.call(&["ACL", "LIST"]).await);
    }
    assert!(lists.iter().all(|list| *list == lists[0]), "{lists:?}");
    assert_eq!(backend_ids(&cluster).await, ids, "a backend ended");

    cluster.kill(1);
    cluster.restart_backend(1).await.expect("restart a backend");
    for node in [1, 2] {
        cluster.restart(node).await.expect("restart a node");
    }
    // a restarted node answers RING SYNC with LOADING until the slots it had reserved before are settled
    cluster.quiesce(READY_TIMEOUT).await.expect("quiesce");
    for node in 0..NODES {
        let mut admin = Raw::connect(&cluster, node, false).await;
        assert_eq!(admin.call(&["ACL", "LIST"]).await, lists[0], "node {node}");
        let mut a = signed_in(&cluster.addr(node), "a", "pw one").await;
        assert_eq!(a.call(&["GET", "k:1"]).await, F::Bulk(None));
        assert!(a.call(&["GET", "x"]).await.text().starts_with("NOPERM"));
    }
}
