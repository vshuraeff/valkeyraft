//! what SLOWLOG GET and COMMANDLOG GET show through the proxy (decisions B6)

use super::*;

/// entries as valkey 9.2.2 gives them: id, time, duration or size, arguments, address, name
fn log(entries: &[&[&str]]) -> Vec<u8> {
    let mut buf = BytesMut::new();
    encode::array_header(&mut buf, entries.len());
    for (id, args) in entries.iter().enumerate() {
        encode::array_header(&mut buf, 6);
        for n in [id as i64, 1_700_000_000, 12_000] {
            encode::integer(&mut buf, n);
        }
        encode::command(&mut buf, args);
        encode::bulk(&mut buf, b"127.0.0.1:4711");
        encode::bulk(&mut buf, b"");
    }
    buf.to_vec()
}

const HIDDEN: &str = "(redacted)";

const LOGGED: &[&[&str]] = &[
    &["GET", "k"],
    &["RPUSH", "__vr:acl:log", "*3\r\n$3\r\nACL\r\n"],
    // a SPOP of any client: the members that its origin read and none may have popped
    &[
        "EVAL",
        "--vrspop2\nlocal k,s,c=KEYS[1]... (714 more bytes)",
        "1",
        "s",
        "7",
        "",
        "word",
        "... (3 more arguments)",
    ],
    &["MSET", "__vr:applied", "7 8", "__vr:verified", "7 8"],
    &["ACL", "SETROLE", "reader", "+get", "word"],
    &["ACL", "SETUSER", HIDDEN, HIDDEN, HIDDEN],
    &[
        "ACL", "DRYRUN", "vr:u", "ACL", "SETUSER", "z", "word", "+get",
    ],
    &["ACL", "DRYRUN", "vr:u", "AUTH", "word"],
    &[
        "ACL",
        "SETROLE",
        "reader",
        "(+get ~word... (40 more bytes)",
        "... (8 more arguments)",
    ],
    &["ACL", "SETROLE", "reader>word", "+get"],
    // what an apply without a receiver sends: the wrapped helper of a client's SPOP with its candidates,
    // whole and as the log cuts it, and its receipts
    &[
        "EVAL",
        "local k = KEYS[#KEYS]",
        "2",
        "set",
        "__vr:apply-evidence",
        "17",
        "",
        "word",
        "9-4-1",
        "1",
    ],
    &[
        "EVAL",
        "local k = KEYS[#KEYS]\nKEYS[#KEYS] = nil\nloc... (1500 more bytes)",
        "2",
        "set",
        "__vr:apply-evidence",
        "17",
        "2",
        "word",
        "word... (300 more bytes)",
        "... (3 more arguments)",
    ],
    &["HMGET", "__vr:apply-evidence", "9-4-1:attempt"],
    // a client's own command: the rule looks at the argument only
    &["RPUSH", "l", "a", "__vr:b", "c"],
    &["SLOWLOG", "GET", "-1"],
];

const SHOWN: &[&[&str]] = &[
    &["GET", "k"],
    &["RPUSH", "__vr:acl:log", HIDDEN],
    &[
        "EVAL",
        "--vrspop2\nlocal k,s,c=KEYS[1]... (714 more bytes)",
        "1",
        "s",
        "7",
        "",
        HIDDEN,
        HIDDEN,
    ],
    &["MSET", "__vr:applied", HIDDEN, HIDDEN, HIDDEN],
    &["ACL", "SETROLE", "reader", "+get", HIDDEN],
    &["ACL", "SETUSER", HIDDEN, HIDDEN, HIDDEN],
    &[
        "ACL", "DRYRUN", "vr:u", "ACL", "SETUSER", "z", HIDDEN, "+get",
    ],
    &["ACL", "DRYRUN", "vr:u", "AUTH", HIDDEN],
    &["ACL", "SETROLE", "reader", HIDDEN, HIDDEN],
    &["ACL", "SETROLE", "reader(redacted)", "+get"],
    &[
        "EVAL",
        "local k = KEYS[#KEYS]",
        "2",
        "set",
        "__vr:apply-evidence",
        HIDDEN,
        HIDDEN,
        HIDDEN,
        HIDDEN,
        HIDDEN,
    ],
    &[
        "EVAL",
        "local k = KEYS[#KEYS]\nKEYS[#KEYS] = nil\nloc... (1500 more bytes)",
        "2",
        "set",
        "__vr:apply-evidence",
        HIDDEN,
        HIDDEN,
        HIDDEN,
        HIDDEN,
        HIDDEN,
    ],
    &["HMGET", "__vr:apply-evidence", HIDDEN],
    &["RPUSH", "l", "a", "__vr:b", HIDDEN],
    &["SLOWLOG", "GET", "-1"],
];

async fn answer(requests: &mut crate::api::Requests, args: &[&str], frame: &[u8]) {
    let Request::Read { argv, reply, .. } = request(requests).await else {
        panic!("expected a read of the store");
    };
    assert_eq!(argv, args);
    reply.send(Bytes::copy_from_slice(frame)).unwrap();
}

#[tokio::test]
async fn a_command_log_shows_no_secret_and_nothing_of_the_proxy() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let _fake;
    let asks = [
        &["SLOWLOG", "GET"][..],
        &["slowlog", "get", "-1"],
        &["COMMANDLOG", "GET", "-1", "large-request"],
    ];
    for args in asks {
        wire.send(args).await;
        answer(&mut requests, args, &log(LOGGED)).await;
        assert_eq!(wire.response().await, log(SHOWN), "{args:?}");
    }
    // in EXEC it is read at the origin, and no entry carries it
    wire.begin().await;
    for args in [&["GET", "k"][..], &["SLOWLOG", "GET"]] {
        let queued = wire.command(&mut requests, args).await;
        assert_eq!(queued, b"+QUEUED\r\n".as_slice());
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    answer(&mut requests, &["SLOWLOG", "GET"], &log(LOGGED)).await;
    let Request::Submit {
        commands,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the transaction");
    };
    assert_eq!(plain(commands), [["GET", "k"]]);
    reply
        .send(Bytes::from_static(b"*1\r\n$1\r\nv\r\n"))
        .unwrap();
    applied.send(None).unwrap();
    let mut want = b"*2\r\n$1\r\nv\r\n".to_vec();
    want.extend(log(SHOWN));
    assert_eq!(wire.response().await, want);
    // a subscribed connection does not take it from its pinned connection, which relays unread
    _fake = subscribed(&mut wire, &mut requests).await;
    for args in asks {
        wire.send(args).await;
        answer(&mut requests, args, &log(LOGGED)).await;
        assert_eq!(wire.response().await, log(SHOWN), "{args:?}");
    }
}

/// the backend writes what it is asked into its own log
#[tokio::test]
async fn a_checked_command_reaches_the_backend_without_its_secret() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.send(&["ACL", "DRYRUN", "u", "ACL", "SETUSER", "z", "word", "+get"])
        .await;
    check(&mut requests, &OK).await;
    let asked = [
        "ACL", "DRYRUN", "vr:u", "ACL", "SETUSER", "z", HIDDEN, "+get",
    ];
    answer(&mut requests, &asked, &OK).await;
    assert_eq!(wire.response().await, OK);
}

/// only valkey's row is shown: three integers, an array of strings and two strings
#[tokio::test]
async fn an_unknown_command_log_is_not_shown() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let args = &["SLOWLOG", "GET"];
    let refused = "-ERR value is not an integer or out of range\r\n";
    let unreadable = "-ERR unreadable command log of the backend\r\n";
    let (int, text, list) = (":1\r\n", "$4\r\nword\r\n", "*1\r\n$3\r\nGET\r\n");
    let row = |fields: &[&str]| format!("*1\r\n*{}\r\n{}", fields.len(), fields.concat());
    let known = row(&[int, int, int, list, text, text]);
    for (frame, want) in [
        ("*0\r\n".into(), "*0\r\n"),
        (refused.into(), refused),
        (known.clone(), &known),
        (text.into(), unreadable),
        (format!("*1\r\n{text}"), unreadable),
        (row(&[]), unreadable),
        (row(&[int, int, int, int, list, text, text]), unreadable),
        (row(&[int, int, int, list, text, text, text]), unreadable),
        (row(&[int, int, list, text, text]), unreadable),
        (row(&[int, int, int, list, text]), unreadable),
        (row(&[text, int, int, list, text, text]), unreadable),
        (row(&[int, text, int, list, text, text]), unreadable),
        (row(&[int, int, text, list, text, text]), unreadable),
        (row(&[int, int, int, text, text, text]), unreadable),
        (
            row(&[int, int, int, "*1\r\n:1\r\n", text, text]),
            unreadable,
        ),
        (row(&[int, int, int, list, int, text]), unreadable),
        (row(&[int, int, int, list, text, int]), unreadable),
        (row(&[int, int, int, list, "$-1\r\n", text]), unreadable),
    ] {
        wire.send(args).await;
        answer(&mut requests, args, frame.as_bytes()).await;
        assert_eq!(wire.response().await, want, "{frame:?}");
    }
}

/// the words of each MONITOR line until the one of ECHO
async fn fed(monitor: &crate::pinned::Subscription) -> Vec<String> {
    let mut lines = Vec::new();
    loop {
        let item = timeout(WAIT, monitor.output.next()).await.unwrap();
        let Some(crate::pinned::Item::Monitor(batch, _)) = item else {
            panic!("expected a MONITOR line");
        };
        for at in 0.. {
            let Some(line) = batch.frame(at) else { break };
            let line = String::from_utf8(line.to_vec()).unwrap();
            let words = line.trim_end().split_once("] ").unwrap().1.replace('"', "");
            if words == "ECHO end" {
                return lines;
            }
            lines.push(words);
        }
    }
}

/// the MONITOR feed hides what the command logs hide, also for a command that is refused and inside
/// EXEC. an ACL line that the grammar refuses is not in the feed
#[tokio::test]
async fn the_monitor_feed_shows_no_secret() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let monitor = acl.subscribers.monitor(None, &"default".into());

    let refusal = b"-ERR Error in ACL SETROLE modifier 'word': Syntax error\r\n";
    let writes: [(&[&str], &'static [u8]); 3] = [
        (&["SETROLE", "reader", "+get", "word"], refusal),
        (&["SETROLE", "reader>word", "+get"], b"+OK\r\n"),
        (&["SETUSER", "#word", "+get"], b"+OK\r\n"),
    ];
    for (args, answer) in writes {
        wire.send(&[&["ACL"], args].concat()).await;
        let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
            panic!("expected the ACL entry");
        };
        reply.send(Bytes::from_static(answer)).unwrap();
        applied.send(None).unwrap();
        assert_eq!(wire.response().await, answer);
    }
    let asked: [(&[&str], &[&str]); 3] = [
        (
            &["u", "ACL", "SETUSER", "z", "word", "+get"],
            &["vr:u", "ACL", "SETUSER", "z", HIDDEN, "+get"],
        ),
        (&["u", "AUTH", "word"], &["vr:u", "AUTH", HIDDEN]),
        (&["u", "word", "word"], &["vr:u", "word", HIDDEN]),
    ];
    for (args, sent) in asked {
        wire.send(&[&["ACL", "DRYRUN"], args].concat()).await;
        check(&mut requests, &OK).await;
        answer(&mut requests, &[&["ACL", "DRYRUN"], sent].concat(), &OK).await;
        assert_eq!(wire.response().await, OK);
    }
    let keys = ["COMMAND", "GETKEYS", "AUTH", "word"];
    wire.send(&keys).await;
    answer(&mut requests, &keys, b"-ERR no keys\r\n").await;
    assert_eq!(wire.response().await, b"-ERR no keys\r\n".as_slice());
    wire.send(&["AUTH", "alice", "word"]).await;
    let asked = ["ACL", "GETUSER", "vr:alice"];
    acl_read(&mut requests, &asked, b"$-1\r\n").await;
    assert!(wire.response().await.starts_with(b"-WRONGPASS"));

    wire.begin().await;
    let queued: [&[&str]; 3] = [
        &["AUTH", "alice", "word"],
        &["ACL", "DRYRUN", "u", "AUTH", "word"],
        &["GET", "k"],
    ];
    for args in queued {
        let reply = wire.command(&mut requests, args).await;
        assert_eq!(reply, b"+QUEUED\r\n".as_slice(), "{args:?}");
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    acl_read(&mut requests, &asked, b"$-1\r\n").await;
    let sent = ["ACL", "DRYRUN", "vr:u", "AUTH", HIDDEN];
    answer(&mut requests, &sent, &OK).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected the transaction");
    };
    reply
        .send(Bytes::from_static(b"*1\r\n$1\r\nv\r\n"))
        .unwrap();
    applied.send(None).unwrap();
    assert!(wire.response().await.starts_with(b"*3\r\n-WRONGPASS"));
    wire.command(&mut requests, &["ECHO", "end"]).await;

    assert_eq!(
        fed(&monitor).await,
        [
            "ACL SETROLE reader(redacted) +get",
            "ACL SETUSER (redacted) +get",
            "ACL DRYRUN u ACL SETUSER z (redacted) +get",
            "ACL DRYRUN u AUTH (redacted)",
            "ACL DRYRUN u (redacted) (redacted)",
            "COMMAND GETKEYS AUTH (redacted)",
            "AUTH (redacted) (redacted)",
            "MULTI",
            "AUTH (redacted) (redacted)",
            "ACL DRYRUN u AUTH (redacted)",
            "GET k",
            "EXEC",
        ]
    );
}
