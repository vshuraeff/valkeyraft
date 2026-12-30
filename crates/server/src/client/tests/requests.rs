//! the read loop of a connection: large requests, valkey's limits before the sign-in, and what is kept
//! of a request that arrives in parts.

use std::sync::atomic::AtomicUsize;

use super::memory::reading;
use super::*;
use crate::api::BlockRequest;
use crate::client::auth::DEFAULT_USER;
use crate::client::input::FREE;

const MULTIBULK: &[u8] = b"-ERR Protocol error: unauthenticated multibulk length\r\n";
const BULK: &[u8] = b"-ERR Protocol error: unauthenticated bulk length\r\n";
pub(super) const DEFAULT: [&str; 3] = ["ACL", "GETUSER", "vr:default"];

pub(super) fn command<A: AsRef<[u8]>>(args: &[A]) -> BytesMut {
    let mut wire = BytesMut::new();
    encode::command(&mut wire, args);
    wire
}

/// a request of `count` arguments
pub(super) fn mget(count: usize) -> BytesMut {
    let mut args = vec!["k"; count];
    args[0] = "MGET";
    command(&args)
}

fn closed_default() -> Vec<u8> {
    getuser(&["on"], "+@all", "~*")
}

pub(super) fn open_default() -> Vec<u8> {
    getuser(&["on", "nopass"], "+@all", "~*")
}

pub(super) async fn fresh() -> (Wire, crate::api::Requests, Arc<Acl>) {
    let acl = Arc::new(auth_backend().await);
    let (wire, requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    (wire, requests, acl)
}

/// the request that the node gets, which asks nothing before it
pub(super) async fn read(requests: &mut crate::api::Requests) -> Vec<Bytes> {
    let Request::Read { argv, reply, .. } = timeout(WAIT, requests.recv()).await.unwrap().unwrap()
    else {
        panic!("expected a read");
    };
    reply.send(OK).unwrap();
    argv
}

impl Wire {
    pub(super) async fn raw(&mut self, wire: &[u8]) {
        self.stream.write_all(wire).await.unwrap();
    }

    /// another connection to the same node
    async fn again(&mut self) {
        let addr = self.stream.peer_addr().unwrap();
        self.stream = TcpStream::connect(addr).await.unwrap();
        self.input.clear();
    }

    /// AUTH of alice, up to its reply
    async fn alice(&mut self, requests: &mut crate::api::Requests) {
        for _ in 0..2 {
            sign_in_read(requests, &["ACL", "GETUSER", "vr:alice"], &open_default()).await;
        }
        assert_eq!(self.response().await, OK);
    }
}

/// decisions C12: a base file of a peer ends each session of before, also when a user of the same name is there
/// again. what such a session waits for goes nowhere, but for the outcome of a write that the node took
#[tokio::test]
async fn nothing_of_a_session_goes_on_after_its_life() {
    // a read that waits in the store behind the install
    let (mut wire, mut requests, acl) = fresh().await;
    wire.send(&["PING"]).await;
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
    wire.send(&["GET", "k"]).await;
    let Request::Read { reply, .. } = request(&mut requests).await else {
        panic!("expected a read");
    };
    acl.sessions_end();
    // the user is there again, with the same rights
    let user = UserFacts::parse(&open_default()).unwrap();
    acl.remember(acl.generation(), DEFAULT_USER, user);
    reply.send(Bytes::from_static(b"$3\r\nnew\r\n")).unwrap();
    wire.ended().await;

    // an idle connection hears nothing and ends, signed in or not
    for signed_in in [false, true] {
        wire.again().await;
        if signed_in {
            wire.send(&["PING"]).await;
            sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
            check(&mut requests, &OK).await;
            assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
        } else {
            wire.send(&["HELLO", "9"]).await;
            assert!(wire.response().await.starts_with(b"-NOPROTO"));
        }
        acl.sessions_end();
        wire.ended().await;
    }

    // a sign-in: at the read of the facts, and at the turn of the store that comes last
    for password in [false, true] {
        wire.again().await;
        let user = if password { "vr:alice" } else { "vr:default" };
        let words = ["AUTH", "alice", "right-pw"];
        let sent = if password { &words[..] } else { &["PING"] };
        wire.send(sent).await;
        if password {
            let read = ["ACL", "GETUSER", user];
            sign_in_read(&mut requests, &read, &open_default()).await;
        }
        let Request::AclRead { reply, .. } = request(&mut requests).await else {
            panic!("expected the facts of the user");
        };
        acl.sessions_end();
        reply.send(open_default().into()).unwrap();
        wire.ended().await;
    }

    // a transaction that the node took, with reads only: its answer is the state at its slot (decisions C12)
    wire.again().await;
    wire.send(&["MULTI"]).await;
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    assert_eq!(wire.response().await, OK);
    let queued = wire.command(&mut requests, &["GET", "k"]).await;
    assert_eq!(queued, b"+QUEUED\r\n".as_slice());
    // nor does a command behind it run, one that asks nobody too
    wire.raw(&[command(&["EXEC"]), command(&["RESET"])].concat())
        .await;
    check(&mut requests, &OK).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected the transaction");
    };
    acl.sessions_end();
    let array = Bytes::from_static(b"*1\r\n$3\r\nnew\r\n");
    reply.send(array.clone()).unwrap();
    applied.send(Some(12)).unwrap();
    assert_eq!(wire.response().await, array);
    wire.ended().await;

    // a backup: its client hears how it ended, also when it still waits before the node
    for waits in [true, false] {
        wire.again().await;
        wire.send(&["RING", "BACKUP", "a"]).await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        check(&mut requests, &OK).await;
        let sent = timeout(WAIT, requests.take()).await.unwrap().unwrap();
        if waits {
            acl.sessions_end();
            assert!(sent.counts().is_none());
            let told = wire.response().await;
            assert!(told.starts_with(b"-ERR the take was given up"), "{told:?}");
        } else {
            let Some(Request::Backup(.., reply)) = sent.counts() else {
                panic!("expected a backup");
            };
            acl.sessions_end();
            reply.send(OK).unwrap();
            assert_eq!(wire.response().await, OK);
        }
        wire.ended().await;
    }

    // a write that the node took, and what is behind it in the buffer
    for next in [
        &["AUTH", "alice", "right-pw"][..],
        &["HELLO", "3"],
        &["RESET"],
    ] {
        wire.again().await;
        wire.raw(&[command(&["SET", "k", "v"]), command(next)].concat())
            .await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
            panic!("expected a write");
        };
        acl.sessions_end();
        reply.send(crate::node::REPLY_LOST).unwrap();
        drop(applied);
        assert_eq!(wire.response().await, crate::node::REPLY_LOST);
        wire.ended().await;
        assert!(requests.try_recv().is_err());
    }
}

/// decisions B4: a connection that ends while the client has more on its way is not reset, so the client gets
/// the replies that were written. here its user is deleted
#[tokio::test]
async fn the_end_of_a_deleted_user_does_not_reset_the_connection() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let write = command(&["SET", "k", "v"]);
    // more than one read of the node
    wire.raw(&write.repeat(4 * READ / write.len())).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a write");
    };
    acl.deleted(vec![DEFAULT_USER]);
    reply.send(OK).unwrap();
    applied.send(Some(1)).unwrap();
    assert_eq!(wire.response().await, OK);
    wire.ended().await;
    assert!(requests.try_recv().is_err());
}

/// the next reply that is no line of a MONITOR
async fn but_lines(wire: &mut Wire) -> Bytes {
    loop {
        let reply = wire.response().await;
        if !reply.windows(2).any(|part| part == b" [") {
            return reply;
        }
    }
}

/// a transaction whose entry ran gets the replies of the entry. what this node would answer by itself changes and shows
/// nothing any more, also when the end comes while the sign-in waits for the lines of a MONITOR
#[tokio::test]
async fn an_exec_does_no_local_work_after_the_life_of_its_session() {
    for monitored in [false, true] {
        let (mut wire, mut requests, acl) = fresh().await;
        wire.send(&["PING"]).await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
        if monitored {
            wire.send(&["MONITOR"]).await;
            check(&mut requests, &OK).await;
            let Request::Fence { reply, .. } = request(&mut requests).await else {
                panic!("expected a store turn");
            };
            drop(answer_monitor_fence(reply));
            assert_eq!(wire.response().await, OK);
        }
        let entry = |acl: &Acl| acl.log_reply(9, false);
        acl.deny(
            "key",
            "toplevel",
            "of-before".into(),
            "u".into(),
            String::new(),
        );
        let commands = [
            &["SET", "k", "v"][..],
            &["ACL", "LOG", "RESET"],
            &["ACL", "LOG"],
            &["CLIENT", "LIST"],
            &["AUTH", "alice", "right-pw"],
        ];
        wire.send(&["MULTI"]).await;
        assert_eq!(but_lines(&mut wire).await, OK);
        for command in commands {
            wire.send(command).await;
            check(&mut requests, &OK).await;
            assert_eq!(but_lines(&mut wire).await, b"+QUEUED\r\n".as_slice());
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        for _ in 0..2 {
            let alice = ["ACL", "GETUSER", "vr:alice"];
            sign_in_read(&mut requests, &alice, &open_default()).await;
        }
        let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
            panic!("expected the transaction");
        };
        let gate = acl.subscribers.monitor_gate.read().await;
        if !monitored {
            acl.sessions_end();
        }
        reply.send(Bytes::from_static(b"*1\r\n+OK\r\n")).unwrap();
        applied.send(Some(12)).unwrap();
        if monitored {
            // the sign-in waits for the gate
            timeout(WAIT, async {
                while acl.subscribers.monitor_gate.try_read().is_ok() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            acl.sessions_end();
        }
        drop(gate);
        let mut got = std::mem::take(&mut wire.input).to_vec();
        timeout(WAIT, wire.stream.read_to_end(&mut got))
            .await
            .unwrap()
            .unwrap();
        let local = "-ERR the session has ended, and this command did not run\r\n";
        let want = format!("*5\r\n+OK\r\n{}", local.repeat(4));
        let got = String::from_utf8(got).unwrap();
        assert!(got.ends_with(&want), "{got}");
        let log = String::from_utf8(entry(&acl).to_vec()).unwrap();
        assert!(log.contains("of-before"), "{log}");
    }
}

/// nor does a line of it reach a MONITOR when it waited for the gate until then
#[tokio::test]
async fn no_line_of_an_ended_session_reaches_a_monitor() {
    for exec in [false, true] {
        let (mut wire, mut requests, acl) = fresh().await;
        wire.send(&["PING"]).await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
        if exec {
            wire.begin().await;
            let queued = wire.command(&mut requests, &["GET", "k"]).await;
            assert_eq!(queued, b"+QUEUED\r\n".as_slice());
        }
        let monitor = acl.subscribers.monitor(None, &DEFAULT_USER);
        let gate = acl.subscribers.monitor_gate.write().await;
        wire.send(&[if exec { "EXEC" } else { "PING" }]).await;
        check(&mut requests, &OK).await;
        if exec {
            let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
                panic!("expected the transaction");
            };
            reply.send(Bytes::from_static(b"*1\r\n$-1\r\n")).unwrap();
            applied.send(Some(12)).unwrap();
        }
        // the session goes on to the gate
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        acl.sessions_end();
        drop(gate);
        let mut got = Vec::new();
        timeout(WAIT, wire.stream.read_to_end(&mut got))
            .await
            .unwrap()
            .unwrap();
        let line = timeout(Duration::ZERO, monitor.output.next()).await;
        assert!(line.is_err(), "exec: {exec}");
    }
}

/// a password check that ends after the sessions: its no is as old as its yes
#[tokio::test]
async fn a_late_verdict_on_a_password_is_neither_logged_nor_told() {
    for (command, over) in [(0, false), (0, true), (1, true)] {
        let (asked, answer) = (Arc::default(), Arc::default());
        let held = Some((Arc::clone(&asked), Arc::clone(&answer)));
        let acl = Arc::new(auth_backend_held(held).await);
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        let sent = [
            &["AUTH", "alice", "wrong-pw"][..],
            &["HELLO", "3", "AUTH", "alice", "wrong-pw"],
        ];
        wire.send(sent[command]).await;
        let alice = ["ACL", "GETUSER", "vr:alice"];
        sign_in_read(&mut requests, &alice, &open_default()).await;
        timeout(WAIT, asked.notified()).await.unwrap();
        if over {
            acl.sessions_end();
        }
        answer.notify_one();
        if over {
            wire.ended().await;
        } else {
            assert!(wire.response().await.starts_with(b"-WRONGPASS"));
        }
        let logged = &acl.log_reply(9, false)[..] != b"*0\r\n";
        assert_eq!(
            (logged, acl.metrics.auth_failures.get()),
            (!over, !over as u64)
        );
    }
}

/// a command that still waits before the node is dropped there, and the end of a wait is not
#[tokio::test]
async fn the_node_reads_no_request_of_a_life_that_is_over() {
    let acl = Acl::open();
    let (node, mut requests) = crate::api::clients(8);
    let session = node.clone().of(acl.life());
    let ask = |clients: &crate::api::Clients| {
        let (reply, answer) = oneshot::channel();
        clients.try_send(Request::Check(reply)).ok().unwrap();
        answer
    };
    let (old, own) = (ask(&session), ask(&node));
    let remove = BlockRequest::Remove(7);
    session.try_send(Request::Blocking(remove)).ok().unwrap();
    acl.sessions_end();
    let (late, new) = (ask(&session), ask(&node.of(acl.life())));
    for answer in [Some(own), None, Some(new)] {
        match (requests.recv().await.unwrap(), answer) {
            (Request::Check(reply), Some(answer)) => {
                reply.send(OK).unwrap();
                assert_eq!(answer.await.unwrap(), OK);
            }
            (Request::Blocking(BlockRequest::Remove(7)), None) => {}
            _ => panic!("a request of before"),
        }
    }
    assert!(old.await.is_err() && late.await.is_err());
    assert!(requests.try_recv().is_err());
}

/// parsed again from its start after every read, this request took 11 s in a release build
#[tokio::test]
async fn a_million_arguments_are_read_once() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let request = mget(1_000_000);
    let (sent, argv) = tokio::join!(
        timeout(WAIT, wire.stream.write_all(&request)),
        read(&mut requests)
    );
    sent.unwrap().unwrap();
    assert_eq!(argv.len(), 1_000_000);
    assert!(argv[1..].iter().all(|key| key == "k"));
    assert_eq!(wire.response().await, OK);
}

/// tokio alone gives the thread away after 128 reads, 15 ms of small arguments
#[tokio::test]
async fn a_large_request_is_parsed_in_portions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let (send, mut requests) = crate::api::clients(8);
    let session = Session::new(
        send,
        Mode::Quorum,
        1,
        addr,
        peer,
        Arc::new(Acl::open()),
        None,
        Arc::new(Hints::new("")),
    );
    let turns = Arc::new(AtomicUsize::new(0));
    let (counted, mut served) = (
        turns.clone(),
        Box::pin(connection(stream.into(), session, WRITE_STALL)),
    );
    tokio::spawn(std::future::poll_fn(move |cx| {
        counted.fetch_add(1, Ordering::Relaxed);
        served.as_mut().poll(cx)
    }));
    client.write_all(&command(&["PING"])).await.unwrap();
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    check(&mut requests, &OK).await;
    let request = mget(1_000_000);
    let (sent, argv) = tokio::join!(client.write_all(&request), read(&mut requests));
    sent.unwrap();
    assert_eq!(argv.len(), 1_000_000);
    let turns = turns.load(Ordering::Relaxed);
    assert!(turns >= request.len() / PORTION, "{turns} turns");
}

/// 16 MiB is the most for a request, with the arguments that were taken out of the buffer. one byte
/// more is refused after the last one that fits
#[tokio::test]
async fn the_largest_request_is_counted_whole() {
    let request = |last: usize| {
        let full = vec![b'v'; 1 << 20];
        let mut args = vec![&b"MGET"[..]];
        args.extend([&full[..]; 15]);
        args.push(&full[..last]);
        command(&args)
    };
    let most = (1 << 20) + MAX_REQUEST_BYTES - request(1 << 20).len();
    assert_eq!(request(most).len(), MAX_REQUEST_BYTES);
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let fits = request(most);
    let (sent, argv) = tokio::join!(wire.stream.write_all(&fits), read(&mut requests));
    sent.unwrap();
    assert_eq!(argv.len(), 17);
    assert_eq!(wire.response().await, OK);
    let large = request(most + 1);
    let (but_one, last) = large[..MAX_REQUEST_BYTES].split_at(MAX_REQUEST_BYTES - 1);
    wire.raw(but_one).await;
    assert!(
        timeout(Duration::from_millis(100), wire.stream.readable())
            .await
            .is_err()
    );
    wire.raw(last).await;
    assert_eq!(
        wire.response().await,
        b"-ERR Protocol error: request too large\r\n".as_slice()
    );
    wire.ended().await;
}

/// the buffer is as small after a long line as before it
#[tokio::test]
async fn a_long_line_gives_its_memory_back() {
    let (mut input, mut stream, mut client, memory) = reading(usize::MAX).await;
    let line = [b"PING ", &[b'a'; 60_000][..], b"\nPI"].concat();
    client.write_all(&line).await.unwrap();
    while input.bytes.len() < line.len() {
        assert_ne!(input.read(&mut stream).await.unwrap(), 0);
    }
    assert!(memory.used() >= line.len() - FREE, "{}", memory.used());
    assert_eq!(input.parse(true).unwrap().unwrap().1, line.len() - 2);
    input.command_done();
    assert_eq!(&input.bytes[..], b"PI");
    assert_eq!((input.bytes.capacity(), memory.used()), (READ, 0));
    // reads of small requests use the same memory again
    let at = input.bytes.as_ptr();
    for _ in 0..3 {
        client.write_all(&[b'\n'; READ - 2]).await.unwrap();
        let mut left = READ - 2;
        while left > 0 {
            left -= input.read(&mut stream).await.unwrap();
        }
        while input.parse(true).unwrap().is_some() {}
        client.write_all(b"PI").await.unwrap();
        input.read(&mut stream).await.unwrap();
    }
    assert_eq!(input.bytes.as_ptr(), at);
}

/// valkey 9.2.2 (probed): a client that is not signed in sends at most 10 arguments of at most 16384
/// bytes. the header alone is refused, after the replies to what came before it
#[tokio::test]
async fn a_client_that_is_not_signed_in_has_valkeys_limits() {
    let (mut wire, mut requests, _) = fresh().await;
    let noauth = b"-NOAUTH Authentication required.\r\n".as_slice();
    // the facts of `default` are read once, and are known after that
    let mut asked = false;
    for (over, refusal) in [
        (&b"*11\r\n"[..], MULTIBULK),
        (b"*1048577\r\n", MULTIBULK),
        (b"*2\r\n$4\r\nAUTH\r\n$16385\r\n", BULK),
        (b"*2\r\n$3\r\nGET\r\n$536870912\r\n", BULK),
    ] {
        let within = [mget(10), command(&["GET", &"k".repeat(16384)])].concat();
        wire.raw(&[&within[..], over].concat()).await;
        for _ in 0..2 {
            if !std::mem::replace(&mut asked, true) {
                sign_in_read(&mut requests, &DEFAULT, &closed_default()).await;
            } else {
                check(&mut requests, &OK).await;
            }
            assert_eq!(wire.response().await, noauth);
        }
        assert_eq!(wire.response().await, refusal);
        wire.ended().await;
        wire.again().await;
    }
    assert!(requests.try_recv().is_err());
    // AUTH has the same limit, and HELLO with its options stays below it
    wire.raw(&command(&["AUTH", "alice", &"p".repeat(16384)]))
        .await;
    acl_read(
        &mut requests,
        &["ACL", "GETUSER", "vr:alice"],
        &closed_default(),
    )
    .await;
    assert!(wire.response().await.starts_with(b"-WRONGPASS"));
    wire.send(&["HELLO", "3", "AUTH", "alice", "right-pw", "SETNAME", "c1"])
        .await;
    for _ in 0..2 {
        sign_in_read(
            &mut requests,
            &["ACL", "GETUSER", "vr:alice"],
            &open_default(),
        )
        .await;
    }
    assert!(wire.response().await.starts_with(b"%7\r\n"));
}

/// a `default` without a password is signed in, as in valkey, before its first command too
#[tokio::test]
async fn a_default_without_a_password_has_no_such_limits() {
    for request in [mget(11), command(&["GET", &"k".repeat(16385)])] {
        let (mut wire, mut requests, _) = fresh().await;
        wire.raw(&request).await;
        acl_read(&mut requests, &DEFAULT, &open_default()).await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        assert_eq!(command(&read(&mut requests).await), request);
        assert_eq!(wire.response().await, OK);
        // signed in: nothing is asked again
        wire.raw(&request).await;
        assert_eq!(command(&read(&mut requests).await), request);
    }
}

/// the limits are those of the moment when the request is reached: a command before it in the same
/// write has run
#[tokio::test]
async fn a_pipeline_meets_the_limits_after_the_commands_before_it() {
    let auth = command(&["AUTH", "alice", "right-pw"]);
    let (mut wire, mut requests, _) = fresh().await;
    let mut mset = vec!["v"; 21];
    mset[0] = "MSET";
    wire.raw(&[&auth[..], &command(&mset)].concat()).await;
    wire.alice(&mut requests).await;
    acl_read(
        &mut requests,
        &["ACL", "GETUSER", "vr:alice"],
        &open_default(),
    )
    .await;
    let Request::Submit { commands, .. } = request(&mut requests).await else {
        panic!("expected the MSET");
    };
    assert_eq!(plain(commands)[0].len(), 21);

    let (mut wire, mut requests, _) = fresh().await;
    let reset = command(&["RESET"]);
    wire.raw(&[&auth[..], &reset, &mget(11)].concat()).await;
    wire.alice(&mut requests).await;
    assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
    acl_read(&mut requests, &DEFAULT, &closed_default()).await;
    assert_eq!(wire.response().await, MULTIBULK);
    wire.ended().await;
}

/// an ACL change of `default` counts for the next request of a connection that is not signed in
#[tokio::test]
async fn a_changed_default_counts_for_the_next_request() {
    let (mut wire, mut requests, acl) = fresh().await;
    // the node refuses the sign-in, the limits were lifted for this request only
    wire.raw(&mget(11)).await;
    acl_read(&mut requests, &DEFAULT, &open_default()).await;
    sign_in_read(&mut requests, &DEFAULT, FENCED).await;
    assert_eq!(wire.response().await, FENCED);
    acl.changed();
    wire.raw(&mget(11)).await;
    acl_read(&mut requests, &DEFAULT, &closed_default()).await;
    assert_eq!(wire.response().await, MULTIBULK);
    wire.ended().await;

    wire.again().await;
    wire.send(&["PING"]).await;
    check(&mut requests, &OK).await;
    assert!(wire.response().await.starts_with(b"-NOAUTH"));
    // a user that is off signs nobody in, with a password or without one
    acl.changed();
    wire.raw(&mget(11)).await;
    let off = getuser(&["off", "nopass"], "+@all", "~*");
    acl_read(&mut requests, &DEFAULT, &off).await;
    assert_eq!(wire.response().await, MULTIBULK);
    wire.ended().await;

    wire.again().await;
    acl.changed();
    wire.raw(&mget(11)).await;
    acl_read(&mut requests, &DEFAULT, &open_default()).await;
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    assert_eq!(read(&mut requests).await.len(), 11);
}

/// while the node cannot tell whether `default` needs a password it takes no large request from a
/// client that is not signed in: the refusal of the gate, then the end. the next connection is served
/// once it can
#[tokio::test]
async fn a_large_first_request_is_refused_while_the_backend_is_away() {
    let (mut wire, mut requests, _) = fresh().await;
    let pipeline = [command(&["PING"]), mget(11)].concat();
    wire.raw(&pipeline).await;
    sign_in_read(&mut requests, &DEFAULT, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    acl_read(&mut requests, &DEFAULT, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    wire.ended().await;

    wire.again().await;
    wire.raw(&pipeline).await;
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
    assert_eq!(read(&mut requests).await.len(), 11);
    assert_eq!(wire.response().await, OK);
}

/// the byte in "expected '$'" goes out as it came; CR and LF would end the reply
#[tokio::test]
async fn an_unexpected_byte_is_shown_as_it_came() {
    for (byte, shown) in [(b'x', b'x'), (0xe9, 0xe9), (0, 0), (b'\r', b' ')] {
        let (mut wire, _requests) = Wire::start(Mode::Quorum).await;
        wire.raw(&[b"*1\r\n", &[byte][..], b"\r\n"].concat()).await;
        let text = [
            &b"-ERR Protocol error: expected '$', got '"[..],
            &[shown],
            b"'\r\n",
        ];
        assert_eq!(wire.response().await, text.concat());
        wire.ended().await;
    }
}

/// a connection to be served in this test, its session's output, and the client's side
pub(super) async fn accepted(
    acl: Acl,
    memory: &Arc<RequestMemory>,
) -> (
    impl Future<Output = Result<Option<OwnedReadHalf>>> + use<>,
    Arc<Subscription>,
    TcpStream,
    crate::api::Requests,
) {
    let (listener, client) = loopback().await;
    let (stream, peer) = listener.accept().await.unwrap();
    let (send, requests) = crate::api::clients(8);
    let addr = listener.local_addr().unwrap();
    let hints = Arc::new(Hints::new(""));
    let mut session = Session::new(
        send,
        Mode::Quorum,
        1,
        addr,
        peer,
        Arc::new(acl),
        None,
        hints,
    );
    session.memory = Account::new(memory.clone());
    let output = session.output.clone();
    (
        connection(stream.into(), session, WRITE_STALL),
        output,
        client,
        requests,
    )
}

/// a client that is closed while the node asks for its limits is not read on
#[tokio::test]
async fn a_client_closed_while_its_limits_are_asked_for_ends() {
    for facts in [open_default(), closed_default()] {
        let acl = auth_backend().await;
        let (served, output, mut client, mut requests) =
            accepted(acl, &RequestMemory::new(MB)).await;
        let served = tokio::spawn(served);
        client.write_all(&mget(11)).await.unwrap();
        let Request::AclRead {
            reply,
            sign_in: false,
            ..
        } = request(&mut requests).await
        else {
            panic!("expected the facts of default");
        };
        output.close_origin();
        // the close is seen before the answer
        tokio::task::yield_now().await;
        reply.send(facts.into()).unwrap();
        timeout(WAIT, served).await.unwrap().unwrap().unwrap();
        assert!(requests.try_recv().is_err());
    }
}

/// so is one that is closed in the middle of a request
#[tokio::test]
async fn a_client_closed_in_the_middle_of_a_request_ends() {
    let (served, output, mut client, mut requests) =
        accepted(Acl::open(), &RequestMemory::new(MB)).await;
    let served = tokio::spawn(served);
    let next = command(&["PING", &"v".repeat(4096)]);
    let ping = command(&["PING"]);
    client
        .write_all(&[&ping[..], &next[..2000]].concat())
        .await
        .unwrap();
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    check(&mut requests, &OK).await;
    let mut pong = [0; 7];
    client.read_exact(&mut pong).await.unwrap();
    output.close_origin();
    timeout(WAIT, served).await.unwrap().unwrap().unwrap();
}

/// the pushes of a tracking client do not wait for the rest of a request, and do not disturb it
#[tokio::test]
async fn an_invalidation_comes_in_the_middle_of_a_request() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    wire.send(&["CLIENT", "TRACKING", "ON"]).await;
    check(&mut requests, &OK).await;
    let fake = open_test_pin(&mut requests, &acl.subscribers).await;
    assert_eq!(wire.response().await, OK);
    let value = "v".repeat(4096);
    let next = command(&["PING", &value]);
    // in an argument, in a header and between a CR and its LF
    for cut in [2000, 16, 13] {
        // the reply to the first shows that the part of the second was read with it
        let first = command(&["PING", "first"]);
        wire.raw(&[&first[..], &next[..cut]].concat()).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"$5\r\nfirst\r\n".as_slice());
        let change = Bytes::from_static(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n");
        fake.send(change.clone());
        assert_eq!(wire.response().await, change, "cut at {cut}");
        wire.raw(&next[cut..]).await;
        check(&mut requests, &OK).await;
        assert_eq!(
            wire.response().await,
            format!("$4096\r\n{value}\r\n").into_bytes()
        );
    }
}

/// an ACL change wakes the loop in the middle of a request. what has arrived of it stays, and the limits
/// that were lifted for it stay lifted
#[tokio::test]
async fn an_acl_change_in_the_middle_of_a_request_does_not_disturb_it() {
    let value = "k".repeat(16385);
    let mut args = ["k"; 12];
    (args[0], args[11]) = ("MGET", &value);
    let whole = command(&args);
    let last = whole.len() - value.len() - 2;
    let header = last - "$16385\r\n".len();
    // before the last argument, in its header, in the argument and between its CR and LF
    for cut in [header, header + 3, last + 2000, whole.len() - 1] {
        let (part, rest) = whole.split_at(cut);
        // signed in: the change makes the node ask whether the user is still there
        let (mut wire, mut requests, acl) = fresh().await;
        let first = command(&["PING"]);
        wire.raw(&[&first[..], part].concat()).await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
        acl.changed();
        acl_read(&mut requests, &DEFAULT, &open_default()).await;
        wire.raw(rest).await;
        assert_eq!(command(&read(&mut requests).await), whole, "cut at {cut}");
        assert_eq!(wire.response().await, OK);

        // not signed in: the limits are asked for once, by the count in front
        let (mut wire, mut requests, acl) = fresh().await;
        wire.raw(part).await;
        acl_read(&mut requests, &DEFAULT, &open_default()).await;
        acl.changed();
        // the loop sees the change before the rest
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        wire.raw(rest).await;
        sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
        assert_eq!(command(&read(&mut requests).await), whole, "cut at {cut}");
        assert_eq!(wire.response().await, OK);
    }
}

/// CLIENT INFO counts every byte that was read, also those that the parser took out of the buffer, and
/// shows what waits behind the command
#[tokio::test]
async fn client_info_counts_a_request_that_came_in_parts() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let next = command(&["PING", &"v".repeat(4096)]);
    wire.raw(&next[..2000]).await;
    wire.raw(&next[2000..]).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await.len(), 4096 + "$4096\r\n\r\n".len());
    let info = command(&["CLIENT", "INFO"]);
    wire.raw(&[&info[..], &next[..2000]].concat()).await;
    check(&mut requests, &OK).await;
    let reply = wire.response().await;
    let shown = std::str::from_utf8(parse_bulk(&reply).unwrap()).unwrap();
    let read = command(&["PING"]).len() + next.len() + info.len() + 2000;
    for field in [" qbuf=2000 ".to_string(), format!(" tot-net-in={read} ")] {
        assert!(shown.contains(&field), "{field}: {shown}");
    }
    wire.raw(&next[2000..]).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await.len(), 4096 + "$4096\r\n\r\n".len());
}

/// CLIENT REPLY holds for the error that ends a connection as well
#[tokio::test]
async fn a_client_without_replies_gets_no_protocol_error() {
    for mode in ["OFF", "SKIP"] {
        let (mut wire, _requests) = Wire::start(Mode::Quorum).await;
        let quiet = command(&["CLIENT", "REPLY", mode]);
        wire.raw(&[&quiet[..], b"*1\r\nx\r\n"].concat()).await;
        wire.ended().await;
    }
}
