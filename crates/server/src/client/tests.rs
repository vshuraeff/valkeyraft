use std::cell::Cell;
use std::io::ErrorKind;
use std::net::{IpAddr, SocketAddr};
use std::pin::pin;
use std::sync::Weak;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Buf;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpSocket;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use valkeyraft_resp::{frame_len, parse_bulk, split_array};

use super::relay::WRITE_STALL;
use super::*;

mod commandlog;
mod drain;
mod memory;
mod requests;
mod spop;

use valkeyraft_proto::Op;

use crate::api::{ChangeEnd, FENCED, LOADING};
use crate::auth::UserFacts;
use crate::pinned::tests::{CONFIRMED, FIXED, Fake, Recipient, message, only};
use crate::pinned::{
    Boundary, FRAME_COST, Fence, Redirect, RedirectSink, Subscribers, Subscription,
};
use crate::testing::{WAIT, without_timers};

/// a reply that is not there after this is looked at, and again if it never comes
const LATE: Duration = Duration::from_secs(3);
/// of the node of a test
const MAX_CLIENTS: usize = 256;
/// of each buffer of a test's sockets; a connection holds less than MB in all
const SOCKET: u32 = 64 * 1024;

#[test]
fn argument_budget_charges_each_command_against_the_remaining_total() {
    let repeated = ["MGET", "k", "k"].map(Bytes::from);
    assert_eq!(charge_reply_elements(4, &repeated), Some(2));
    assert_eq!(charge_reply_elements(2, &repeated), Some(0));
    assert_eq!(charge_reply_elements(1, &repeated), None);
}

#[tokio::test]
async fn an_over_budget_queue_refusal_discards_every_effect() {
    let (requests, mut events) = crate::api::clients(1);
    let addr = ([127, 0, 0, 1], 1).into();
    let mut session = Session::new(
        requests,
        Mode::Quorum,
        1,
        addr,
        addr,
        Arc::new(Acl::open()),
        None,
        Arc::new(Hints::new("")),
    );
    session.txn = Some(Transaction::new(&session.memory));
    let mut queue = |argv: &[&'static str]| {
        let argv = argv.iter().copied().map(Bytes::from).collect::<Vec<_>>();
        session.queue(route_queued(&argv), argv, 32, 3)
    };
    assert_eq!(queue(&["INCR", "k"]), "+QUEUED\r\n");
    assert_eq!(
        queue(&["HGETDEL", "h", "FIELDS", "2", "f", "f"]),
        "+QUEUED\r\n"
    );
    assert_eq!(
        queue(&["BITFIELD", "k", "GET", "i8", "0", "GET", "i8", "8"]),
        "-ERR 'bitfield' brings the transaction above the ValkeyRaft limit of 3 reply elements\r\n"
    );
    assert!(matches!(session.transaction(TxnCmd::Exec).await.unwrap(),
        Response::Reply(reply) if reply.starts_with(b"-EXECABORT")));
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn a_standalone_command_over_the_reply_limit_never_reaches_the_actor() {
    let (requests, mut events) = crate::api::clients(1);
    let addr = ([127, 0, 0, 1], 1).into();
    let mut session = Session::new(
        requests,
        Mode::Quorum,
        1,
        addr,
        addr,
        Arc::new(Acl::open()),
        None,
        Arc::new(Hints::new("")),
    );
    let user = getuser(&["on", "nopass"], "+@all", "~*");
    let (result, ()) = timeout(WAIT, async {
        tokio::join!(
            session.dispatch(["MGET", "k", "k", "k"].map(Bytes::from).to_vec(), 32, 2),
            sign_in_read(&mut events, &["ACL", "GETUSER", "vr:default"], &user),
        )
    })
    .await
    .unwrap();
    assert!(events.try_recv().is_err(), "nothing read or proposed");
    assert!(matches!(result.unwrap(), Response::Reply(reply)
        if reply == "-ERR 'mget' is above the ValkeyRaft limit of 2 reply elements\r\n"));
}

#[tokio::test]
async fn request_metrics_count_a_suppressed_reply_once() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.status.acl.get_or_init(|| acl);
    wire.sign_in(&mut requests).await;
    wire.send(&["CLIENT", "REPLY", "SKIP"]).await;
    wire.send(&["GET", "missing"]).await;
    let Request::Read { reply, .. } = request(&mut requests).await else {
        panic!("expected a read");
    };
    reply.send(Bytes::from_static(LOADING)).unwrap();
    wire.send(&["PING"]).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"+PONG\r\n".as_slice());
    let metrics = crate::metrics::text(&wire.status);
    assert!(metrics.contains("valkeyraft_requests_total{route=\"read\",result=\"loading\"} 1\n"));
    assert!(metrics.contains("valkeyraft_requests_total{route=\"local\",result=\"ok\"} 3\n"));
}

#[tokio::test]
async fn a_client_can_read_its_write_reply_after_shutting_down_its_write_half() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.send(&["INCR", "counter"]).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a write");
    };
    wire.stream.shutdown().await.unwrap();
    assert!(!reply.is_closed());
    reply.send(Bytes::from_static(b":1\r\n")).unwrap();
    applied.send(Some(0)).unwrap();
    assert_eq!(wire.response().await, b":1\r\n".as_slice());
}

/// a listener and a connection to it. the buffers have a fixed size: left alone they grow to megabytes
/// under load, and what a client leaves unread may fit in them
async fn loopback() -> (TcpListener, TcpStream) {
    let [server, client] = [(); 2].map(|()| {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(SOCKET).unwrap();
        socket.set_recv_buffer_size(SOCKET).unwrap();
        socket
    });
    server.bind(([127, 0, 0, 1], 0).into()).unwrap();
    let listener = server.listen(8).unwrap();
    let client = client.connect(listener.local_addr().unwrap());
    (listener, client.await.unwrap())
}

/// the rows of both ends of the connection in /proc/net/tcp of linux or netstat of macOS
fn sockets(client: SocketAddr, node: SocketAddr) -> std::io::Result<String> {
    let linux = cfg!(target_os = "linux");
    let listed = if linux {
        // a container has no netstat
        std::fs::read_to_string("/proc/net/tcp")?
    } else {
        let listed = std::process::Command::new("netstat").arg("-an").output()?;
        String::from_utf8(listed.stdout).unwrap()
    };
    let ends = [client, node].map(|addr| match addr.ip() {
        IpAddr::V4(ip) if linux => {
            let ip = u32::from_ne_bytes(ip.octets());
            format!("{ip:08X}:{:04X}", addr.port())
        }
        ip => format!("{ip}.{}", addr.port()),
    });
    let of_both = |row: &&str| {
        let mut ends = ends.iter();
        ends.all(|end| row.split_whitespace().any(|field| field == end))
    };
    Ok(listed
        .lines()
        .filter(of_both)
        .collect::<Vec<_>>()
        .join("\n"))
}

/// serves a client whose invalidations another client gets. `end` ends it and keeps what it returns, so
/// that nothing else does; the route is settled then. without that the drop of the connection closes
/// the recipient, which has done nothing
async fn departs<T>(end: impl AsyncFnOnce(TcpStream, crate::api::Requests, &Acl) -> T) {
    let (listener, client) = loopback().await;
    let (server, peer) = listener.accept().await.unwrap();
    let acl = Arc::new(Acl::open());
    let origin = acl.subscribers.add(1);
    let recipient = Recipient::of(&origin);
    let (clients, requests) = crate::api::clients(1);
    let mut session = Session::new(
        clients,
        Mode::Quorum,
        1,
        server.local_addr().unwrap(),
        peer,
        acl.clone(),
        Some(origin.clone()),
        Arc::new(valkeyraft_backend::Hints::new("")),
    );
    session.auth.become_user(DEPARTING, acl.deletion_epoch());
    // the connection is served first, up to where it waits for the client
    let both = async {
        tokio::join!(
            connection(server.into(), session, WRITE_STALL),
            end(client, requests, &acl)
        )
    };
    let _kept = timeout(WAIT, both).await.unwrap();
    assert!(origin.output.is_closed());
    recipient.settled();
}

const DEPARTING: Bytes = Bytes::from_static(b"departing");

#[tokio::test]
async fn frontend_eof_settles_only_the_departing_tracking_route() {
    departs(async |client, _, _| drop(client)).await;
}

#[tokio::test]
async fn a_reset_connection_settles_only_the_departing_tracking_route() {
    departs(async |client, _, _| {
        let linger = Some(Duration::ZERO);
        rustix::net::sockopt::set_socket_linger(&client, linger).unwrap();
    })
    .await;
}

#[tokio::test]
async fn a_failed_write_settles_only_the_departing_tracking_route() {
    let origin = Subscribers::new(0).add(1);
    let recipient = Recipient::of(&origin);
    let (listener, client) = loopback().await;
    let (socket, _) = listener.accept().await.unwrap();
    let mut relay = Relay::new(ClientIo::from(socket).split(WRITE_STALL).1, origin);
    drop(client);
    // the first write can still succeed: it is what the system answers with a reset
    let fails = async { while relay.reply(None, OK, false).await.is_ok() {} };
    timeout(WAIT, fails).await.unwrap();
    recipient.settled();
}

#[tokio::test]
async fn a_protocol_error_settles_only_the_departing_tracking_route() {
    // with a last reply and, after CLIENT REPLY OFF, without one
    for quiet in [false, true] {
        departs(async |mut client, mut requests, acl| {
            if quiet {
                let facts = getuser(&["on"], "+@all", "~*");
                acl.remember(0, DEPARTING, UserFacts::parse(&facts).unwrap());
                let mut off = BytesMut::new();
                encode::command(&mut off, &["CLIENT", "REPLY", "OFF"]);
                client.write_all(&off).await.unwrap();
            }
            client.write_all(b"*1\r\nx\r\n").await.unwrap();
            let mut reply = Vec::new();
            client.read_to_end(&mut reply).await.unwrap();
            assert_eq!(reply.starts_with(b"-ERR Protocol error"), !quiet);
            assert!(requests.try_recv().is_err());
            client
        })
        .await;
    }
}

#[tokio::test]
async fn deleted_user_settles_only_the_departing_tracking_route() {
    departs(async |client, _, acl| {
        acl.deleted(vec![DEPARTING]);
        acl.changed();
        client
    })
    .await;
}

/// the deletion is found by the next command, before the change of the ACL has woken the connection: in
/// the list of deletions, in the facts of the user, or in the verdict on the command
#[tokio::test]
async fn a_deleted_user_with_a_command_settles_only_the_departing_tracking_route() {
    let facts = ["ACL", "GETUSER", "vr:departing"];
    let verdict = ["ACL", "DRYRUN", "vr:departing", "PING"];
    let limited = getuser(&["on"], "+get", "~*");
    let unknown = b"-ERR User 'vr:departing' not found\r\n";
    let reads: [&[(&[&str], &[u8])]; 3] = [
        &[],
        &[(&facts, b"$-1\r\n")],
        &[(&facts, &limited), (&verdict, unknown)],
    ];
    for reads in reads {
        departs(async |mut client, mut requests, acl| {
            if reads.is_empty() {
                acl.deleted(vec![DEPARTING]);
            }
            client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
            for (read, reply) in reads {
                acl_read(&mut requests, read, reply).await;
            }
            client
        })
        .await;
    }
}

#[tokio::test]
async fn forced_tracking_loss_closes_an_ineligible_redirect_recipient() {
    let all = Arc::new(Subscribers::new(0));
    let target = all.add(0);
    let origin = all.add(0);
    let (_fake, pin) = Fake::start_with_output(&all, Some(origin.clone())).await;
    origin.set_tracking(
        &all,
        true,
        Some(Redirect::new(20, &target, RedirectSink::fake(2))),
    );
    let next = Recipient::of(&target);
    let (listener, _client) = loopback().await;
    let (socket, _) = listener.accept().await.unwrap();
    let mut relay = Relay::new(ClientIo::from(socket).split(WRITE_STALL).1, target.clone());
    let registration = pin.registration(0, vec![Bytes::from_static(b"key")], false);
    registration.fail();

    timeout(WAIT, relay.run())
        .await
        .expect("a bare RESP2 recipient closes on forced loss")
        .unwrap();
    assert!(relay.closed() && target.output.is_closed());
    next.settled();
}

async fn tracking_relay_reply(
    relay: &mut Relay,
    output: &Arc<Subscription>,
    socket: &mut TcpStream,
    expected: &[u8],
) {
    let unit = OutputUnit::start(output.clone());
    unit.place_if_local();
    timeout(
        WAIT,
        relay.reply(Some(unit.id()), Bytes::from_static(b"+PONG\r\n"), false),
    )
    .await
    .unwrap()
    .unwrap();
    let mut received = vec![0; expected.len()];
    timeout(WAIT, socket.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, expected);
}

#[tokio::test]
async fn a_deferred_reset_survives_ineligible_views_and_is_written_once() {
    for redirected in [false, true] {
        let all = Subscribers::new(0);
        let target = all.add(0);
        let origin = if redirected {
            all.add(1)
        } else {
            target.clone()
        };
        let route = redirected.then(|| Redirect::new(20, &target, RedirectSink::fake(2)));
        origin.set_tracking(&all, true, route);
        let (listener, mut client) = loopback().await;
        let (socket, _) = listener.accept().await.unwrap();
        let mut relay = Relay::new(ClientIo::from(socket).split(WRITE_STALL).1, target.clone());

        let recipient = origin.cache_recipient().unwrap();
        recipient.invalidate_when_eligible();
        tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;
        recipient.invalidate_when_eligible();
        tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;
        relay.set_view(false, false);
        tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;

        relay.set_view(!redirected, redirected);
        let reset_then_reply = if redirected {
            &b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n$-1\r\n+PONG\r\n"[..]
        } else {
            &b">2\r\n$10\r\ninvalidate\r\n_\r\n+PONG\r\n"[..]
        };
        tracking_relay_reply(&mut relay, &target, &mut client, reset_then_reply).await;
        relay.set_view(true, false);
        tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;
    }
}

#[tokio::test]
async fn losing_resp3_defers_the_own_cache_reset_until_resp3_returns() {
    let all = Subscribers::new(0);
    let target = all.add(0);
    let (listener, mut client) = loopback().await;
    let (socket, _) = listener.accept().await.unwrap();
    let mut relay = Relay::new(ClientIo::from(socket).split(WRITE_STALL).1, target.clone());
    relay.set_view(true, false);
    target.set_tracking(&all, true, None);

    relay.set_view(false, false);
    tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;
    relay.set_view(true, false);
    tracking_relay_reply(
        &mut relay,
        &target,
        &mut client,
        b">2\r\n$10\r\ninvalidate\r\n_\r\n+PONG\r\n",
    )
    .await;
    relay.set_view(true, false);
    tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;
}

#[tokio::test]
async fn a_redirected_frame_dropped_in_resp2_defers_a_reset() {
    let all = Arc::new(Subscribers::new(0));
    let target = all.add(0);
    let (fake, _sink) = Fake::redirect(all, target.clone()).await;
    let (listener, mut client) = loopback().await;
    let (socket, _) = listener.accept().await.unwrap();
    let mut relay = Relay::new(ClientIo::from(socket).split(WRITE_STALL).1, target.clone());
    fake.send(Bytes::from_static(
        b">2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nkey\r\n",
    ));
    timeout(WAIT, async {
        while target.output.queued() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    tracking_relay_reply(&mut relay, &target, &mut client, b"+PONG\r\n").await;
    relay.set_view(false, true);
    tracking_relay_reply(
        &mut relay,
        &target,
        &mut client,
        b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n$-1\r\n+PONG\r\n",
    )
    .await;
}

/// the commands of an entry none of which blocks
fn plain(commands: Vec<Command>) -> Vec<Vec<Bytes>> {
    let argv = |command| match command {
        Command::Plain(argv) => argv,
        Command::Checked(checked) => panic!("a blocking command: {checked:?}"),
        Command::TooLarge => panic!("an oversized command"),
        Command::Indexed { .. } => panic!("a wide command"),
    };
    commands.into_iter().map(argv).collect()
}

struct Wire {
    stream: TcpStream,
    input: BytesMut,
    listener: JoinHandle<Result<()>>,
    /// of its pinned connection, once it had a write on its way
    subscription: Weak<Subscription>,
    status: Arc<Status>,
    /// of the node
    memory: Arc<RequestMemory>,
}

impl Drop for Wire {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

impl Wire {
    /// a connection signed in as the nopass `default` with every permission
    async fn start(mode: Mode) -> (Self, crate::api::Requests) {
        let (mut wire, mut requests) = Self::start_with(mode, Arc::new(Acl::open())).await;
        wire.sign_in(&mut requests).await;
        (wire, requests)
    }

    /// the nopass `default` signs the connection in once the node admits it
    async fn sign_in(&mut self, requests: &mut crate::api::Requests) {
        self.send(&["PING"]).await;
        sign_in_read(
            requests,
            &["ACL", "GETUSER", "vr:default"],
            &getuser(&["on", "nopass"], "+@all", "~*"),
        )
        .await;
        check(requests, &OK).await;
        assert_eq!(self.response().await, b"+PONG\r\n".as_slice());
    }

    /// another connection to the same node
    async fn another(&self, requests: &mut crate::api::Requests) -> Self {
        let addr = self.stream.peer_addr().unwrap();
        let mut other = Self {
            stream: TcpStream::connect(addr).await.unwrap(),
            input: BytesMut::new(),
            listener: tokio::spawn(async { Ok(()) }),
            subscription: Weak::new(),
            status: self.status.clone(),
            memory: self.memory.clone(),
        };
        other.sign_in(requests).await;
        other
    }

    async fn start_with(mode: Mode, acl: Arc<Acl>) -> (Self, crate::api::Requests) {
        Self::start_at(mode, acl, "").await
    }

    /// `backend` is where the connection reads the candidates of SPOP
    async fn start_at(mode: Mode, acl: Arc<Acl>, backend: &str) -> (Self, crate::api::Requests) {
        Self::start_within(mode, acl, backend, 512 * MB).await
    }

    /// a node whose clients share `memory` bytes for their requests
    async fn start_within(
        mode: Mode,
        acl: Arc<Acl>,
        backend: &str,
        memory: usize,
    ) -> (Self, crate::api::Requests) {
        let memory = RequestMemory::new(memory);
        let (listener, stream) = loopback().await;
        let addr = listener.local_addr().unwrap();
        let (send, receive) = crate::api::clients(8);
        let config = Config {
            cluster_name: "test".into(),
            node_id: 0,
            arbiter: false,
            first_arbiter: None,
            arbiter_backlog_max_mb: 1024,
            client_addr: addr.to_string(),
            peer_addr: String::new(),
            backend_addr: backend.to_string(),
            wal_dir: Default::default(),
            admin_addr: None,
            control_socket: None,
            fsync: Default::default(),
            default_mode: mode,
            apply_reaps: Default::default(),
            debug_faults: true,
            peer_tls: None,
            client_tls: None,
            allow_insecure: Default::default(),
            heartbeat_ms: 50,
            suspect_ms: 500,
            lease_ms: 1500,
            max_skew_ms: 2000,
            reap_interval_ms: 0,
            reap_batch: 256,
            order: Default::default(),
            read_pool: 8,
            max_clients: MAX_CLIENTS,
            log_format: Default::default(),
            subscriber_memory_mb: 0,
            drain_delay_ms: 0,
            drain_timeout_ms: 8000,
            request_memory_mb: 512,
            password_file: None,
            password_env: None,
            peer_addrs: Default::default(),
            seeds: Vec::new(),
            join: false,
            lifecycle: Default::default(),
            peers: Vec::new(),
            members: Vec::new(),
        };
        let hints = Arc::new(Hints::new(backend));
        hints.open("run");
        let status = Arc::new(Status::new(&config));
        (
            Self {
                stream,
                input: BytesMut::new(),
                listener: tokio::spawn(serve(
                    listener.into(),
                    config,
                    send,
                    acl,
                    hints,
                    status.clone(),
                    memory.clone(),
                )),
                subscription: Weak::new(),
                status,
                memory,
            },
            receive,
        )
    }

    async fn send(&mut self, args: &[&str]) {
        let mut output = BytesMut::new();
        encode::command(&mut output, args);
        self.stream.write_all(&output).await.unwrap();
    }

    /// the next frame. one that does not arrive is reported as it was after LATE and at the end: what came
    /// in between tells a slow host from a hang
    async fn response(&mut self) -> Bytes {
        if let Ok(frame) = timeout(LATE, self.frame()).await {
            return frame;
        }
        let late = self.state();
        if let Ok(frame) = timeout(WAIT, self.frame()).await {
            return frame;
        }
        panic!(
            "no reply\nafter {LATE:?}: {late}\nafter {WAIT:?} more: {}",
            self.state()
        )
    }

    /// bytes in the receive queue of the client: nobody reads. in the send queue of the node: the system
    /// does not deliver. in neither: the node has written no more, or did not get to run since
    fn state(&self) -> String {
        let pinned = self.subscription.upgrade();
        let pinned = pinned.map(|s| (s.account.held(), s.output.is_closed()));
        let read = self.input.len();
        let [client, node] = [self.stream.local_addr(), self.stream.peer_addr()];
        // a host without netstat must not end a test whose reply is only late
        let sockets = sockets(client.unwrap(), node.unwrap())
            .unwrap_or_else(|error| format!("not listed: {error}"));
        format!("{read} bytes of it read, (held, closed): {pinned:?}, sockets:\n{sockets}")
    }

    /// cancel-safe
    async fn frame(&mut self) -> Bytes {
        loop {
            if let Some(len) = frame_len(&self.input).unwrap() {
                return self.input.split_to(len).freeze();
            }
            assert_ne!(
                self.stream.read_buf(&mut self.input).await.unwrap(),
                0,
                "unexpected eof"
            );
        }
    }

    async fn command(&mut self, requests: &mut crate::api::Requests, args: &[&str]) -> Bytes {
        self.send(args).await;
        check(requests, &OK).await;
        self.response().await
    }

    async fn ended(&mut self) {
        let end = timeout(WAIT, self.stream.read_u8()).await.unwrap();
        assert_eq!(end.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }

    async fn begin(&mut self) {
        self.send(&["MULTI"]).await;
        assert_eq!(self.response().await, OK);
    }
}

#[tokio::test]
async fn monitor_captures_only_admitted_commands_and_uses_the_selected_database() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let monitor = acl.subscribers.monitor(None, &"default".into());

    wire.send(&["PING"]).await;
    check(&mut requests, &Bytes::from_static(FENCED)).await;
    assert_eq!(wire.response().await, FENCED);
    wire.send(&["GET", "unavailable"]).await;
    let Request::Read { reply, .. } = request(&mut requests).await else {
        panic!("expected a read at the store barrier");
    };
    reply.send(Bytes::from_static(LOADING)).unwrap();
    assert_eq!(wire.response().await, LOADING);
    assert!(
        wire.command(&mut requests, &["NOT-A-COMMAND"])
            .await
            .starts_with(b"-ERR")
    );
    assert_eq!(wire.command(&mut requests, &["SELECT", "4"]).await, OK);
    let frame = timeout(WAIT, monitor.output.next()).await.unwrap();
    let Some(crate::pinned::Item::Monitor(batch, _)) = frame else {
        panic!("expected a MONITOR line");
    };
    let frame = batch.frame(0).unwrap();
    assert!(frame.windows(3).any(|bytes| bytes == b"[4 "));
    assert!(frame.ends_with(b" \"SELECT\" \"4\"\r\n"));

    wire.send(&["WATCH", "key"]).await;
    let Request::Watch { reply, keys, db } = request(&mut requests).await else {
        panic!("expected a watch observation");
    };
    reply
        .send(Ok(vec![Watch {
            db,
            key: keys[0].clone(),
            from: 0,
            seen_ms: 10,
            deadline: -1,
        }]))
        .unwrap();
    assert_eq!(wire.response().await, OK);
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["GET", "key"]).await,
        b"+QUEUED\r\n".as_slice()
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        watch,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected a watched transaction");
    };
    assert_eq!(watch.len(), 1);
    reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
    wire.send(&["WAIT", "0", "0"]).await;
    check(&mut requests, &OK).await;
    let Request::Blocking(crate::api::BlockRequest::Replicas { reply, .. }) =
        request(&mut requests).await
    else {
        panic!("expected a replica count");
    };
    reply.send(Ok(0)).unwrap();
    assert_eq!(wire.response().await, b":0\r\n".as_slice());
    for line in [
        b" \"WATCH\" \"key\"\r\n".as_slice(),
        b" \"MULTI\"\r\n",
        b" \"EXEC\"\r\n",
        b" \"WAIT\" \"0\" \"0\"\r\n",
    ] {
        let item = timeout(WAIT, monitor.output.next()).await.unwrap();
        assert!(matches!(item, Some(crate::pinned::Item::Monitor(batch, _))
            if batch.frame(0).is_some_and(|frame| frame.ends_with(line))));
    }
}

#[tokio::test]
async fn monitor_rechecks_the_acl_generation_after_waiting_for_admission() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["MONITOR"]).await;
    check(&mut requests, &OK).await;
    let Request::Fence { reply, .. } = request(&mut requests).await else {
        panic!("expected a monitor fence");
    };
    acl.changed();
    let mut wait = answer_monitor_fence(reply);
    acl_read(
        &mut requests,
        &["ACL", "GETUSER", "vr:default"],
        &getuser(&["on", "nopass"], "-@all +monitor", "~*"),
    )
    .await;
    assert!(matches!(
        wait.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:default", "MONITOR"],
        &OK,
    )
    .await;
    let Request::Fence { reply, .. } = request(&mut requests).await else {
        panic!("expected a second monitor fence");
    };
    drop(answer_monitor_fence(reply));
    assert_eq!(wire.response().await, OK);
    assert!(acl.subscribers.has_monitors());
}

fn answer_monitor_fence(reply: crate::api::FenceReply) -> oneshot::Receiver<()> {
    let (release, released) = oneshot::channel();
    let fence = Fence {
        _release: release,
        script_sha: None,
        read_generation: 0,
        deadline: Instant::now() + WAIT,
        pin: None,
    };
    assert!(reply.send(Ok(fence)).is_ok());
    released
}

#[tokio::test]
async fn reset_stops_monitoring_before_the_next_command() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["MONITOR"]).await;
    check(&mut requests, &OK).await;
    let Request::Fence { reply, .. } = request(&mut requests).await else {
        panic!("expected a monitor fence");
    };
    drop(answer_monitor_fence(reply));
    assert_eq!(wire.response().await, OK);
    assert!(acl.subscribers.has_monitors());

    wire.send(&["RESET"]).await;
    assert_eq!(wire.response().await, b"+RESET\r\n"[..]);
    assert!(!acl.subscribers.has_monitors());
    wire.sign_in(&mut requests).await;
}

#[tokio::test]
async fn monitor_permissions_follow_successful_identity_changes() {
    for (form, allowed) in [
        ("AUTH", false),
        ("AUTH", true),
        ("HELLO", false),
        ("HELLO", true),
        ("EXEC", false),
        ("EXEC", true),
    ] {
        let acl = Arc::new(auth_backend().await);
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        let _backend = subscribed_among(&acl.subscribers, &mut wire, &mut requests).await;
        wire.send(&["MONITOR"]).await;
        check(&mut requests, &OK).await;
        let Request::Fence { reply, .. } = request(&mut requests).await else {
            panic!("expected a monitor fence");
        };
        drop(answer_monitor_fence(reply));
        assert_eq!(wire.response().await, OK);

        match form {
            "HELLO" => {
                wire.send(&["HELLO", "3", "AUTH", "alice", "right-pw"])
                    .await
            }
            "EXEC" => {
                wire.begin().await;
                // the monitor receives its admitted MULTI after the reply
                assert!(wire.response().await.ends_with(b" \"MULTI\"\r\n"));
                assert_eq!(
                    wire.command(&mut requests, &["AUTH", "alice", "right-pw"])
                        .await,
                    b"+QUEUED\r\n".as_slice(),
                );
                wire.send(&["EXEC"]).await;
                check(&mut requests, &OK).await;
            }
            _ => wire.send(&["AUTH", "alice", "right-pw"]).await,
        }
        let commands = if allowed {
            "-@all +get +monitor"
        } else {
            "-@all +get"
        };
        let alice = getuser(&["on"], commands, "~*");
        for _ in 0..2 {
            sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
        }
        let Request::Fence {
            script: None,
            open: None,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected the subscription owner transfer fence");
        };
        assert_eq!(
            acl.subscribers.users(),
            [Bytes::from_static(b"default")].into()
        );
        drop(answer_monitor_fence(reply));
        let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
            panic!("expected the monitor permission check");
        };
        assert_eq!(
            acl.subscribers.users(),
            [Bytes::from_static(b"alice")].into()
        );
        assert!(!acl.subscribers.has_monitors());
        let verdict = if allowed {
            OK
        } else {
            Bytes::from(denied(
                "User vr:alice has no permissions to run the 'monitor' command",
            ))
        };
        answer_acl_read(
            argv,
            reply,
            &["ACL", "DRYRUN", "vr:alice", "MONITOR"],
            &verdict,
        );
        let reply = wire.response().await;
        match form {
            "HELLO" => assert!(reply.starts_with(b"%")),
            "EXEC" => assert_eq!(reply, b"*1\r\n+OK\r\n".as_slice()),
            _ => assert_eq!(reply, OK),
        }
        if allowed {
            assert_eq!(
                acl.subscribers.monitor_users(),
                [Bytes::from_static(b"alice")].into()
            );
            acl.subscribers
                .monitor_line(0, "test", &["PING".into(), "after-transfer".into()]);
            // the lines of the sign-in are admitted before the transfer
            let lines: &[&[u8]] = match form {
                "HELLO" => &[b" \"HELLO\" \"3\" \"AUTH\" \"(redacted)\" \"(redacted)\"\r\n"],
                "EXEC" => &[
                    b" \"AUTH\" \"(redacted)\" \"(redacted)\"\r\n",
                    b" \"EXEC\"\r\n",
                ],
                _ => &[b" \"AUTH\" \"(redacted)\" \"(redacted)\"\r\n"],
            };
            let after = b" \"PING\" \"after-transfer\"\r\n".as_slice();
            for expected in lines.iter().chain([&after]) {
                let line = wire.response().await;
                assert!(line.ends_with(expected), "{form}: {line:?}");
            }
        } else {
            assert_eq!(
                timeout(WAIT, wire.stream.read(&mut [0]))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        }
    }
}

#[tokio::test]
async fn client_admin_uses_proxy_connection_state() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for args in [
        ["CLIENT", "SETNAME", "session"].as_slice(),
        &["CLIENT", "SETINFO", "LIB-NAME", "client-lib"],
        &["CLIENT", "CAPA", "ignored", "ReDiReCt"],
        &["SELECT", "4"],
    ] {
        assert_eq!(wire.command(&mut requests, args).await, OK);
    }
    let own = wire.command(&mut requests, &["CLIENT", "INFO"]).await;
    let info = std::str::from_utf8(parse_bulk(&own).unwrap()).unwrap();
    for field in [
        "id=1 ",
        " name=session ",
        " capa=r db=4 ",
        " user=default ",
        " lib-name=client-lib ",
        " cmd=client|info ",
    ] {
        assert!(info.contains(field), "{info}");
    }
    assert!(info.ends_with('\n'));
    let list = wire
        .command(
            &mut requests,
            &["CLIENT", "LIST", "TYPE", "normal", "ID", "1"],
        )
        .await;
    let list = parse_bulk(&list).unwrap();
    assert!(list.starts_with(b"id=1 "));
    for (args, expected) in [
        (&["CLIENT", "LIST", "ID", "4242"][..], "$0\r\n\r\n"),
        (&["CLIENT", "LIST", "TYPE", "master"], "$0\r\n\r\n"),
        (
            &["CLIENT", "LIST", "ID", "0"],
            "-ERR client-id should be greater than 0\r\n",
        ),
        (&["CLIENT", "LIST", "ID", "01"], "-ERR syntax error\r\n"),
    ] {
        assert_eq!(wire.command(&mut requests, args).await, expected.as_bytes());
    }
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    let list = wire.command(&mut requests, &["CLIENT", "LIST"]).await;
    assert!(list.starts_with(b"="));
    assert!(list.windows(9).any(|bytes| bytes == b"txt:id=1 "));
}

#[tokio::test]
async fn client_reply_suppresses_only_replies_and_resets() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for args in [
        ["CLIENT", "REPLY", "SKIP"].as_slice(),
        &["CLIENT", "REPLY", "SKIP"],
    ] {
        wire.send(args).await;
    }
    wire.send(&["PING", "skip"]).await;
    check(&mut requests, &OK).await;
    assert_eq!(
        wire.command(&mut requests, &["PING", "visible"]).await,
        b"$7\r\nvisible\r\n".as_slice()
    );
    wire.send(&["CLIENT", "REPLY", "OFF"]).await;
    wire.send(&["PING", "off"]).await;
    check(&mut requests, FENCED).await;
    wire.send(&["CLIENT", "REPLY", "ON"]).await;
    assert_eq!(wire.response().await, OK);
    wire.send(&["PING"]).await;
    check(&mut requests, FENCED).await;
    assert_eq!(wire.response().await, FENCED);
    wire.send(&["CLIENT", "REPLY", "OFF"]).await;
    wire.send(&["RESET"]).await;
    assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
    wire.sign_in(&mut requests).await;
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["CLIENT", "REPLY", "OFF"])
            .await,
        b"-ERR Command 'client|reply' not allowed inside a transaction\r\n".as_slice()
    );
    assert_eq!(
        wire.command(&mut requests, &["EXEC"]).await,
        b"-EXECABORT Transaction discarded because of previous errors.\r\n".as_slice()
    );
    wire.begin().await;
    for args in [
        ["CLIENT", "CAPA", "redirect"].as_slice(),
        &["CLIENT", "LIST"],
    ] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice()
        );
    }
    let exec = wire.command(&mut requests, &["EXEC"]).await;
    let elements = split_array(&exec).unwrap();
    assert_eq!(elements[0], OK);
    let list = parse_bulk(elements[1]).unwrap();
    assert!(
        list.windows(20)
            .any(|bytes| bytes == b"flags=x capa=r db=0 ")
    );

    wire.send(&["CLIENT", "REPLY", "SKIP"]).await;
    wire.send(&["RESET"]).await;
    wire.sign_in(&mut requests).await;
}

#[tokio::test]
async fn failed_exec_registration_closes_before_a_cacheable_reply() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    wire.send(&["CLIENT", "TRACKING", "ON"]).await;
    check(&mut requests, &OK).await;
    let Request::Fence {
        script: None,
        open: Some(crate::pinned::OpenPin {
            resp3: true,
            output,
        }),
        reply,
    } = request(&mut requests).await
    else {
        panic!("expected a RESP3 pin");
    };
    let (_fake, pin) = Fake::start_with_output(&Arc::new(Subscribers::new(0)), output).await;
    assert!(
        reply
            .send(Ok(Fence {
                _release: oneshot::channel().0,
                read_generation: 0,
                script_sha: None,
                deadline: Instant::now() + WAIT,
                pin: Some(pin),
            }))
            .is_ok()
    );
    assert_eq!(wire.response().await, OK);
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["GET", "k"]).await,
        b"+QUEUED\r\n".as_slice()
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        registration: Some(registration),
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the tracked EXEC sidecar");
    };
    registration.fail();
    reply
        .send(Bytes::from_static(b"*1\r\n$1\r\nv\r\n"))
        .unwrap();
    drop(applied);
    assert_eq!(
        timeout(WAIT, wire.stream.read_buf(&mut wire.input))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn a_cacheable_reply_admitted_before_quorum_loss_is_followed_by_a_reset() {
    let acl = Arc::new(Acl::open());
    let all = &acl.subscribers;
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    wire.send(&["CLIENT", "TRACKING", "ON"]).await;
    check(&mut requests, &OK).await;
    let Request::Fence {
        script: None,
        open: Some(open),
        reply,
    } = request(&mut requests).await
    else {
        panic!("expected the tracking pin");
    };
    let (_fake, pin) = Fake::start_with_output(all, open.output).await;
    assert!(
        reply
            .send(Ok(Fence {
                _release: oneshot::channel().0,
                read_generation: all.read_generation(),
                script_sha: None,
                deadline: Instant::now() + WAIT,
                pin: Some(pin),
            }))
            .is_ok()
    );
    assert_eq!(wire.response().await, OK);

    wire.send(&["GET", "some-key"]).await;
    let Request::Fence {
        script: None,
        open: None,
        reply,
    } = request(&mut requests).await
    else {
        panic!("expected an admitted tracked GET");
    };
    let admitted = all.read_generation();
    all.quorum_lost();
    let reset = crate::pinned::full_invalidation(true);
    assert_eq!(wire.response().await, reset);
    assert!(
        reply
            .send(Ok(Fence {
                _release: oneshot::channel().0,
                read_generation: admitted,
                script_sha: None,
                deadline: Instant::now() + WAIT,
                pin: None,
            }))
            .is_ok()
    );
    assert_eq!(wire.response().await, b"$11\r\ncache-value\r\n".as_slice());
    assert_eq!(wire.response().await, reset);
    wire.send(&["PING"]).await;
    check(&mut requests, FENCED).await;
    assert_eq!(wire.response().await, FENCED);

    wire.send(&["GET", "some-key"]).await;
    let Request::Fence {
        script: None,
        open: None,
        reply,
    } = request(&mut requests).await
    else {
        panic!("the existing pin should survive quorum loss");
    };
    assert!(
        reply
            .send(Ok(Fence {
                _release: oneshot::channel().0,
                read_generation: all.read_generation(),
                script_sha: None,
                deadline: Instant::now() + WAIT,
                pin: None,
            }))
            .is_ok()
    );
    assert_eq!(wire.response().await, b"$11\r\ncache-value\r\n".as_slice());
    assert_eq!(
        wire.command(&mut requests, &["PING"]).await,
        b"+PONG\r\n".as_slice()
    );
}

#[tokio::test]
async fn a_guarded_read_uses_the_tracking_pin_inside_its_store_fence() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    wire.send(&["CLIENT", "TRACKING", "ON"]).await;
    check(&mut requests, &OK).await;
    let _pin = open_test_pin(&mut requests, &acl.subscribers).await;
    assert_eq!(wire.response().await, OK);

    wire.send(&["EVAL_RO", "return redis.call('GET', KEYS[1])", "1", "key"])
        .await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:default", "GETDEL", ""],
        &OK,
    )
    .await;
    let Request::Read { argv, reply, .. } = request(&mut requests).await else {
        panic!("expected guarded script preparation through the read gate");
    };
    assert_eq!(argv[0], "EVAL_RO");
    let mut compiled = BytesMut::new();
    encode::bulk(
        &mut compiled,
        b"function(...) return function() return nil end end",
    );
    reply.send(compiled.freeze()).unwrap();

    let Request::Fence {
        open: None,
        script: Some((id, wrapper)),
        reply,
    } = request(&mut requests).await
    else {
        panic!("expected a script fence for the existing pin");
    };
    assert_eq!(id.len(), 64);
    assert!(wrapper.starts_with(valkeyraft_proto::SCRIPT_GUARD.as_bytes()));
    let sha = valkeyraft_proto::script::sha1(&wrapper);
    let (_release, released) = oneshot::channel();
    assert!(
        reply
            .send(Ok(Fence {
                _release,
                read_generation: acl.subscribers.read_generation(),
                script_sha: Some(sha.clone()),
                deadline: Instant::now() + WAIT,
                pin: None,
            }))
            .is_ok()
    );
    assert_eq!(parse_bulk(&wire.response().await), Some(sha.as_ref()));
    assert!(released.await.is_err());
    assert!(requests.try_recv().is_err());
}

/// answers the permission check of a script call for a user with all rights
async fn script_permission(requests: &mut crate::api::Requests) {
    let probe = ["ACL", "DRYRUN", "vr:default", "GETDEL", ""];
    acl_read(requests, &probe, &OK).await;
}

fn frame(encode: impl FnOnce(&mut BytesMut)) -> Bytes {
    let mut out = BytesMut::new();
    encode(&mut out);
    out.freeze()
}

/// B3: a body is prepared once for a node, also when nothing registers it
#[tokio::test]
async fn a_read_only_body_is_prepared_once() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for prepared in [false, true] {
        wire.send(&["EVAL_RO", "return ARGV[1]", "0", "a"]).await;
        script_permission(&mut requests).await;
        let mut next = request(&mut requests).await;
        if !prepared {
            let Request::Read { argv, reply, .. } = next else {
                panic!("expected the preparation");
            };
            assert_eq!(argv[0], "EVAL_RO");
            let function = b"function(...) return function() return ARGV[1] end end";
            reply
                .send(frame(|out| encode::bulk(out, function)))
                .unwrap();
            next = request(&mut requests).await;
        }
        let Request::Read { argv, reply, .. } = next else {
            panic!("expected the guarded read");
        };
        assert_eq!(argv[0], valkeyraft_cmd::script::LOCAL_PREPARED);
        reply.send(frame(|out| encode::bulk(out, b"a"))).unwrap();
        assert_eq!(wire.response().await, b"$1\r\na\r\n".as_slice());
        // the prepared bodies belong to the node, not to the state that RESET drops
        wire.send(&["RESET"]).await;
        assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
        wire.sign_in(&mut requests).await;
    }
}

/// what the registry answers to a lookup of this body alone
fn known(code: &valkeyraft_proto::script::Code) -> Bytes {
    frame(|out| {
        encode::array_header(out, 2);
        encode::array_header(out, 1);
        encode::array_header(out, 2);
        encode::bulk(out, &[b"0", code.id.as_ref()].concat());
        let record = frame(|out| encode::command(out, &code.operation(true)));
        encode::bulk(out, &record);
        out.extend_from_slice(b"$-1\r\n");
    })
}

/// the log has no compaction: a body that is registered puts neither the guard nor its record into
/// an entry again. an eviction before the apply asks for them, once
#[tokio::test]
async fn a_registered_body_is_logged_by_its_identity() {
    use valkeyraft_proto::script as wire_script;

    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let body = "return ARGV[1]";
    let code = valkeyraft_cmd::script::prepared_code(
        body.into(),
        "function(...) return function() return ARGV[1] end end".into(),
    )
    .unwrap();
    let known = known(&code);
    for (args, evicted) in [
        (["SCRIPT", "LOAD", body].as_slice(), false),
        (&["EVAL", body, "0", "a"], false),
        (&["SCRIPT", "LOAD", body], true),
    ] {
        wire.send(args).await;
        script_permission(&mut requests).await;
        for attempt in 0..=usize::from(evicted) {
            if attempt == 1 {
                script_permission(&mut requests).await;
            }
            let Request::Read { reply, .. } = request(&mut requests).await else {
                panic!("expected the registry lookup");
            };
            reply.send(known.clone()).unwrap();
            let Request::Submit {
                commands,
                reply,
                applied,
                retry_eval,
                ..
            } = request(&mut requests).await
            else {
                panic!("expected the ordered call");
            };
            let commands = plain(commands);
            let steps: Vec<_> = commands[0][1..]
                .iter()
                .map(|step| {
                    let parts = split_array(step).unwrap();
                    String::from_utf8_lossy(parse_bulk(parts[2]).unwrap()).into_owned()
                })
                .collect();
            let bytes: usize = commands[0].iter().map(Bytes::len).sum();
            if attempt == 1 {
                assert_eq!(steps, ["guard", "define", "activate"]);
            } else {
                let expected = if args[0] == "EVAL" {
                    "call"
                } else {
                    "activate"
                };
                assert_eq!(steps, [expected]);
                assert!(bytes < 512, "{bytes} bytes for {args:?}");
            }
            if evicted && attempt == 0 {
                retry_eval.unwrap().store(true, Ordering::Relaxed);
            }
            reply.send(frame(|out| encode::bulk(out, b"done"))).unwrap();
            applied.send(Some(1)).unwrap();
        }
        assert_eq!(wire.response().await, b"$4\r\ndone\r\n".as_slice());
    }
    assert_eq!(code.sha, wire_script::sha1(body.as_bytes()));
}

/// valkey interns script inputs before the guard runs, and values that share one hash cost the
/// square of their number: no call, transaction or lookup passes on more than the limit
#[tokio::test]
async fn script_inputs_are_bounded_before_the_backend() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let limit = valkeyraft_proto::script::MAX_INPUTS;
    let refused = format!("-ERR script calls exceed {limit} keys and arguments\r\n");
    let names: Vec<_> = (0..=limit).map(|i| i.to_string()).collect();
    for call in [
        ["EVAL", "return 1", "0"],
        ["EVAL_RO", "return 1", "0"],
        [
            "EVALSHA_RO",
            "e0e1f9fabfc9d4800c877a703b823ac0578ff8db",
            "0",
        ],
    ] {
        let mut args = call.to_vec();
        args.extend(names.iter().map(String::as_str));
        wire.send(&args).await;
        script_permission(&mut requests).await;
        assert_eq!(wire.response().await, refused.as_bytes(), "{call:?}");
    }
    let mut lookup = vec!["SCRIPT", "EXISTS"];
    lookup.extend(names.iter().map(String::as_str));
    wire.send(&lookup).await;
    script_permission(&mut requests).await;
    assert_eq!(wire.response().await, refused.as_bytes());

    // the calls of a transaction count together
    wire.begin().await;
    for half in names.chunks(limit / 2 + 1) {
        let mut args = vec!["EVAL", "return 1", "0"];
        args.extend(half.iter().map(String::as_str));
        wire.send(&args).await;
        script_permission(&mut requests).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    for _ in 0..2 {
        script_permission(&mut requests).await;
    }
    assert_eq!(wire.response().await, refused.as_bytes());
    assert!(requests.try_recv().is_err(), "nothing was proposed");
}

/// an ACL write is the only command of its transaction. with any other command, a second
/// ACL write included, before or after it, EXEC answers one EXECABORT before anything is planned,
/// read or proposed, and the connection leaves the transaction as the same user
#[tokio::test]
async fn an_acl_write_is_alone_in_its_transaction() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let refused = b"-EXECABORT Transaction discarded: an ACL write (SETUSER, DELUSER, SETROLE or DELROLE) must be the only command of its transaction\r\n";
    let queued = b"+QUEUED\r\n".as_slice();
    let del = ["ACL", "DELUSER", "bob", "default"];
    assert_eq!(
        wire.command(&mut requests, &del).await,
        b"-ERR The 'default' user cannot be removed\r\n".as_slice()
    );
    wire.begin().await;
    assert_eq!(wire.command(&mut requests, &del).await, queued);
    assert_eq!(
        wire.command(&mut requests, &["EXEC"]).await,
        b"*1\r\n-ERR The 'default' user cannot be removed\r\n".as_slice()
    );
    assert!(requests.try_recv().is_err(), "nothing proposed");
    for queue in [
        [["GET", "k"].as_slice(), &["ACL", "SETUSER", "u", "on"]].as_slice(),
        &[&["ACL", "DELUSER", "u"], &["SET", "k", "v"]],
        &[&del, &["SET", "k", "v"]],
        &[&["GET", "k"], &del],
        &[&["acl", "setrole", "r", "+get"], &["ACL", "DelRole", "r"]],
        &[&["ACL", "SETUSER", "u", "on"], &["ACL", "DELUSER", "u"]],
        &[&["ACL", "SETUSER", "u", "on"], &["ACL", "GETUSER", "u"]],
        &[&["AUTH", "u", "pw"], &["ACL", "SETUSER", "u", "on"]],
    ] {
        wire.begin().await;
        for args in queue {
            assert_eq!(wire.command(&mut requests, args).await, queued, "{args:?}");
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, refused.as_slice(), "{queue:?}");
        assert!(requests.try_recv().is_err(), "nothing read or proposed");
        assert_eq!(
            wire.command(&mut requests, &["ACL", "WHOAMI"]).await,
            b"$7\r\ndefault\r\n".as_slice()
        );
        assert!(
            wire.command(&mut requests, &["EXEC"])
                .await
                .ends_with(b"without MULTI\r\n")
        );
    }
    // alone it runs as its own transaction entry
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["ACL", "SETUSER", "u", "on"])
            .await,
        queued
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        kind: EntryKind::Txn,
        commands,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the transaction");
    };
    let commands = plain(commands);
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0][1], Bytes::from_static(b"SETUSER"));
    reply.send(Bytes::from_static(b"*1\r\n+OK\r\n")).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b"*1\r\n+OK\r\n".as_slice());
}

async fn request(requests: &mut crate::api::Requests) -> Request {
    timeout(WAIT, requests.recv()).await.unwrap().unwrap()
}

async fn check(requests: &mut crate::api::Requests, status: &[u8]) {
    let (Request::Check(reply) | Request::CheckWrite(reply)) = request(requests).await else {
        panic!("expected readiness check");
    };
    reply.send(Bytes::copy_from_slice(status)).unwrap();
}

/// while the node does not admit data commands (startup replay, fence) no connection can
/// sign in, so HELLO without AUTH, RING INFO, PING and reads get the refusal of data commands. a
/// HELLO its handler refuses gets that error first (valkey checks the version and options before
/// authentication); QUIT and RESET are answered without asking the node
#[tokio::test]
async fn before_readiness_only_quit_and_reset_are_answered() {
    for unavailable in [LOADING, FENCED] {
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, Arc::new(Acl::open())).await;
        for args in [
            ["HELLO", "3", "SETNAME", "c1"].as_slice(),
            &["HELLO"],
            &["RING", "INFO"],
            &["PING"],
            &["GET", "x"],
        ] {
            wire.send(args).await;
            sign_in_read(
                &mut requests,
                &["ACL", "GETUSER", "vr:default"],
                unavailable,
            )
            .await;
            assert_eq!(wire.response().await, unavailable, "{args:?}");
        }
        wire.send(&["HELLO", "4"]).await;
        assert_eq!(
            wire.response().await,
            b"-NOPROTO unsupported protocol version\r\n".as_slice()
        );
        wire.send(&["RESET"]).await;
        assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
        assert!(
            requests.try_recv().is_err(),
            "HELLO 4 and RESET ask nothing"
        );
        wire.send(&["QUIT"]).await;
        assert_eq!(wire.response().await, OK);
        assert_eq!(
            wire.stream.read_u8().await.unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }
}

/// a connection signed in while the node was ready keeps HELLO and RING INFO when the node later
/// stops admitting data commands (backend recovery, fence); PING and reads are refused, RING DEBUG
/// passes the CLUSTERDOWN fence
#[tokio::test]
async fn a_signed_in_session_keeps_hello_and_ring_info_while_unavailable() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.send(&["HELLO", "3", "SETNAME", "test-client"]).await;
    let hello = wire.response().await;
    assert!(hello.starts_with(b"%7\r\n"));
    assert!(hello.windows(5).any(|part| part == b"7.2.4"));
    wire.send(&["RING", "INFO"]).await;
    let Request::Info(reply) = request(&mut requests).await else {
        panic!("expected info");
    };
    reply
        .send(Bytes::from_static(b"$7\r\nready:0\r\n"))
        .unwrap();
    assert_eq!(wire.response().await, b"$7\r\nready:0\r\n".as_slice());
    wire.send(&["PING"]).await;
    check(&mut requests, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    wire.send(&["GET", "x"]).await;
    let Request::Read {
        resp3: true, reply, ..
    } = request(&mut requests).await
    else {
        panic!("expected actor admission for RESP3 read");
    };
    reply.send(Bytes::from_static(LOADING)).unwrap();
    assert_eq!(wire.response().await, LOADING);
    wire.send(&["RING", "DEBUG", "HEAL"]).await;
    check(&mut requests, FENCED).await;
    let Request::Debug(args, reply) = request(&mut requests).await else {
        panic!("expected debug control while fenced");
    };
    assert_eq!(args, [Bytes::from_static(b"HEAL")]);
    reply.send(OK).unwrap();
    assert_eq!(wire.response().await, OK);
    wire.send(&["QUIT"]).await;
    assert_eq!(wire.response().await, OK);
    assert_eq!(
        wire.stream.read_u8().await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

/// C14: RING BACKUP in a transaction is refused at once and leaves it as it was, whatever the node admits.
/// outside it takes a label and no path, and passes the fence as RING DEBUG does
#[tokio::test]
async fn ring_backup_is_refused_in_a_transaction_without_a_mark() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.send(&["MULTI"]).await;
    assert_eq!(wire.response().await, OK);
    wire.send(&["ring", "backup", "a"]).await;
    assert_eq!(
        wire.response().await,
        b"-ERR RING BACKUP is not allowed in a transaction\r\n".as_slice()
    );
    assert!(requests.try_recv().is_err(), "the node was not asked");
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"*0\r\n".as_slice());

    let long = "a".repeat(65);
    for label in ["../a", "a/b", "a.b", "", &long] {
        wire.send(&["RING", "BACKUP", label]).await;
        check(&mut requests, &OK).await;
        let told = wire.response().await;
        assert!(told.starts_with(b"-ERR RING BACKUP requires"), "{label:?}");
    }
    wire.send(&["RING", "BACKUP", "A-z_0"]).await;
    check(&mut requests, FENCED).await;
    let Request::Backup(label, by, reply) = request(&mut requests).await else {
        panic!("expected a backup");
    };
    assert_eq!(label, "A-z_0");
    assert_eq!(
        (by.user.as_str(), by.addr),
        ("default", wire.stream.local_addr().unwrap())
    );
    reply.send(OK).unwrap();
    assert_eq!(wire.response().await, OK);
    wire.send(&["RING", "BACKUP", "a"]).await;
    check(&mut requests, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
}

/// a change of the members is refused in a transaction as RING BACKUP is, and a wrong form as every one of
/// RING is. outside it the node judges the order by itself, so its refusal comes from there alone
#[tokio::test]
async fn the_changes_of_the_members_take_no_part_in_a_transaction() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.begin().await;
    for line in ["ADD 3 a:1", "PROMOTE 3", "REMOVE 3", "ADDR 3 a:1"] {
        let line: Vec<_> = ["RING"].into_iter().chain(line.split(' ')).collect();
        wire.send(&line).await;
        let refused = format!("-ERR RING {} is not allowed in a transaction\r\n", line[1]);
        assert_eq!(wire.response().await, refused);
    }
    assert!(requests.try_recv().is_err(), "the node was not asked");
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"*0\r\n".as_slice());

    for line in ["ADD 3", "PROMOTE x", "REMOVE", "ADDR 3"] {
        let line: Vec<_> = ["RING"].into_iter().chain(line.split(' ')).collect();
        wire.send(&line).await;
        assert_eq!(wire.response().await, b"-ERR syntax error\r\n".as_slice());
    }
    wire.send(&["ring", "members"]).await;
    let Request::Members(reply) = request(&mut requests).await else {
        panic!("expected the members");
    };
    reply.send(Bytes::from_static(b"*0\r\n")).unwrap();
    assert_eq!(wire.response().await, b"*0\r\n".as_slice());
    wire.send(&["RING", "REMOVE", "2"]).await;
    let Request::Change { op, reply } = request(&mut requests).await else {
        panic!("expected a change without another question");
    };
    assert_eq!(op, Op::Remove { id: 2 });
    reply.send(ChangeEnd::Closed(LOADING.into())).unwrap();
    assert_eq!(wire.response().await, LOADING);
}

/// RING ADD asks the address first, and then takes the rights of the user as they are now
#[tokio::test]
async fn a_node_is_added_after_a_good_probe_by_a_user_who_still_may() {
    for case in ["added", "nobody", "revoked"] {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.status.acl.get_or_init(|| acl.clone());
        wire.send(&["RING", "ADD", "3", "a:1"]).await;
        let Request::Probe { reply, .. } = request(&mut requests).await else {
            panic!("expected the probe");
        };
        let nobody = (case == "nobody").then(|| ChangeEnd::Wrong("unreachable", "gone".into()));
        if case == "revoked" {
            acl.changed();
        }
        reply.send(Ok(Box::pin(async { nobody }))).ok().unwrap();
        let answer: &[u8] = match case {
            "nobody" => b"-ERR RING ADD: gone\r\n",
            "revoked" => {
                let default = getuser(&["on", "nopass"], "+get", "~*");
                acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &default).await;
                b"-NOPERM User default has no permissions to run the 'ring' command\r\n"
            }
            _ => {
                let Request::Change { reply, .. } = request(&mut requests).await else {
                    panic!("expected the change");
                };
                let end = ChangeEnd::Done {
                    epoch: 1,
                    start: 9,
                    unheard: Vec::new(),
                    arbiter: None,
                    uncovered: None,
                };
                reply.send(end).unwrap();
                b"+OK epoch 1 start 9\r\n"
            }
        };
        assert_eq!(wire.response().await, answer, "{case}");
        assert!(requests.try_recv().is_err(), "{case}: nothing was ordered");
        let metrics = crate::metrics::text(&wire.status);
        let count = u8::from(case == "nobody");
        let line =
            format!("valkeyraft_member_changes_refused_total{{reason=\"unreachable\"}} {count}\n");
        assert!(metrics.contains(&line), "{case}");
    }
}

#[tokio::test]
async fn transaction_rejects_dirty_queue_and_forwards_original_arguments_in_order() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    assert_eq!(wire.command(&mut requests, &["SELECT", "5"]).await, OK);
    assert_eq!(
        wire.command(&mut requests, &["RING", "MODE", "FULL"]).await,
        OK
    );
    wire.begin().await;
    assert!(
        wire.command(&mut requests, &["SELECT", "6"])
            .await
            .starts_with(b"-ERR SELECT")
    );
    assert!(
        wire.command(&mut requests, &["EXEC"])
            .await
            .starts_with(b"-EXECABORT")
    );
    wire.begin().await;
    wire.send(&["MULTI"]).await;
    assert_eq!(
        wire.response().await,
        b"-ERR MULTI calls can not be nested\r\n".as_slice()
    );
    for args in [
        ["Get", "x"].as_slice(),
        ["SET", "x", "y", "EX", "1"].as_slice(),
    ] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice()
        );
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        db: 5,
        resp3: false,
        kind: EntryKind::Txn,
        mode: Mode::Full,
        commands,
        watch,
        reply,
        applied,
        boundary: None,
        registration: None,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected a full transaction in db 5");
    };
    assert!(watch.is_empty());
    let commands = plain(commands);
    assert_eq!(
        commands[0].iter().map(Bytes::as_ref).collect::<Vec<_>>(),
        [b"Get".as_slice(), b"x"]
    );
    assert_eq!(commands[1][3], b"EX".as_slice());
    assert_eq!(commands[1][4], b"1".as_slice());
    reply
        .send(Bytes::from_static(b"*2\r\n$-1\r\n+OK\r\n"))
        .unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b"*2\r\n$-1\r\n+OK\r\n".as_slice());
}

/// errors valkey reports at queue time make EXEC answer EXECABORT (A15). a backend may also
/// refuse DEBUG there (enable-debug-command), and COMMAND checks its subcommand there: neither
/// may enter a replicated transaction (A5)
#[tokio::test]
async fn queue_time_errors_dirty_the_transaction() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for args in [
        ["SET", "k"].as_slice(),
        ["nosuch", "k"].as_slice(),
        ["DEBUG", "DIGEST"].as_slice(),
        ["debug", "digest-value", "k"].as_slice(),
        ["COMMAND", "bogus"].as_slice(),
        ["COMMAND", "INFO", "get"].as_slice(),
        ["SET", "k", "v", "EX\0", "1"].as_slice(),
        ["COPY", "k", "dest", "DB\0", "5"].as_slice(),
    ] {
        wire.begin().await;
        assert_eq!(
            wire.command(&mut requests, &["SET", "k", "v"]).await,
            b"+QUEUED\r\n".as_slice()
        );
        assert!(
            wire.command(&mut requests, args).await.starts_with(b"-ERR"),
            "{args:?}"
        );
        assert!(
            wire.command(&mut requests, &["EXEC"])
                .await
                .starts_with(b"-EXECABORT"),
            "{args:?}"
        );
        assert!(requests.try_recv().is_err());
    }
}

#[tokio::test]
async fn multi_while_unavailable_keeps_later_commands_in_a_dirty_transaction() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for unavailable in [LOADING, FENCED] {
        wire.send(&["PING"]).await;
        check(&mut requests, unavailable).await;
        assert_eq!(wire.response().await, unavailable);

        wire.send(&["MULTI"]).await;
        wire.send(&["INCR", "missing"]).await;
        wire.send(&["INCR", "would-partially-commit"]).await;
        wire.send(&["EXEC"]).await;

        assert_eq!(wire.response().await, OK);
        check(&mut requests, unavailable).await;
        assert_eq!(wire.response().await, unavailable);
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
        check(&mut requests, &OK).await;
        assert!(wire.response().await.starts_with(b"-EXECABORT"));
        assert!(requests.try_recv().is_err());
    }
}

#[tokio::test]
async fn refused_exec_or_discard_ends_the_transaction_before_the_next_write() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for (cmd, status) in [("EXEC", FENCED), ("DISCARD", LOADING)] {
        wire.begin().await;
        assert_eq!(
            wire.command(&mut requests, &["SET", "old", "value"]).await,
            b"+QUEUED\r\n".as_slice()
        );
        wire.send(&[cmd]).await;
        check(&mut requests, status).await;
        assert_eq!(wire.response().await, status);

        wire.send(&["SET", "new", "value"]).await;
        let Request::Submit {
            kind: EntryKind::Cmd,
            commands,
            reply,
            applied,
            ..
        } = request(&mut requests).await
        else {
            panic!("expected the next write to submit outside the transaction");
        };
        let commands = plain(commands);
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0][1], b"new".as_slice());
        reply.send(OK).unwrap();
        applied.send(None).unwrap();
        assert_eq!(wire.response().await, OK);
    }
}

#[tokio::test]
async fn watch_keeps_first_observations_and_certifies_queued_unwatch() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for (db, from, args, key) in [
        (0, 0, ["WATCH", "a", "a"].as_slice(), "a"),
        (0, 1, ["WATCH", "a", "b"].as_slice(), "b"),
        (1, 2, ["WATCH", "a"].as_slice(), "a"),
    ] {
        if db == 1 {
            assert_eq!(wire.command(&mut requests, &["SELECT", "1"]).await, OK);
        }
        wire.send(args).await;
        let Request::Watch {
            db: selected,
            keys,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected a watch observation");
        };
        assert_eq!(selected, db);
        assert_eq!(keys, [Bytes::copy_from_slice(key.as_bytes())]);
        reply
            .send(Ok(vec![Watch {
                db,
                key: keys[0].clone(),
                from,
                seen_ms: 10,
                deadline: -1,
            }]))
            .unwrap();
        assert_eq!(wire.response().await, OK);
    }
    for cmd in ["EXEC", "DISCARD"] {
        assert!(
            wire.command(&mut requests, &[cmd])
                .await
                .ends_with(b"without MULTI\r\n")
        );
    }
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["UNWATCH"]).await,
        b"+QUEUED\r\n".as_slice()
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        db: 1,
        kind: EntryKind::Txn,
        watch,
        commands,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected watched transaction");
    };
    let read_set: Vec<_> = watch
        .iter()
        .map(|w| (w.db, w.key.as_ref(), w.from))
        .collect();
    assert_eq!(
        read_set,
        [(0, b"a".as_slice(), 0), (0, b"b", 1), (1, b"a", 2)]
    );
    assert_eq!(plain(commands), [vec![Bytes::from_static(b"UNWATCH")]]);
    reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b"*-1\r\n".as_slice());

    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["EXEC"]).await,
        b"*0\r\n".as_slice()
    );
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["WATCH", "c"]).await,
        b"-ERR Command 'watch' not allowed inside a transaction\r\n".as_slice()
    );
    assert!(
        wire.command(&mut requests, &["EXEC"])
            .await
            .starts_with(b"-EXECABORT")
    );
}

#[tokio::test]
async fn rejected_exec_or_discard_with_arguments_ends_the_transaction() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let ok: &[u8] = b"+OK\r\n";
    let forms = [
        (["EXEC", "IFEQ", "x"].as_slice(), ok),
        (["discard", "now"].as_slice(), ok),
        (["Exec", "x"].as_slice(), LOADING),
        (["DISCARD", "x"].as_slice(), FENCED),
    ];
    for (args, status) in forms {
        wire.begin().await;
        assert_eq!(
            wire.command(&mut requests, &["SET", "old", "value"]).await,
            b"+QUEUED\r\n".as_slice()
        );
        wire.send(args).await;
        check(&mut requests, status).await;
        let reply = wire.response().await;
        if status == ok {
            let reason = reply
                .strip_prefix(b"-EXECABORT Transaction discarded: ".as_slice())
                .unwrap_or_else(|| panic!("{reply:?}"));
            assert!(!reason.starts_with(b"ERR "), "{reply:?}");
        } else {
            assert_eq!(reply, status);
        }

        // the transaction is over: the next write is submitted on its own
        wire.send(&["SET", "new", "value"]).await;
        let Request::Submit {
            kind: EntryKind::Cmd,
            commands,
            reply,
            applied,
            ..
        } = request(&mut requests).await
        else {
            panic!("expected the next write to submit outside the transaction");
        };
        let commands = plain(commands);
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0][1], b"new".as_slice());
        reply.send(OK).unwrap();
        applied.send(None).unwrap();
        assert_eq!(wire.response().await, OK);
    }
    // outside a transaction the rejection stays an ordinary error
    assert!(
        wire.command(&mut requests, &["EXEC", "x"])
            .await
            .starts_with(b"-ERR EXEC with arguments")
    );
}

#[tokio::test]
async fn accept_retries_after_descriptor_pressure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let accepted = Cell::new(Some(listener.accept().await.unwrap()));
    let calls = Cell::new(0);
    tokio::time::pause();
    let started = Instant::now();
    let (_, accepted_peer) = timeout(
        WAIT,
        accept_client(|| async {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                return Err(io::Error::from(rustix::io::Errno::MFILE));
            }
            Ok(accepted.take().unwrap())
        }),
    )
    .await
    .unwrap();
    assert_eq!(calls.get(), 2);
    assert_eq!(accepted_peer, peer.local_addr().unwrap());
    assert!(started.elapsed() >= ACCEPT_RETRY_DELAY);
}

#[tokio::test]
async fn pipelined_reads_wait_for_apply_after_an_early_reply() {
    let (mut wire, mut requests) = Wire::start(Mode::Async).await;
    for completes in [true, false] {
        // in one write: a GET that the node did not read yet would turn its close into a reset
        let mut pipeline = BytesMut::new();
        encode::command(&mut pipeline, &["SET", "x", "y"]);
        encode::command(&mut pipeline, &["GET", "x"]);
        wire.stream.write_all(&pipeline).await.unwrap();
        let Request::Submit {
            kind: EntryKind::Cmd,
            mode: Mode::Async,
            reply,
            applied,
            ..
        } = request(&mut requests).await
        else {
            panic!("expected async submit");
        };
        reply.send(OK).unwrap();
        assert_eq!(wire.response().await, OK);
        assert!(
            timeout(Duration::from_millis(20), requests.recv())
                .await
                .is_err()
        );
        if completes {
            applied.send(None).unwrap();
            let Request::Read { reply, .. } = request(&mut requests).await else {
                panic!("expected read after apply");
            };
            reply.send(Bytes::from_static(b"$1\r\ny\r\n")).unwrap();
            assert_eq!(wire.response().await, b"$1\r\ny\r\n".as_slice());
        } else {
            drop(applied);
            assert_eq!(
                timeout(WAIT, wire.stream.read_u8())
                    .await
                    .unwrap()
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::UnexpectedEof
            );
            assert!(requests.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn malformed_inputs_cannot_inject_reply_delimiters() {
    let (mut wire, _requests) = Wire::start(Mode::Quorum).await;
    wire.stream.write_all(b"*1\r\n\n").await.unwrap();
    assert_eq!(
        wire.response().await,
        b"-ERR Protocol error: expected '$', got ' '\r\n".as_slice()
    );
    assert_eq!(
        wire.stream.read_u8().await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[tokio::test]
async fn ring_sync_uses_a_quorum_barrier_on_an_async_connection() {
    let (mut wire, mut requests) = Wire::start(Mode::Async).await;
    wire.send(&["RING", "SYNC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        kind: EntryKind::Barrier,
        mode: Mode::Quorum,
        commands,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected quorum barrier");
    };
    assert!(commands.is_empty());
    reply.send(OK).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, OK);
    assert_eq!(
        wire.command(&mut requests, &["RING", "MODE"]).await,
        b"$5\r\nasync\r\n".as_slice()
    );
}

mod blocking {
    use super::*;
    use valkeyraft_cmd::KeyType;

    use crate::api::{AGAIN, BlockRequest, FirstRead, Grant, Keys, NOT_PROPOSED, ReadBatch, Reply};
    use crate::client::blocking::{FEW_BYTES, FEW_STREAMS, FIRST_TRY, PORTION, PORTION_BYTES};
    use crate::client::input::FREE;

    const ELEMENT: &[u8] = b"*2\r\n$1\r\nk\r\n$1\r\nv\r\n";
    const WRONGTYPE: &[u8] =
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    async fn blocking(requests: &mut crate::api::Requests) -> BlockRequest {
        match request(requests).await {
            Request::Blocking(b) => b,
            _ => panic!("expected a blocking request"),
        }
    }

    /// a registration without an arrival read: its keys and the grant sender
    async fn registration(
        requests: &mut crate::api::Requests,
    ) -> (Vec<Bytes>, mpsc::UnboundedSender<Grant>) {
        let BlockRequest::Register {
            keys,
            key_type,
            grant,
            first_read: None,
            ..
        } = blocking(requests).await
        else {
            panic!("expected a registration");
        };
        assert_ne!(key_type, KeyType::Stream);
        (keys, grant)
    }

    /// arrival of a pop of k: admission, its registration and the grant of its first turn
    async fn registered(
        wire: &mut Wire,
        requests: &mut crate::api::Requests,
        args: &[&str],
    ) -> mpsc::UnboundedSender<Grant> {
        wire.send(args).await;
        check(requests, &OK).await;
        let (keys, grant) = registration(requests).await;
        assert_eq!(keys, bytes(&["k"]));
        grant.send(freed(&["k"])).ok().unwrap();
        grant
    }

    /// the first turn of a pop that owns keys
    fn freed(keys: &[&str]) -> Grant {
        Grant {
            freed: Keys::Of(bytes(keys).into_iter().collect()),
            written: Keys::All,
        }
    }

    /// a turn after writes to keys
    fn written(keys: &[&str]) -> Grant {
        Grant {
            freed: Keys::default(),
            written: Keys::Of(bytes(keys).into_iter().collect()),
        }
    }

    /// the reads of a turn, held
    async fn held_reads(requests: &mut crate::api::Requests, want: &[&[&str]]) -> ReadBatch {
        let BlockRequest::Reads { batch, .. } = blocking(requests).await else {
            panic!("expected the reads of a turn");
        };
        let got: Vec<_> = batch.reads.iter().map(|(_, argv)| argv.clone()).collect();
        assert_eq!(got, want.iter().map(|a| bytes(a)).collect::<Vec<_>>());
        batch
    }

    async fn reads(requests: &mut crate::api::Requests, want: &[&[&str]], frames: &[&[u8]]) {
        let batch = held_reads(requests, want).await;
        let frames = frames.iter().map(|f| Bytes::copy_from_slice(f)).collect();
        batch.reply.send(Ok(frames)).unwrap();
    }

    /// the types of these keys, as a turn of a pop reads them
    async fn types(requests: &mut crate::api::Requests, keys: &[(&str, &str)]) {
        let want: Vec<[&str; 2]> = keys.iter().map(|(key, _)| ["TYPE", key]).collect();
        let want: Vec<&[&str]> = want.iter().map(|argv| &argv[..]).collect();
        let frames: Vec<String> = keys.iter().map(|(_, t)| format!("+{t}\r\n")).collect();
        let frames: Vec<&[u8]> = frames.iter().map(|f| f.as_bytes()).collect();
        reads(requests, &want, &frames).await;
    }

    /// a read outside blocking commands
    async fn read(requests: &mut crate::api::Requests, want: &[&str], answer: &[u8]) {
        let Request::Read { argv, reply, .. } = request(requests).await else {
            panic!("expected a read");
        };
        assert_eq!(argv, bytes(want));
        reply.send(Bytes::copy_from_slice(answer)).unwrap();
    }

    async fn pop(requests: &mut crate::api::Requests) -> (Reply, crate::api::Applied) {
        let BlockRequest::Pop {
            command: Command::Checked(Ok(pop)),
            start,
            reply,
            applied,
            ..
        } = blocking(requests).await
        else {
            panic!("expected a pop");
        };
        let argv = &pop.cmds[0];
        assert_eq!(argv[0], b"BLPOP".as_slice());
        assert_eq!(argv.last().unwrap(), b"0".as_slice());
        start.send(()).unwrap();
        (reply, applied)
    }

    async fn ended(requests: &mut crate::api::Requests, removed: bool) {
        match blocking(requests).await {
            BlockRequest::Remove(_) if removed => {}
            BlockRequest::EndTurn(_) if !removed => {}
            _ => panic!("expected the end of the turn (removed: {removed})"),
        }
    }

    #[tokio::test]
    async fn arguments_and_admission_are_checked_on_arrival() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        assert_eq!(
            wire.command(&mut requests, &["BLPOP", "k", "-1"]).await,
            b"-ERR timeout is negative\r\n".as_slice()
        );
        assert_eq!(
            wire.command(&mut requests, &["BLMOVE", "a", "b", "up", "left", "0"])
                .await,
            b"-ERR syntax error\r\n".as_slice()
        );
        wire.send(&["BLPOP", "k", "0"]).await;
        check(&mut requests, LOADING).await;
        assert_eq!(wire.response().await, LOADING);
    }

    #[tokio::test]
    async fn a_held_admission_expires_before_any_pop_is_registered() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            wire.send(&["BLPOP", "k", "0.08"]).await;
            let Request::CheckWrite(held) = request(&mut requests).await else {
                panic!("expected admission");
            };
            expires(FIRST_TRY, &mut requests).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
            assert!(held.is_closed());
            assert!(requests.try_recv().is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn a_held_acl_check_never_registers_a_blocking_command() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl).await;
        with_a_stopped_clock(async {
            wire.send(&["BLPOP", "k", "0.1"]).await;
            sign_in_read(
                &mut requests,
                &["ACL", "GETUSER", "vr:default"],
                &getuser(&["on", "nopass"], "+get", "~k"),
            )
            .await;
            let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
                panic!("expected authorization");
            };
            assert_eq!(
                argv,
                bytes(&["ACL", "DRYRUN", "vr:default", "BLPOP", "k", "0.1"])
            );
            expires(FIRST_TRY, &mut requests).await;
            assert_eq!(wire.response().await, LOADING);
            assert!(reply.is_closed());
            assert!(requests.try_recv().is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn deleting_a_user_closes_its_blocked_connection() {
        let acl = Arc::new(auth_backend().await);
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        let bob = getuser(&["on"], "+@all", "~*");
        wire.send(&["AUTH", "bob", "right-pw"]).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        assert_eq!(wire.response().await, OK);

        wire.send(&["BLPOP", "k", "0"]).await;
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        check(&mut requests, &OK).await;
        let (_, grant) = registration(&mut requests).await;
        grant.send(freed(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        acl.deleted(bytes(&["bob"]));
        acl.changed();
        ended(&mut requests, true).await;
        assert_eq!(
            timeout(WAIT, wire.stream.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    /// a base file of a peer ends each session (decisions C12). one that waits in a pop ends at once, and one whose
    /// pop the node has proposed gets its outcome first
    #[tokio::test]
    async fn a_waiting_pop_ends_with_its_life_and_a_proposed_one_is_told() {
        for proposed in [false, true] {
            let acl = Arc::new(Acl::open());
            let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
            wire.sign_in(&mut requests).await;
            let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
            let found = if proposed { "list" } else { "none" };
            types(&mut requests, &[("k", found)]).await;
            if proposed {
                let (reply, _applied) = pop(&mut requests).await;
                acl.sessions_end();
                reply.send(crate::node::REPLY_LOST).unwrap();
                assert_eq!(wire.response().await, crate::node::REPLY_LOST);
            } else {
                ended(&mut requests, false).await;
                acl.sessions_end();
            }
            ended(&mut requests, true).await;
            wire.ended().await;
        }
    }

    /// A12, 6.6: a node that was removed or whose log has ended serves nobody again, so a wait without a timeout ends at
    /// its next read, its pop or its permission check. every other refusal can pass
    #[tokio::test]
    async fn a_wait_ends_with_the_service_of_its_node() {
        for end in [crate::api::ENDED, crate::api::REMOVED] {
            for at in ["read", "pop", "rights"] {
                let acl = Arc::new(Acl::open());
                let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
                wire.sign_in(&mut requests).await;
                let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
                held_reads(&mut requests, &[&["TYPE", "k"]])
                    .await
                    .reply
                    .send(Err(FENCED.into()))
                    .unwrap();
                match at {
                    "read" => {
                        let batch = held_reads(&mut requests, &[&["TYPE", "k"]]).await;
                        batch.reply.send(Err(end.into())).unwrap();
                    }
                    "pop" => {
                        types(&mut requests, &[("k", "list")]).await;
                        let (reply, _applied) = pop(&mut requests).await;
                        reply.send(end.into()).unwrap();
                    }
                    _ => {
                        types(&mut requests, &[("k", "none")]).await;
                        ended(&mut requests, false).await;
                        acl.changed();
                        grant.send(written(&["k"])).ok().unwrap();
                        types(&mut requests, &[("k", "list")]).await;
                        acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], end).await;
                    }
                }
                ended(&mut requests, true).await;
                assert_eq!(wire.response().await, end, "{at}");
            }
        }
    }

    /// the end reaches a wait in each of its steps, also while the node or the store keeps the answer of that step. only
    /// a pop that the node has proposed gets its outcome. a stop, which is no end here, closes the connection
    #[tokio::test]
    async fn the_end_of_the_service_cuts_each_step_of_a_wait() {
        const STEPS: [&str; 10] = [
            "admission",
            "first read",
            "parked",
            "read",
            "rights",
            "queued pop",
            "proposed pop",
            "count",
            "between counts",
            "last count",
        ];
        for end in [Some(crate::api::ENDED), Some(crate::api::REMOVED), None] {
            for at in STEPS {
                let acl = Arc::new(Acl::open());
                let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
                wire.sign_in(&mut requests).await;
                let mut held: Vec<Box<dyn std::any::Any>> = Vec::new();
                let mut proposed = None;
                match at {
                    "admission" => {
                        wire.send(&["BLMOVE", "a", "b", "left", "left", "0"]).await;
                        held.push(Box::new(request(&mut requests).await));
                    }
                    "first read" => {
                        wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "0"])
                            .await;
                        let BlockRequest::Register {
                            first_read: Some(FirstRead { admission, batch }),
                            grant,
                            ..
                        } = blocking(&mut requests).await
                        else {
                            panic!("expected the registration of a reader");
                        };
                        admission.send(OK).unwrap();
                        held.push(Box::new((batch, grant)));
                    }
                    "count" | "between counts" | "last count" => {
                        let limit = if at == "last count" { "300" } else { "0" };
                        wire.send(&["WAIT", "2", limit]).await;
                        check(&mut requests, &OK).await;
                        let poll = blocking(&mut requests).await;
                        if at == "count" {
                            held.push(Box::new(poll));
                        } else if let BlockRequest::Replicas { reply, .. } = poll {
                            reply.send(Ok(1)).unwrap();
                        }
                    }
                    _ => {
                        let grant =
                            registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
                        let found = if at.ends_with("pop") { "list" } else { "none" };
                        if at != "read" {
                            types(&mut requests, &[("k", found)]).await;
                        }
                        match at {
                            "read" => {
                                let batch = held_reads(&mut requests, &[&["TYPE", "k"]]).await;
                                held.push(Box::new(batch));
                            }
                            "queued pop" => held.push(Box::new(blocking(&mut requests).await)),
                            "proposed pop" => proposed = Some(pop(&mut requests).await),
                            _ => ended(&mut requests, false).await,
                        }
                        if at == "rights" {
                            acl.changed();
                            grant.send(written(&["k"])).ok().unwrap();
                            types(&mut requests, &[("k", "list")]).await;
                            held.push(Box::new(request(&mut requests).await));
                        }
                        held.push(Box::new(grant));
                    }
                }
                match end {
                    Some(end) => acl.serves_no_more(end),
                    None => wire.status.drain.set(State::Closing),
                }
                let mut answer = end;
                if let Some((reply, _applied)) = proposed {
                    let early = timeout(Duration::from_millis(50), wire.frame()).await;
                    assert!(early.is_err(), "its outcome is open");
                    reply.send(Bytes::from_static(ELEMENT)).unwrap();
                    answer = Some(ELEMENT);
                }
                if let Some(answer) = answer {
                    assert_eq!(wire.response().await, answer, "{at}");
                }
                if end.is_none() {
                    wire.ended().await;
                }
            }
        }
    }

    /// no message comes any more to one that listens, and it learns that by the end of its connection. a store turn that
    /// began before the end can bring its pin, its monitor or its tracking after it. a stop ends it too, and the loss of
    /// the quorum does not
    #[tokio::test]
    async fn a_listener_ends_with_the_service_of_its_node() {
        for (ends_first, stops) in [(false, false), (true, false), (false, true)] {
            for listens in [
                "SUBSCRIBE c",
                "PSUBSCRIBE c",
                "MONITOR",
                "CLIENT TRACKING ON",
            ] {
                let acl = Arc::new(Acl::open());
                let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
                wire.sign_in(&mut requests).await;
                wire.send(&["HELLO", "3"]).await;
                wire.response().await;
                wire.send(&listens.split(' ').collect::<Vec<_>>()).await;
                if !listens.contains("SUBSCRIBE") {
                    check(&mut requests, &OK).await;
                }
                let status = wire.status.clone();
                let ends = || match stops {
                    true => status.drain.set(State::Closing),
                    false => acl.serves_no_more(crate::api::ENDED),
                };
                let mut _fake = None;
                if listens == "MONITOR" {
                    let Request::Fence { reply, .. } = request(&mut requests).await else {
                        panic!("expected a monitor fence");
                    };
                    if ends_first {
                        ends();
                    }
                    drop(answer_monitor_fence(reply));
                } else {
                    if ends_first {
                        ends();
                    }
                    _fake = Some(open_test_pin(&mut requests, &acl.subscribers).await);
                }
                let answer = wire.response().await;
                assert!(!answer.starts_with(b"-"), "{listens}: {answer:?}");
                if !ends_first {
                    // tracking alone hears of it, by a reset
                    if listens != "CLIENT TRACKING ON" {
                        acl.subscribers.quorum_lost();
                        let hears = timeout(Duration::from_millis(50), wire.frame()).await;
                        assert!(hears.is_err(), "{listens}: {hears:?}");
                    }
                    ends();
                }
                wire.ended().await;
            }
        }
    }

    #[tokio::test]
    async fn a_held_replica_poll_expires_with_the_last_observed_count() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            wire.send(&["WAIT", "2", "100"]).await;
            check(&mut requests, &OK).await;
            let BlockRequest::Replicas { reply, .. } = blocking(&mut requests).await else {
                panic!("expected replica count");
            };
            reply.send(Ok(1)).unwrap();
            // the pause between two looks
            pass(Duration::from_millis(10)).await;
            let BlockRequest::Replicas { reply: held, .. } = blocking(&mut requests).await else {
                panic!("expected another replica count");
            };
            expires(Duration::from_millis(89), &mut requests).await;
            assert_eq!(wire.response().await, b":1\r\n".as_slice());
            assert!(held.is_closed());
        })
        .await;
    }

    /// invariant 5: nil at the deadline while nothing is proposed, from the receipt of the command
    #[tokio::test]
    async fn the_timeout_answers_nil_while_no_pop_is_in_flight() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.3"]).await;
            types(&mut requests, &[("k", "none")]).await;
            ended(&mut requests, false).await;
            expires(Duration::from_millis(300), &mut requests).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
            // RESP3
            wire.send(&["HELLO", "3"]).await;
            wire.response().await;
            let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.1"]).await;
            types(&mut requests, &[("k", "none")]).await;
            ended(&mut requests, false).await;
            expires(Duration::from_millis(100), &mut requests).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"_\r\n".as_slice());
        })
        .await;
    }

    /// invariant 5: a pop proposed before the deadline is answered with its element after it
    #[tokio::test]
    async fn a_pop_in_flight_outlives_the_deadline() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.2"]).await;
            types(&mut requests, &[("k", "list")]).await;
            let (reply, applied) = pop(&mut requests).await;
            pass(Duration::from_millis(400)).await;
            applied.send(Some(7)).unwrap();
            reply.send(Bytes::from_static(ELEMENT)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, ELEMENT);
        })
        .await;
        // the pop was the connection's last write
        wire.send(&["WAIT", "0", "0"]).await;
        check(&mut requests, &OK).await;
        let BlockRequest::Replicas { since, reply } = blocking(&mut requests).await else {
            panic!("expected a replica count");
        };
        assert_eq!(since, Some(7));
        reply.send(Ok(2)).unwrap();
        assert_eq!(wire.response().await, b":2\r\n".as_slice());
    }

    /// a subscribed RESP3 client gets its messages while its command waits, and the reply after those
    /// the backend sent before it, as any reply (B4)
    #[tokio::test]
    async fn a_waiting_subscriber_gets_its_messages_before_the_reply() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let fake = subscribed(&mut wire, &mut requests).await;
        let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        fake.send(message(3));
        assert_eq!(wire.response().await, message(3));
        grant.send(written(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "list")]).await;
        let (reply, applied) = pop(&mut requests).await;
        fake.send(message(4));
        applied.send(Some(1)).unwrap();
        reply.send(Bytes::from_static(ELEMENT)).unwrap();
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, message(4));
        assert_eq!(wire.response().await, ELEMENT);
    }

    /// a subscriber learns of the loss of its pinned connection by the close of its own: a parked wait
    /// ends with it and frees its keys, a proposed pop delivers its element first
    #[tokio::test]
    async fn a_waiting_subscriber_is_closed_with_its_pinned_connection() {
        for (proposed, recovery) in [(false, false), (false, true), (true, false), (true, true)] {
            let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
            let all = Arc::new(Subscribers::new(0));
            let fake = subscribed_among(&all, &mut wire, &mut requests).await;
            // a node that recovers its backend, or begins to wait for its log, closes them all
            let end = || match recovery {
                true => all.close_all(),
                false => drop(fake),
            };
            let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
            if proposed {
                types(&mut requests, &[("k", "list")]).await;
                let (reply, applied) = pop(&mut requests).await;
                end();
                sleep(Duration::from_millis(50)).await;
                applied.send(Some(1)).unwrap();
                reply.send(Bytes::from_static(ELEMENT)).unwrap();
                assert_eq!(wire.response().await, ELEMENT);
            } else {
                types(&mut requests, &[("k", "none")]).await;
                ended(&mut requests, false).await;
                end();
            }
            ended(&mut requests, true).await;
            let end = timeout(WAIT, wire.stream.read(&mut [0])).await.unwrap();
            assert_eq!(end.unwrap(), 0);
        }
    }

    struct RedirectPair {
        origin: Wire,
        target: Wire,
        acl: Arc<Acl>,
        sink: Arc<RedirectSink>,
        backends: [Fake; 2],
    }

    async fn redirect_pair() -> (RedirectPair, crate::api::Requests) {
        let acl = Arc::new(Acl::open());
        let (mut origin, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        origin.sign_in(&mut requests).await;
        let mut target = origin.another(&mut requests).await;
        let id = target.command(&mut requests, &["CLIENT", "ID"]).await;
        let id = valkeyraft_resp::parse_int(&id).unwrap().to_string();
        origin
            .send(&["CLIENT", "TRACKING", "ON", "REDIRECT", &id])
            .await;
        check(&mut requests, &OK).await;
        let Request::Redirect {
            target: output,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected a redirect recipient");
        };
        let (backend, sink) = Fake::redirect(acl.subscribers.clone(), output).await;
        assert!(reply.send(Ok(sink.clone())).is_ok());
        let pin = open_test_pin(&mut requests, &acl.subscribers).await;
        assert_eq!(origin.response().await, OK);
        (
            RedirectPair {
                origin,
                target,
                acl,
                sink,
                backends: [pin, backend],
            },
            requests,
        )
    }

    #[tokio::test]
    async fn parked_pop_releases_its_key_when_the_redirect_ends() {
        let (mut pair, mut requests) = redirect_pair().await;
        let _grant = registered(&mut pair.origin, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        drop(pair.target);
        ended(&mut requests, true).await;
        pair.origin.ended().await;
    }

    #[tokio::test]
    async fn proposed_pop_replies_before_the_redirect_close() {
        let (mut pair, mut requests) = redirect_pair().await;
        let _grant = registered(&mut pair.origin, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "list")]).await;
        let (reply, applied) = pop(&mut requests).await;
        let mut closed = pair.sink.closed();
        drop(pair.target);
        assert!(timeout(WAIT, closed.changed()).await.unwrap().is_err());
        applied.send(Some(1)).unwrap();
        reply.send(Bytes::from_static(ELEMENT)).unwrap();
        assert_eq!(pair.origin.response().await, ELEMENT);
        pair.origin.ended().await;
    }

    /// decisions B4: every write in hand gets its reply. the command behind it does not run
    #[tokio::test]
    async fn a_write_in_hand_is_answered_before_the_redirect_close() {
        let (mut pair, mut requests) = redirect_pair().await;
        for value in ["1", "2"] {
            pair.origin.send(&["SET", "k", value]).await;
        }
        let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
            panic!("expected a write");
        };
        let mut closed = pair.sink.closed();
        drop(pair.target);
        assert!(timeout(WAIT, closed.changed()).await.unwrap().is_err());
        applied.send(Some(1)).unwrap();
        reply.send(OK).unwrap();
        assert_eq!(pair.origin.response().await, OK);
        pair.origin.ended().await;
        assert!(requests.try_recv().is_err());
    }

    /// what a read in hand brings after the reset of the lost route is not kept: another reset follows it
    #[tokio::test]
    async fn a_read_in_hand_at_the_loss_of_its_redirect_is_followed_by_a_reset() {
        let (mut pair, mut requests) = redirect_pair().await;
        pair.target.send(&["HELLO", "3"]).await;
        assert!(pair.target.response().await.starts_with(b"%"));
        pair.origin.send(&["GET", "some-key"]).await;
        let Request::Fence { reply, .. } = request(&mut requests).await else {
            panic!("expected a tracked read");
        };
        let mut closed = pair.sink.closed();
        pair.backends[1].send(Bytes::from_static(b"no frame\r\n"));
        assert!(timeout(WAIT, closed.changed()).await.unwrap().is_err());
        let reset = crate::pinned::full_invalidation(true);
        assert_eq!(pair.target.response().await, reset);
        let fence = Fence {
            _release: oneshot::channel().0,
            read_generation: pair.acl.subscribers.read_generation(),
            script_sha: None,
            deadline: Instant::now() + WAIT,
            pin: None,
        };
        assert!(reply.send(Ok(fence)).is_ok());
        let value = b"$11\r\ncache-value\r\n".as_slice();
        assert_eq!(pair.origin.response().await, value);
        pair.origin.ended().await;
        assert_eq!(pair.target.response().await, reset);
        assert_eq!(
            pair.target.command(&mut requests, &["PING"]).await,
            b"+PONG\r\n".as_slice()
        );
    }

    #[tokio::test]
    async fn parked_pop_ends_with_the_bare_redirect_target_output() {
        let (mut pair, mut requests) = redirect_pair().await;
        let _grant = registered(&mut pair.target, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        pair.acl.subscribers.close_all();
        ended(&mut requests, true).await;
        pair.target.ended().await;
    }

    #[tokio::test]
    async fn parked_pop_ends_with_the_monitor_output() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.send(&["MONITOR"]).await;
        check(&mut requests, &OK).await;
        let Request::Fence { reply, .. } = request(&mut requests).await else {
            panic!("expected a monitor fence");
        };
        drop(answer_monitor_fence(reply));
        assert_eq!(wire.response().await, OK);
        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        acl.subscribers.revoke_monitors(&["default".into()].into());
        ended(&mut requests, true).await;
        wire.ended().await;
    }

    /// a client to which its messages cannot be written any more is gone, and its key is free, even
    /// while its pop is in flight: the socket is not read then
    #[tokio::test]
    async fn a_lost_subscriber_frees_its_key_during_a_pop() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let fake = subscribed(&mut wire, &mut requests).await;
        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "list")]).await;
        let (reply, _applied) = pop(&mut requests).await;
        drop(std::mem::replace(&mut wire.stream, loopback().await.1));
        let messages = async {
            loop {
                fake.send(message(3));
                sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            () = messages => unreachable!(),
            () = ended(&mut requests, true) => {}
        }
        assert!(reply.is_closed(), "nobody waits for the element");
    }

    /// the subscribed state of RESP2 refuses a blocking command as any other, after the same checks
    #[tokio::test]
    async fn a_subscribed_resp2_client_cannot_wait() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        wire.send(&["SUBSCRIBE", "c"]).await;
        let Request::Fence {
            open:
                Some(crate::pinned::OpenPin {
                    resp3: false,
                    output,
                }),
            script: None,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected a fence that opens a RESP2 connection");
        };
        let (_fake, pin) =
            Fake::start_with_protocol(&Arc::new(Subscribers::new(0)), output, false).await;
        let fence = Fence {
            _release: oneshot::channel().0,
            read_generation: 0,
            deadline: Instant::now() + WAIT,
            pin: Some(pin),
            script_sha: None,
        };
        assert!(reply.send(Ok(fence)).is_ok());
        let confirmed = wire.response().await;
        assert_eq!((confirmed[0], &confirmed[1..]), (b'*', &CONFIRMED[1..]));
        for command in [
            ["BLPOP", "k", "0"].as_slice(),
            &["XREAD", "BLOCK", "0", "STREAMS", "s", "$"],
            &["WAIT", "1", "0"],
        ] {
            let refused = wire.command(&mut requests, command).await;
            let text = format!("-ERR Can't execute '{}'", command[0].to_lowercase());
            assert!(refused.starts_with(text.as_bytes()), "{refused:?}");
        }
    }

    /// an option word with a NUL is refused on arrival, and in MULTI when it is queued
    #[tokio::test]
    async fn an_option_word_with_a_nul_never_waits() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        for command in [
            ["BLMOVE", "a", "b", "LEFT\0", "RIGHT", "0"].as_slice(),
            &["BLMPOP", "0", "1", "a", "LEFT", "COUNT\0", "1"],
            &["XREAD", "BLOCK", "0", "STREAMS", "s", "$\0"],
        ] {
            let refused = wire.command(&mut requests, command).await;
            assert_eq!(refused, b"-ERR syntax error\r\n".as_slice(), "{command:?}");
            wire.begin().await;
            let refused = wire.command(&mut requests, command).await;
            assert_eq!(refused, b"-ERR syntax error\r\n".as_slice(), "{command:?}");
            let exec = wire.command(&mut requests, &["EXEC"]).await;
            assert!(exec.starts_with(b"-EXECABORT"), "{command:?}: {exec:?}");
        }
    }

    /// an empty apply waits again before the deadline and answers nil after it
    #[tokio::test]
    async fn an_empty_apply_waits_again_until_the_deadline() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.4"]).await;
            types(&mut requests, &[("k", "list")]).await;
            let (reply, applied) = pop(&mut requests).await;
            applied.send(Some(1)).unwrap();
            reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
            ended(&mut requests, false).await;
            grant.send(written(&["k"])).ok().unwrap();
            types(&mut requests, &[("k", "list")]).await;
            let (reply, applied) = pop(&mut requests).await;
            pass(Duration::from_millis(500)).await;
            drop(applied);
            reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
            ended(&mut requests, false).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
        })
        .await;
    }

    #[tokio::test]
    async fn a_tracked_pop_consumes_an_empty_attempts_mark_before_retry() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        wire.send(&["HELLO", "3"]).await;
        assert!(wire.response().await.starts_with(b"%"));
        wire.send(&["CLIENT", "TRACKING", "ON"]).await;
        check(&mut requests, &OK).await;
        let fake = open_test_pin(&mut requests, &Arc::new(Subscribers::new(0))).await;
        assert_eq!(wire.response().await, OK);

        let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        let invalidate = Bytes::from_static(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n");
        for (at, answer) in [b"_\r\n".as_slice(), ELEMENT].into_iter().enumerate() {
            types(&mut requests, &[("k", "list")]).await;
            let BlockRequest::Pop {
                boundary: Some(boundary),
                start,
                reply,
                applied,
                ..
            } = blocking(&mut requests).await
            else {
                panic!("expected a pop with its tracking mark");
            };
            start.send(()).unwrap();
            assert!(boundary.claim());
            let mut mark = BytesMut::from(&b">3\r\n$8\r\nsmessage\r\n"[..]);
            encode::bulk(&mut mark, &boundary.mark.channel);
            encode::bulk(&mut mark, &boundary.mark.message);
            fake.send(mark.freeze());
            fake.send(invalidate.clone());
            applied.send((at == 1).then_some(17)).unwrap();
            reply.send(Bytes::from_static(answer)).unwrap();

            ended(&mut requests, at == 1).await;
            if at == 1 {
                assert_eq!(wire.response().await, ELEMENT);
            }
            assert_eq!(wire.response().await, invalidate);
            if at == 0 {
                grant.send(written(&["k"])).unwrap();
            }
        }
    }

    /// invariant 6: not proposed means wait; fenced while pending means CLUSTERDOWN
    #[tokio::test]
    async fn a_refused_pop_retries_and_an_unknown_outcome_is_clusterdown() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        let loading = held_reads(&mut requests, &[&["TYPE", "k"]]).await;
        let refused = Err(Bytes::from_static(LOADING));
        loading.reply.send(refused).unwrap();
        let retried = Instant::now();
        types(&mut requests, &[("k", "list")]).await;
        assert!(retried.elapsed() >= Duration::from_millis(80));
        let (reply, _applied) = pop(&mut requests).await;
        reply.send(Bytes::from_static(NOT_PROPOSED)).unwrap();
        types(&mut requests, &[("k", "list")]).await;
        let (reply, _applied) = pop(&mut requests).await;
        reply.send(Bytes::from_static(FENCED)).unwrap();
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, FENCED);
    }

    /// invariant 7: a disconnected waiter leaves the registry and proposes nothing; requests
    /// pipelined behind a blocking command run after its reply
    #[tokio::test]
    async fn a_disconnect_deregisters_and_pipelined_requests_wait() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        wire.send(&["GET", "x"]).await;
        types(&mut requests, &[("k", "list")]).await;
        let (reply, applied) = pop(&mut requests).await;
        applied.send(Some(3)).unwrap();
        reply.send(Bytes::from_static(ELEMENT)).unwrap();
        ended(&mut requests, true).await;
        read(&mut requests, &["GET", "x"], b"$1\r\ny\r\n").await;
        assert_eq!(wire.response().await, ELEMENT);
        assert_eq!(wire.response().await, b"$1\r\ny\r\n".as_slice());

        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        wire.stream.shutdown().await.unwrap();
        ended(&mut requests, true).await;
        assert!(
            timeout(Duration::from_millis(200), requests.recv())
                .await
                .is_err()
        );
    }

    /// what did not fit into the buffer while a command waited is served after it, though the client sends
    /// nothing more
    #[tokio::test]
    async fn a_pipeline_that_fills_the_buffer_goes_on_after_the_wait() {
        const LIMIT: usize = 64 * 1024;
        const COMMANDS: usize = 1500;
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_within(Mode::Quorum, acl, "", LIMIT).await;
        wire.sign_in(&mut requests).await;
        let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        let pipeline = requests::command(&["CLIENT", "REPLY", "ON"]).repeat(COMMANDS);
        wire.raw(&pipeline).await;
        // the buffer has its last size, for the next one does not fit. then it is full, and the rest has arrived
        memory::until(&wire.memory, |used| used > FREE).await;
        sleep(Duration::from_millis(100)).await;
        let read = wire.memory.used() + FREE;
        assert!(read + 2 * READ < pipeline.len(), "{read} bytes are held");
        grant.send(written(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "list")]).await;
        let (reply, applied) = pop(&mut requests).await;
        applied.send(Some(3)).unwrap();
        reply.send(Bytes::from_static(ELEMENT)).unwrap();
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, ELEMENT);
        for n in 0..COMMANDS {
            assert_eq!(wire.response().await, OK, "{n}");
        }
    }

    fn bytes(args: &[&str]) -> Vec<Bytes> {
        args.iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect()
    }

    /// the XREAD registration and arrival snapshot share an actor request
    async fn reader(
        requests: &mut crate::api::Requests,
        keys: &[&str],
    ) -> (mpsc::UnboundedSender<Grant>, FirstRead) {
        let BlockRequest::Register {
            key_type: KeyType::Stream,
            keys: got,
            grant,
            first_read: Some(first),
            ..
        } = blocking(requests).await
        else {
            panic!("expected a reader registration");
        };
        assert_eq!(got, bytes(keys));
        (grant, first)
    }

    /// the first read of XREAD BLOCK with $: the reads it asks for, in one request
    fn first_read(first: FirstRead, want: &[&[&str]], frames: &[&[u8]]) {
        let got: Vec<Vec<Bytes>> = first
            .batch
            .reads
            .into_iter()
            .map(|(_, argv)| argv)
            .collect();
        let want: Vec<Vec<Bytes>> = want.iter().map(|a| bytes(a)).collect();
        assert_eq!(got, want);
        first.admission.send(OK).unwrap();
        let frames = frames.iter().map(|f| Bytes::copy_from_slice(f)).collect();
        first.batch.reply.send(Ok(frames)).unwrap();
    }

    const INFO_S: &[u8] = b"*4\r\n$6\r\nlength\r\n:1\r\n$17\r\nlast-generated-id\r\n$3\r\n5-1\r\n";
    const NO_KEY: &[u8] = b"-ERR no such key\r\n";

    /// XREAD BLOCK: $ is the stream's last id when the first read runs, together with that read
    /// in one store request; a write to one of its streams runs the read without BLOCK
    #[tokio::test]
    async fn xread_block_resolves_the_last_id_and_rereads() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        wire.send(&[
            "XREAD", "COUNT", "1", "BLOCK", "0", "STREAMS", "s", "t", "$", "$",
        ])
        .await;
        let (grant, first) = reader(&mut requests, &["s", "t"]).await;
        first_read(
            first,
            &[
                &["XINFO", "STREAM", "s"],
                &["XINFO", "STREAM", "t"],
                &["XREAD", "COUNT", "1", "STREAMS", "s", "t", "$", "$"],
            ],
            &[INFO_S, NO_KEY, b"*-1\r\n"],
        );
        ended(&mut requests, false).await;
        let turn: &[&[&str]] = &[
            &["TYPE", "t"],
            &["XREAD", "COUNT", "1", "STREAMS", "s", "t", "5-1", "0-0"],
        ];
        for (frames, answered) in [
            ([b"+stream\r\n".as_slice(), b"*-1\r\n"], false),
            // t became a list: that write does not run XREAD again, whatever it would find
            ([b"+list\r\n", WRONGTYPE], false),
            ([b"+stream\r\n", b"*1\r\n*0\r\n"], true),
        ] {
            grant.send(written(&["t"])).ok().unwrap();
            reads(&mut requests, turn, &frames).await;
            if !answered {
                ended(&mut requests, false).await;
            }
        }
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, b"*1\r\n*0\r\n".as_slice());
    }

    /// a write that adds nothing to a stream gives the waiting XREAD neither the WRONGTYPE
    /// of another key nor a permission check. the client waits on, to its first deadline
    #[tokio::test]
    async fn a_waiting_xread_gets_an_error_only_with_a_new_entry() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        with_a_stopped_clock(async {
            wire.send(&["XREAD", "BLOCK", "400", "STREAMS", "s", "t", "$", "$"])
                .await;
            let (grant, first) = reader(&mut requests, &["s", "t"]).await;
            let arrival: &[&[&str]] = &[
                &["XINFO", "STREAM", "s"],
                &["XINFO", "STREAM", "t"],
                &["XREAD", "STREAMS", "s", "t", "$", "$"],
            ];
            first_read(first, arrival, &[INFO_S, NO_KEY, b"*-1\r\n"]);
            ended(&mut requests, false).await;
            let read = ["XREAD", "STREAMS", "s", "t", "5-1", "0-0"].as_slice();
            let types: &[&[&str]] = &[&["TYPE", "s"], read];
            let entries: &[&[&str]] = &[&["XREAD", "COUNT", "1", "STREAMS", "s", "5-1"], read];
            // t is a string
            grant.send(written(&["s"])).ok().unwrap();
            reads(&mut requests, types, &[b"+stream\r\n", WRONGTYPE]).await;
            reads(&mut requests, entries, &[b"*-1\r\n", WRONGTYPE]).await;
            ended(&mut requests, false).await;
            // t is gone again; the ACL changed, and no entry asks for a permission
            acl.changed();
            grant.send(written(&["s"])).ok().unwrap();
            reads(&mut requests, types, &[b"+stream\r\n", b"*-1\r\n"]).await;
            ended(&mut requests, false).await;
            expires(Duration::from_millis(400), &mut requests).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());

            // a new entry beside a key of another type, and one whose other key has recovered by the
            // second read
            for second in [WRONGTYPE, b"*1\r\n*0\r\n"] {
                let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
                wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "t", "$", "$"])
                    .await;
                let (grant, first) = reader(&mut requests, &["s", "t"]).await;
                first_read(first, arrival, &[INFO_S, NO_KEY, b"*-1\r\n"]);
                ended(&mut requests, false).await;
                grant.send(written(&["s"])).ok().unwrap();
                reads(&mut requests, types, &[b"+stream\r\n", WRONGTYPE]).await;
                reads(&mut requests, entries, &[b"*1\r\n*0\r\n", second]).await;
                ended(&mut requests, true).await;
                assert_eq!(wire.response().await, second);
            }
        })
        .await;
    }

    /// an admitted XREAD keeps the same $ ids across fences; it also preserves WRONGTYPE
    #[tokio::test]
    async fn xread_block_waits_through_a_fence_and_reports_a_wrong_type() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            wire.send(&["XREAD", "BLOCK", "400", "STREAMS", "s", "$"])
                .await;
            let (grant, first) = reader(&mut requests, &["s"]).await;
            let arrival: &[&[&str]] = &[&["XINFO", "STREAM", "s"], &["XREAD", "STREAMS", "s", "$"]];
            first_read(first, arrival, &[INFO_S, b"*-1\r\n"]);
            ended(&mut requests, false).await;
            grant.send(written(&["s"])).ok().unwrap();
            let turn: &[&[&str]] = &[&["TYPE", "s"], &["XREAD", "STREAMS", "s", "5-1"]];
            let fenced = held_reads(&mut requests, turn).await;
            let refused = Err(Bytes::from_static(FENCED));
            fenced.reply.send(refused).unwrap();
            // the pause of a waiter that was refused
            pass(Duration::from_millis(100)).await;
            reads(&mut requests, turn, &[b"+stream\r\n", b"*-1\r\n"]).await;
            ended(&mut requests, false).await;
            expires(Duration::from_millis(299), &mut requests).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());

            wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
                .await;
            let (_grant, first) = reader(&mut requests, &["s"]).await;
            first.admission.send(Bytes::from_static(FENCED)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, FENCED);
            assert!(first.batch.reply.is_closed());

            wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
                .await;
            let (_grant, first) = reader(&mut requests, &["s"]).await;
            first_read(first, arrival, &[WRONGTYPE, WRONGTYPE]);
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, WRONGTYPE);
        })
        .await;
    }

    /// the read derived from XREAD BLOCK is checked before anything reaches
    /// the store, with valkey's errors
    #[tokio::test]
    async fn a_malformed_xread_block_answers_valkeys_error() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        for (args, want) in [
            (
                ["XREAD", "BLOCK", "10", "STREAMS", "s"].as_slice(),
                b"-ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.\r\n".as_slice(),
            ),
            (["XREAD", "BLOCK", "10", "BLOCK"].as_slice(), b"-ERR syntax error\r\n"),
            (["XREAD", "BLOCK", "10", "COUNT", "1"].as_slice(), b"-ERR syntax error\r\n"),
        ] {
            assert_eq!(wire.command(&mut requests, args).await, want, "{args:?}");
        }
        assert!(
            timeout(Duration::from_millis(100), requests.recv())
                .await
                .is_err()
        );
    }

    /// a read that outlives the deadline is abandoned: nil at the deadline,
    /// the waiter leaves, nothing is proposed
    #[tokio::test]
    async fn a_read_held_past_the_deadline_answers_nil() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.1"]).await;
            let held = held_reads(&mut requests, &[&["TYPE", "k"]]).await.reply;
            expires(Duration::from_millis(100), &mut requests).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
            assert!(held.is_closed(), "the read was abandoned");
            expires(Duration::from_millis(200), &mut requests).await;
            assert!(requests.try_recv().is_err());
        })
        .await;
    }

    /// a disconnect during a held read ends the wait: the read is abandoned,
    /// the waiter leaves, nothing is proposed
    #[tokio::test]
    async fn a_disconnect_during_a_held_read_deregisters() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        let held = held_reads(&mut requests, &[&["TYPE", "k"]]).await.reply;
        wire.stream.shutdown().await.unwrap();
        ended(&mut requests, true).await;
        assert!(held.is_closed(), "the read was abandoned");
        assert!(
            timeout(Duration::from_millis(200), requests.recv())
                .await
                .is_err()
        );
    }

    /// the pop carries the deadline, which the node enforces: refused past it,
    /// the client answers nil. refused for an ACL change (AGAIN), its turn begins anew
    #[tokio::test]
    async fn the_node_refuses_a_pop_past_its_deadline_or_after_an_acl_change() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.3"]).await;
            types(&mut requests, &[("k", "list")]).await;
            let BlockRequest::Pop {
                deadline,
                start,
                reply,
                ..
            } = blocking(&mut requests).await
            else {
                panic!("expected a pop");
            };
            let deadline = deadline.expect("the pop carries its deadline");
            // from the receipt of the command
            let timeout = Duration::from_millis(300);
            assert_eq!(deadline, Instant::now() + timeout);
            reply.send(Bytes::from_static(AGAIN)).unwrap();
            drop(start);
            // the turn begins anew with the grant the node sends for it
            grant.send(written(&["k"])).ok().unwrap();
            types(&mut requests, &[("k", "list")]).await;
            let BlockRequest::Pop { start, reply, .. } = blocking(&mut requests).await else {
                panic!("expected a pop");
            };
            expires(timeout, &mut requests).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
            assert!(
                start.send(()).is_err(),
                "the actor cannot start the timed-out pop"
            );
            assert!(reply.is_closed());
        })
        .await;
    }

    /// a pop runs again only when a written key has its type, and then valkey's walk over its keys
    /// decides: the first key that exists, in the caller's order. keys an earlier waiter waits on
    /// (not freed) are skipped when that waiter would take them, and refuse the command when their
    /// type does
    #[tokio::test]
    async fn the_types_of_its_keys_decide_a_turn_of_a_pop() {
        enum Then {
            Waits,
            Pops(&'static [&'static str]),
            WrongType,
        }
        use Then::{Pops, Waits, WrongType};
        type Types = &'static [(&'static str, &'static str)];
        // command, its own keys, the types on arrival, what it does, its next turn
        let own = ["a", "b"].as_slice();
        let cases: &[(&[&str], &[&str], Types, Then)] = &[
            (
                &["BLPOP", "a", "b", "0"],
                own,
                &[("a", "none"), ("b", "none")],
                Waits,
            ),
            (
                &["BLPOP", "a", "b", "0"],
                own,
                &[("a", "none"), ("b", "list")],
                Pops(own),
            ),
            (
                &["BLPOP", "a", "b", "0"],
                own,
                &[("a", "string"), ("b", "none")],
                Pops(own),
            ),
            (
                &["BLPOP", "a", "b", "0"],
                &["b"],
                &[("a", "list"), ("b", "none")],
                Waits,
            ),
            (
                &["BLPOP", "a", "b", "0"],
                &["b"],
                &[("a", "list"), ("b", "list")],
                Pops(&["b"]),
            ),
            (
                &["BLPOP", "a", "b", "0"],
                &["b"],
                &[("a", "zset"), ("b", "list")],
                WrongType,
            ),
            (
                &["BLPOP", "a", "b", "0"],
                &["b"],
                &[("a", "none"), ("b", "list")],
                Pops(&["b"]),
            ),
            (&["BLPOP", "a", "0"], &[], &[("a", "string")], WrongType),
            (&["BLPOP", "a", "0"], &[], &[("a", "list")], Waits),
            (
                &["BZPOPMIN", "a", "0"],
                &["a"],
                &[("a", "zset")],
                Pops(&["a"]),
            ),
            (&["BZPOPMIN", "a", "0"], &[], &[("a", "list")], WrongType),
            (
                &["BLMOVE", "a", "b", "LEFT", "LEFT", "0"],
                &["a"],
                &[("a", "none"), ("b", "string")],
                Waits,
            ),
        ];
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        for (command, own, found, then) in cases {
            wire.send(command).await;
            check(&mut requests, &OK).await;
            let (_, grant) = registration(&mut requests).await;
            grant.send(freed(own)).ok().unwrap();
            types(&mut requests, found).await;
            let case = format!("{command:?} {own:?} {found:?}");
            let answer = match then {
                Waits => {
                    ended(&mut requests, false).await;
                    (wire, requests) = Wire::start(Mode::Quorum).await;
                    continue;
                }
                WrongType => WRONGTYPE,
                Pops(keys) => {
                    let BlockRequest::Pop {
                        command: Command::Checked(Ok(pop)),
                        start,
                        reply,
                        ..
                    } = blocking(&mut requests).await
                    else {
                        panic!("expected a pop: {case}");
                    };
                    let argv = &pop.cmds[0];
                    assert_eq!(argv[1..=keys.len()], bytes(keys), "{case}");
                    assert_eq!(argv.len(), keys.len() + 2, "{case}");
                    start.send(()).unwrap();
                    reply.send(Bytes::from_static(WRONGTYPE)).unwrap();
                    // on arrival the ordered answer stands, whatever the local read saw
                    WRONGTYPE
                }
            };
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, answer, "{case}");
        }
    }

    /// a waiting pop is not answered WRONGTYPE for a write of another type, nor when a key turned
    /// into another type between its read and its apply; only when a key of its type runs it and a
    /// wrong one comes first
    #[tokio::test]
    async fn a_waiting_pop_answers_wrongtype_only_as_valkey_runs_it_again() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let refuse = async |requests: &mut crate::api::Requests| {
            let BlockRequest::Pop { start, reply, .. } = blocking(requests).await else {
                panic!("expected a pop");
            };
            start.send(()).unwrap();
            reply.send(Bytes::from_static(WRONGTYPE)).unwrap();
        };
        wire.send(&["BLMOVE", "a", "d", "LEFT", "LEFT", "0"]).await;
        check(&mut requests, &OK).await;
        let (_, grant) = registration(&mut requests).await;
        grant.send(freed(&["a"])).ok().unwrap();
        types(&mut requests, &[("a", "none"), ("d", "none")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["a"])).ok().unwrap();
        types(&mut requests, &[("a", "string"), ("d", "none")]).await;
        ended(&mut requests, false).await;
        // the pop applies after the list became a string: the waiter waits on
        grant.send(written(&["a"])).ok().unwrap();
        types(&mut requests, &[("a", "list"), ("d", "none")]).await;
        refuse(&mut requests).await;
        types(&mut requests, &[("a", "string"), ("d", "none")]).await;
        ended(&mut requests, false).await;
        // a wrong destination is the answer once there is something to move
        grant.send(written(&["a"])).ok().unwrap();
        types(&mut requests, &[("a", "list"), ("d", "string")]).await;
        refuse(&mut requests).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, WRONGTYPE);

        // of several keys only the written ones are read until one has the type
        wire.send(&["BLPOP", "a", "b", "0"]).await;
        check(&mut requests, &OK).await;
        let (_, grant) = registration(&mut requests).await;
        grant.send(freed(&["a", "b"])).ok().unwrap();
        types(&mut requests, &[("a", "none"), ("b", "none")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["a"])).ok().unwrap();
        types(&mut requests, &[("a", "string")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["b"])).ok().unwrap();
        types(&mut requests, &[("b", "list")]).await;
        types(&mut requests, &[("a", "string"), ("b", "list")]).await;
        refuse(&mut requests).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, WRONGTYPE);
    }

    /// valkey checks the permissions of a waiting command when it runs it again: after an ACL change
    /// the pop is not proposed and the stream not answered, NOPERM is the reply and the denial is
    /// logged; a user that keeps the permission goes on
    #[tokio::test]
    async fn permissions_are_checked_again_after_an_acl_change() {
        let acl = Arc::new(auth_backend().await);
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        let bob = getuser(&["on"], "-@all +blpop +xread", "~k");
        wire.send(&["AUTH", "bob", "right-pw"]).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        assert_eq!(wire.response().await, OK);
        let pop = ["ACL", "DRYRUN", "vr:bob", "BLPOP", "k", "0"].as_slice();
        let xread = ["XREAD", "STREAMS", "k", "5-1"].as_slice();
        let refused = denied("User vr:bob has no permissions to access the 'k' key");
        let noperm = b"-NOPERM No permissions to access a key\r\n".as_slice();

        wire.send(&["BLPOP", "k", "0"]).await;
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        acl_read(&mut requests, pop, b"+OK\r\n").await;
        check(&mut requests, &OK).await;
        let (_, grant) = registration(&mut requests).await;
        grant.send(freed(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        acl.changed();
        // a write of another type does not run the command: its permissions are not checked
        grant.send(written(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "string")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "list")]).await;
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        acl_read(&mut requests, pop, LOADING).await;
        acl_read(&mut requests, pop, b"+OK\r\n").await;
        let BlockRequest::Pop { judged, reply, .. } = blocking(&mut requests).await else {
            panic!("expected a pop");
        };
        assert_eq!(
            judged,
            acl.generation(),
            "the node compares this generation"
        );
        // the ACL changes between the read and the proposal: the node refuses the pop
        acl.changed();
        reply.send(Bytes::from_static(AGAIN)).unwrap();
        grant.send(written(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "list")]).await;
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        acl_read(&mut requests, pop, &refused).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, noperm);
        let logged = || split_array(&acl.log_reply(9, false)).unwrap().len();
        assert_eq!(logged(), 1);

        wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "k", "$"])
            .await;
        let arrival = [
            "ACL", "DRYRUN", "vr:bob", "XREAD", "BLOCK", "0", "STREAMS", "k", "$",
        ];
        acl_read(&mut requests, &arrival, b"+OK\r\n").await;
        let (grant, first) = reader(&mut requests, &["k"]).await;
        let reads_k: &[&[&str]] = &[&["XINFO", "STREAM", "k"], &["XREAD", "STREAMS", "k", "$"]];
        first_read(first, reads_k, &[INFO_S, b"*-1\r\n"]);
        ended(&mut requests, false).await;
        let turn: &[&[&str]] = &[&["TYPE", "k"], xread];
        for (verdict, allowed) in [(b"+OK\r\n".as_slice(), true), (&refused, false)] {
            acl.changed();
            grant.send(written(&["k"])).ok().unwrap();
            reads(&mut requests, turn, &[b"+stream\r\n", b"*1\r\n*0\r\n"]).await;
            acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
            acl_read(&mut requests, &arrival, verdict).await;
            if allowed {
                // what was read before the check is not the answer
                reads(&mut requests, turn, &[b"+stream\r\n", b"*-1\r\n"]).await;
                ended(&mut requests, false).await;
            }
        }
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, noperm);
        assert_eq!(logged(), 1, "valkey groups a repeated denial");
    }

    /// runs a test with a clock that stands still until the test moves it: the runtime skips to the next
    /// timer only when it has nothing to do. what waits for that clock would wait forever
    async fn with_a_stopped_clock(test: impl Future<Output = ()>) {
        tokio::time::pause();
        let guard = std::time::Instant::now() + Duration::from_secs(50);
        let clock = async {
            while std::time::Instant::now() < guard {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            () = test => {}
            () = clock => panic!("it waits for the clock"),
        }
    }

    /// valkey runs a command before it waits, so a timeout shorter than the way to the node and back
    /// ends nothing of the first try: an element that is there is popped, an error is the reply
    #[tokio::test]
    async fn a_short_timeout_ends_the_wait_and_not_the_first_try() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let step = Duration::from_millis(20);
            for (found, popped) in [("list", ELEMENT), ("string", WRONGTYPE)] {
                wire.send(&["BLPOP", "k", "0.001"]).await;
                let (Request::Check(admission) | Request::CheckWrite(admission)) =
                    request(&mut requests).await
                else {
                    panic!("expected admission");
                };
                tokio::time::advance(step).await;
                admission.send(OK).unwrap();
                let (_, grant) = registration(&mut requests).await;
                tokio::time::advance(step).await;
                grant.send(freed(&["k"])).ok().unwrap();
                types(&mut requests, &[("k", found)]).await;
                let (reply, _applied) = pop(&mut requests).await;
                reply.send(Bytes::from_static(popped)).unwrap();
                ended(&mut requests, true).await;
                assert_eq!(wire.response().await, popped);
            }
            let arrival = async |requests: &mut crate::api::Requests, frame: &'static [u8]| {
                let BlockRequest::Register {
                    first_read: Some(first),
                    grant,
                    ..
                } = blocking(requests).await
                else {
                    panic!("expected the registration of a read");
                };
                tokio::time::advance(step).await;
                first.admission.send(OK).unwrap();
                let frames = vec![Bytes::from_static(frame)];
                first.batch.reply.send(Ok(frames)).unwrap();
                grant
            };
            wire.send(&["XREAD", "BLOCK", "1", "STREAMS", "k", "0"])
                .await;
            let _grant = arrival(&mut requests, WRONGTYPE).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, WRONGTYPE);
            // it found nothing: the timeout counts from the receipt of the command
            wire.send(&["XREAD", "BLOCK", "1", "STREAMS", "k", "0"])
                .await;
            let _grant = arrival(&mut requests, b"*-1\r\n").await;
            ended(&mut requests, false).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
        })
        .await;
    }

    /// moves a stopped clock by a little more than this, once the others have run and set their timers,
    /// which count whole milliseconds
    async fn pass(time: Duration) {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(time + Duration::from_millis(1)).await;
    }

    /// moves a stopped clock past a deadline that is this far away. nobody asks the node for anything before it
    async fn expires(deadline: Duration, requests: &mut crate::api::Requests) {
        let before = Duration::from_millis(5);
        pass(deadline - before).await;
        pass(Duration::ZERO).await;
        assert!(requests.try_recv().is_err(), "it ended before its deadline");
        pass(before).await;
    }

    /// the first turn of a pop whose key is full while an earlier waiter goes first at it, with a
    /// timeout that ends at once
    async fn behind_another(
        wire: &mut Wire,
        requests: &mut crate::api::Requests,
    ) -> mpsc::UnboundedSender<Grant> {
        wire.send(&["BLPOP", "k", "0.001"]).await;
        check(requests, &OK).await;
        let (_, grant) = registration(requests).await;
        grant.send(freed(&[])).ok().unwrap();
        types(requests, &[("k", "list")]).await;
        ended(requests, false).await;
        grant
    }

    /// valkey serves every client of a full list at once, so a timeout does not run out for the one
    /// that waits for its turn here: it is told that the list is empty only when it is
    #[tokio::test]
    async fn a_pop_behind_another_one_does_not_time_out_beside_an_element() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let grant = behind_another(&mut wire, &mut requests).await;
            for _ in 0..3 {
                pass(FIRST_TRY).await;
                types(&mut requests, &[("k", "list")]).await;
            }
            // its turn comes late, and has its time as well
            pass(FIRST_TRY / 2).await;
            let turn = Grant {
                freed: Keys::Of(bytes(&["k"]).into_iter().collect()),
                ..written(&["k"])
            };
            grant.send(turn).ok().unwrap();
            let look = held_reads(&mut requests, &[&["TYPE", "k"]]).await;
            pass(FIRST_TRY * 3 / 4).await;
            let list = Bytes::from_static(b"+list\r\n");
            look.reply.send(Ok(vec![list])).unwrap();
            let (reply, _applied) = pop(&mut requests).await;
            reply.send(Bytes::from_static(ELEMENT)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, ELEMENT);

            // it had a key to pop and went back behind an earlier waiter for longer than its time
            let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.001"]).await;
            types(&mut requests, &[("k", "list")]).await;
            let BlockRequest::Pop { reply, .. } = blocking(&mut requests).await else {
                panic!("expected a pop");
            };
            reply.send(Bytes::from_static(AGAIN)).unwrap();
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k", "list")]).await;
            grant.send(written(&["k"])).ok().unwrap();
            types(&mut requests, &[("k", "list")]).await;
            let (reply, _applied) = pop(&mut requests).await;
            reply.send(Bytes::from_static(ELEMENT)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, ELEMENT);

            // the earlier ones took everything
            let _grant = behind_another(&mut wire, &mut requests).await;
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k", "list")]).await;
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k", "none")]).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, b"*-1\r\n".as_slice());

            // nobody is served on a node that serves nothing, and one that does not answer is not
            // waited for
            for answer in [Some(Err(Bytes::from_static(FENCED))), None] {
                let _grant = behind_another(&mut wire, &mut requests).await;
                pass(FIRST_TRY).await;
                let look = held_reads(&mut requests, &[&["TYPE", "k"]]).await;
                if let Some(answer) = answer {
                    look.reply.send(answer).unwrap();
                }
                pass(FIRST_TRY).await;
                ended(&mut requests, true).await;
                assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
            }
        })
        .await;
    }

    /// the same for the other replies valkey gives at once while the source is full, and for a pop that
    /// came back empty after the timeout, from another key than the one that is full
    #[tokio::test]
    async fn a_pop_behind_another_one_gets_the_reply_of_its_keys() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let source = |more: &[&str]| Grant {
                freed: Keys::Of(bytes(more).into_iter().collect()),
                ..written(&["k"])
            };
            wire.send(&["BLMOVE", "k", "to", "LEFT", "LEFT", "0.001"])
                .await;
            check(&mut requests, &OK).await;
            let (_, grant) = registration(&mut requests).await;
            grant.send(freed(&[])).ok().unwrap();
            types(&mut requests, &[("k", "list"), ("to", "string")]).await;
            ended(&mut requests, false).await;
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k", "list")]).await;
            grant.send(source(&["k"])).ok().unwrap();
            types(&mut requests, &[("k", "list"), ("to", "string")]).await;
            let BlockRequest::Pop { start, reply, .. } = blocking(&mut requests).await else {
                panic!("expected a pop");
            };
            start.send(()).unwrap();
            reply.send(Bytes::from_static(WRONGTYPE)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, WRONGTYPE);

            wire.send(&["BLPOP", "a", "k", "0.001"]).await;
            check(&mut requests, &OK).await;
            let (_, grant) = registration(&mut requests).await;
            grant.send(freed(&["a"])).ok().unwrap();
            types(&mut requests, &[("a", "list"), ("k", "list")]).await;
            let (reply, _applied) = pop(&mut requests).await;
            pass(FIRST_TRY).await;
            reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
            ended(&mut requests, false).await;
            types(&mut requests, &[("k", "list")]).await;
            grant.send(source(&["k"])).ok().unwrap();
            types(&mut requests, &[("k", "list")]).await;
            types(&mut requests, &[("a", "none"), ("k", "list")]).await;
            let (reply, _applied) = pop(&mut requests).await;
            reply.send(Bytes::from_static(ELEMENT)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, ELEMENT);
        })
        .await;
    }

    /// an element that came before the timeout is popped, though the turn that finds it ends after it
    #[tokio::test]
    async fn a_turn_granted_before_the_timeout_has_its_time() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        with_a_stopped_clock(async {
            let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0.3"]).await;
            types(&mut requests, &[("k", "none")]).await;
            ended(&mut requests, false).await;
            pass(Duration::from_millis(290)).await;
            grant.send(written(&["k"])).ok().unwrap();
            let look = held_reads(&mut requests, &[&["TYPE", "k"]]).await;
            pass(Duration::from_millis(50)).await;
            let list = Bytes::from_static(b"+list\r\n");
            look.reply.send(Ok(vec![list])).unwrap();
            let (reply, _applied) = pop(&mut requests).await;
            reply.send(Bytes::from_static(ELEMENT)).unwrap();
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, ELEMENT);
        })
        .await;
    }

    /// more keys than a command may have to look at all of them in each turn, two portions of them
    fn many() -> Vec<String> {
        (0..PORTION + 100).map(|i| format!("k{i}")).collect()
    }

    /// a pop of many keys that looked at all of them and found nothing
    async fn parked(
        wire: &mut Wire,
        requests: &mut crate::api::Requests,
        keys: &[String],
        timeout: &str,
    ) -> mpsc::UnboundedSender<Grant> {
        parked_after(wire, requests, keys, timeout, PORTION).await
    }

    /// the same, with this many keys in each look
    async fn parked_after(
        wire: &mut Wire,
        requests: &mut crate::api::Requests,
        keys: &[String],
        timeout: &str,
        portion: usize,
    ) -> mpsc::UnboundedSender<Grant> {
        let line = ["BLPOP"].into_iter().chain(keys.iter().map(|k| &k[..]));
        let line: Vec<&str> = line.chain([timeout]).collect();
        wire.send(&line).await;
        check(requests, &OK).await;
        let (_, grant) = registration(requests).await;
        let all = Grant {
            freed: Keys::All,
            written: Keys::All,
        };
        grant.send(all).ok().unwrap();
        for portion in keys.chunks(portion) {
            nothing(requests, portion).await;
        }
        ended(requests, false).await;
        grant
    }

    /// an XREAD of these streams, from these ids, that found nothing when it arrived
    async fn parked_reader(
        wire: &mut Wire,
        requests: &mut crate::api::Requests,
        streams: &[&str],
        ids: &[&str],
    ) -> mpsc::UnboundedSender<Grant> {
        let line = [&["XREAD", "BLOCK", "0", "STREAMS"], streams, ids].concat();
        wire.send(&line).await;
        let (grant, first) = reader(requests, streams).await;
        first.admission.send(OK).unwrap();
        let none = Bytes::from_static(b"*-1\r\n");
        first.batch.reply.send(Ok(vec![none])).unwrap();
        ended(requests, false).await;
        grant
    }

    /// the next look of any waiter, held
    async fn look(requests: &mut crate::api::Requests) -> ReadBatch {
        let BlockRequest::Reads { batch, .. } = blocking(requests).await else {
            panic!("expected a look");
        };
        batch
    }

    /// a look at these keys that finds none of them
    async fn nothing(requests: &mut crate::api::Requests, keys: &[String]) {
        let none: Vec<(&str, &str)> = keys.iter().map(|key| (&key[..], "none")).collect();
        types(requests, &none).await;
    }

    /// the pop of one key of a waiter of many
    async fn pops(requests: &mut crate::api::Requests, key: &str, answer: &'static [u8]) {
        let BlockRequest::Pop {
            command: Command::Checked(Ok(pop)),
            start,
            reply,
            ..
        } = blocking(requests).await
        else {
            panic!("expected a pop");
        };
        assert_eq!(pop.cmds, [bytes(&["BLPOP", key, "0"])]);
        assert_eq!(pop.keys, bytes(&[key]));
        start.send(()).unwrap();
        reply.send(Bytes::from_static(answer)).unwrap();
    }

    /// a pop of many keys pays for all of them once: a write that wakes it costs a look at the keys
    /// written and a pop of the one it finds, also when that comes back empty
    #[tokio::test]
    async fn a_pop_of_many_keys_looks_only_at_what_was_written() {
        const EMPTY: &[u8] = b"*-1\r\n";
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let keys = many();
        let grant = parked(&mut wire, &mut requests, &keys, "0").await;
        for _ in 0..2 {
            grant.send(written(&["k300"])).ok().unwrap();
            types(&mut requests, &[("k300", "list")]).await;
            pops(&mut requests, "k300", EMPTY).await;
            ended(&mut requests, false).await;
        }
        // in the caller's order, and behind a key that came back empty
        grant.send(written(&["k40", "k7", "k300"])).ok().unwrap();
        types(
            &mut requests,
            &[("k7", "list"), ("k40", "none"), ("k300", "list")],
        )
        .await;
        pops(&mut requests, "k7", EMPTY).await;
        types(&mut requests, &[("k40", "none"), ("k300", "list")]).await;
        pops(&mut requests, "k300", EMPTY).await;
        ended(&mut requests, false).await;
        // a key of another type runs nothing. it is remembered, and refuses a pop of a later key while
        // it is there, as in valkey: not one of an earlier key, nor once it is gone
        grant.send(written(&["k40"])).ok().unwrap();
        types(&mut requests, &[("k40", "string")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["k7"])).ok().unwrap();
        types(&mut requests, &[("k7", "list")]).await;
        pops(&mut requests, "k7", EMPTY).await;
        ended(&mut requests, false).await;
        grant.send(written(&["k300"])).ok().unwrap();
        types(&mut requests, &[("k300", "list")]).await;
        types(&mut requests, &[("k40", "none")]).await;
        // it became a string before the pop applied: that does not answer the client
        pops(&mut requests, "k300", WRONGTYPE).await;
        types(&mut requests, &[("k300", "string")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["k301"])).ok().unwrap();
        types(&mut requests, &[("k301", "list")]).await;
        types(&mut requests, &[("k300", "string")]).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, WRONGTYPE);
    }

    /// a pop that the node did not propose, for it was fenced or LOADING at that moment, is tried again in
    /// the same turn: nobody writes the key again to wake its waiter
    #[tokio::test]
    async fn a_refused_pop_of_many_keys_is_tried_again() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let grant = parked(&mut wire, &mut requests, &many(), "0").await;
        grant.send(written(&["k300"])).ok().unwrap();
        for answer in [NOT_PROPOSED, ELEMENT] {
            types(&mut requests, &[("k300", "list")]).await;
            pops(&mut requests, "k300", answer).await;
        }
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, ELEMENT);
    }

    /// long names count as many keys: a command of a few of them reads portions that its names fill, and
    /// its pop names the one key found
    #[tokio::test]
    async fn long_names_make_a_command_one_of_many_keys() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        const LEN: usize = 1_000;
        let keys: Vec<String> = (0..100).map(|i| format!("{i:0>LEN$}")).collect();
        let portion = PORTION_BYTES / LEN;
        let grant = parked_after(&mut wire, &mut requests, &keys, "0", portion).await;
        grant.send(written(&[&keys[70]])).ok().unwrap();
        types(&mut requests, &[(&keys[70], "list")]).await;
        pops(&mut requests, &keys[70], ELEMENT).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, ELEMENT);
    }

    /// a pop names its key and its destination in every entry, and others can wake it for nothing again and
    /// again, by a push and a pop or with SWAPDB: with names longer than a command of few keys may have it
    /// is refused, once it is admitted and has no error that valkey knows. nothing waits in MULTI, and no
    /// XREAD is ordered
    #[tokio::test]
    async fn a_pop_with_names_too_long_to_be_ordered_again_is_refused() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let [fits, long, longer] = [FEW_BYTES - 1, FEW_BYTES, FEW_BYTES + 1].map(|n| "n".repeat(n));
        let refused = b"-ERR key and destination names of more than 8192 bytes are not supported in a blocking pop\r\n".as_slice();
        for command in [
            ["BLMOVE", "k", &long, "LEFT", "LEFT", "0.001"].as_slice(),
            &["BRPOPLPUSH", &long, "k", "0"],
            &["BLPOP", "k", &longer, "0"],
            &["BZMPOP", "0", "2", &longer, "k", "MIN"],
        ] {
            assert_eq!(wire.command(&mut requests, command).await, refused);
            wire.begin().await;
            let queued = wire.command(&mut requests, command).await;
            assert_eq!(queued, b"+QUEUED\r\n".as_slice(), "{}", command[0]);
            assert_eq!(wire.command(&mut requests, &["DISCARD"]).await, OK);
        }
        let wrong = ["BLMOVE", "k", &long, "LEFT", "UP", "0"];
        let error = wire.command(&mut requests, &wrong).await;
        assert_eq!(error, b"-ERR syntax error\r\n".as_slice());
        wire.send(&["BLMOVE", "k", &fits, "LEFT", "LEFT", "0"])
            .await;
        check(&mut requests, &OK).await;
        let (keys, _grant) = registration(&mut requests).await;
        assert_eq!(keys, bytes(&["k"]));
        let mut other = wire.another(&mut requests).await;
        parked_reader(&mut other, &mut requests, &[&longer], &["5-1"]).await;
    }

    /// what a pop of many keys finds on arrival is what valkey's walk over its keys finds: the first
    /// one that is there. a key an earlier waiter goes first at is no element for it
    #[tokio::test]
    async fn a_pop_of_many_keys_arrives_as_one_of_few_does() {
        let keys = many();
        let (first, second) = keys.split_at(PORTION);
        for (found, own, answer) in [
            ("list", true, ELEMENT),
            ("string", true, WRONGTYPE),
            ("string", false, WRONGTYPE),
            ("list", false, b"".as_slice()),
        ] {
            let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
            let line = ["BLPOP"].into_iter().chain(keys.iter().map(|k| &k[..]));
            let line: Vec<&str> = line.chain(["0"]).collect();
            wire.send(&line).await;
            check(&mut requests, &OK).await;
            let (_, grant) = registration(&mut requests).await;
            let own_keys = keys.iter().filter(|key| own || !second[1..3].contains(key));
            let own_keys: Vec<&str> = own_keys.map(|key| &key[..]).collect();
            grant.send(freed(&own_keys)).ok().unwrap();
            nothing(&mut requests, first).await;
            let mut types_found: Vec<(&str, &str)> =
                second.iter().map(|key| (&key[..], "none")).collect();
            types_found[1].1 = found;
            types(&mut requests, &types_found).await;
            match (found, own) {
                ("list", true) => pops(&mut requests, &second[1], ELEMENT).await,
                ("list", false) => {
                    ended(&mut requests, false).await;
                    // an earlier waiter left the third one, which has another type by now
                    let turn = Grant {
                        freed: Keys::Of(bytes(&[&second[2]]).into_iter().collect()),
                        ..written(&[&second[3]])
                    };
                    grant.send(turn).ok().unwrap();
                    let found = [(&second[2][..], "string"), (&second[3], "none")];
                    types(&mut requests, &found).await;
                    ended(&mut requests, false).await;
                    // and the second one: what it had not checked is this one's to check
                    let turn = Grant {
                        freed: Keys::Of(bytes(&[&second[1]]).into_iter().collect()),
                        ..written(&[&second[1]])
                    };
                    grant.send(turn).ok().unwrap();
                    types(&mut requests, &[(&second[1], "list")]).await;
                    pops(&mut requests, &second[1], ELEMENT).await;
                }
                _ => types(&mut requests, &[(&second[1], found)]).await,
            }
            ended(&mut requests, true).await;
            let want = if answer.is_empty() { ELEMENT } else { answer };
            assert_eq!(wire.response().await, want, "{found} {own}");
        }
    }

    /// the same for XREAD: it asks the streams written for new entries and reads those that have some
    #[tokio::test]
    async fn an_xread_of_many_streams_looks_only_at_what_was_written() {
        const NONE: &[u8] = b"*-1\r\n";
        const ENTRY: &[u8] = b"*1\r\n*0\r\n";
        let keys = many();
        let newer = |key| ["XREAD", "COUNT", "1", "STREAMS", key, "5-1"];
        for strange in [true, false] {
            let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
            let line = ["XREAD", "COUNT", "2", "BLOCK", "0", "STREAMS"].into_iter();
            let line = line.chain(keys.iter().map(|key| &key[..]));
            let line: Vec<&str> = line.chain(keys.iter().map(|_| "5-1")).collect();
            wire.send(&line).await;
            let names: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
            let (grant, first) = reader(&mut requests, &names).await;
            first.admission.send(OK).unwrap();
            first.batch.reply.send(Ok(vec![NONE.into()])).unwrap();
            ended(&mut requests, false).await;

            // nothing new in a stream, and another key of another type
            grant.send(written(&["k9", "k3"])).ok().unwrap();
            let look: &[&[&str]] = &[&newer("k3"), &newer("k9")];
            reads(&mut requests, look, &[WRONGTYPE, NONE]).await;
            ended(&mut requests, false).await;
            // entries in two of three
            grant.send(written(&["k9", "k11", "k10"])).ok().unwrap();
            let look: &[&[&str]] = &[&newer("k9"), &newer("k10"), &newer("k11")];
            reads(&mut requests, look, &[ENTRY, NONE, ENTRY]).await;
            let found = if strange { "string" } else { "none" };
            types(&mut requests, &[("k3", found)]).await;
            if !strange {
                let read = ["XREAD", "COUNT", "2", "STREAMS", "k9", "k11", "5-1", "5-1"];
                // gone again before the read, or a key of another type by then: it looks once more
                reads(&mut requests, &[&read], &[NONE]).await;
                reads(&mut requests, look, &[ENTRY, NONE, ENTRY]).await;
                reads(&mut requests, &[&read], &[WRONGTYPE]).await;
                reads(&mut requests, look, &[NONE, NONE, ENTRY]).await;
                let read = ["XREAD", "COUNT", "2", "STREAMS", "k11", "5-1"];
                reads(&mut requests, &[&read], &[ENTRY]).await;
            }
            ended(&mut requests, true).await;
            let want = if strange { WRONGTYPE } else { ENTRY };
            assert_eq!(wire.response().await, want);
        }
    }

    /// a stream named twice is looked at from both ids: it has something new for either of them
    #[tokio::test]
    async fn an_xread_of_many_streams_looks_at_every_id_of_a_stream() {
        const ENTRY: &[u8] = b"*1\r\n*0\r\n";
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let keys = many();
        let mut streams: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
        let mut ids = vec!["5-1"; streams.len()];
        streams.push("k9");
        ids.push("3-1");
        let grant = parked_reader(&mut wire, &mut requests, &streams, &ids).await;
        grant.send(written(&["k9"])).ok().unwrap();
        let newer = |id| ["XREAD", "COUNT", "1", "STREAMS", "k9", id];
        let look: &[&[&str]] = &[&newer("5-1"), &newer("3-1")];
        reads(&mut requests, look, &[b"*-1\r\n", ENTRY]).await;
        let read = ["XREAD", "STREAMS", "k9", "3-1"];
        reads(&mut requests, &[&read], &[ENTRY]).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, ENTRY);
    }

    /// the ACL changes while the entries of an XREAD of many streams are read: they are no answer before
    /// the permissions are checked again
    #[tokio::test]
    async fn an_acl_change_during_the_last_read_of_many_streams_is_not_lost() {
        const ENTRY: &[u8] = b"*1\r\n*0\r\n";
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        let keys = many();
        let streams: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
        let ids = vec!["5-1"; streams.len()];
        let grant = parked_reader(&mut wire, &mut requests, &streams, &ids).await;
        grant.send(written(&["k3"])).ok().unwrap();
        let newer = ["XREAD", "COUNT", "1", "STREAMS", "k3", "5-1"];
        reads(&mut requests, &[&newer], &[ENTRY]).await;
        let last = held_reads(&mut requests, &[&["XREAD", "STREAMS", "k3", "5-1"]]).await;
        acl.changed();
        last.reply.send(Ok(vec![ENTRY.into()])).unwrap();
        reads(&mut requests, &[&newer], &[ENTRY]).await;
        let facts = getuser(&["on", "nopass"], "+@all -xread", "~*");
        let refused = denied("User vr:default has no permissions to run the command");
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &facts).await;
        let Request::AclRead { reply, .. } = request(&mut requests).await else {
            panic!("expected the check of the permissions");
        };
        reply.send(refused.into()).unwrap();
        ended(&mut requests, true).await;
        assert!(wire.response().await.starts_with(b"-NOPERM"));
    }

    /// a command of many keys is judged again as any other before it is served after an ACL change
    #[tokio::test]
    async fn the_permissions_for_many_keys_are_checked_again() {
        let keys = many();
        let names: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
        for reads_streams in [false, true] {
            let acl = Arc::new(Acl::open());
            let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
            wire.sign_in(&mut requests).await;
            let grant = if reads_streams {
                let ids = vec!["5-1"; names.len()];
                parked_reader(&mut wire, &mut requests, &names, &ids).await
            } else {
                parked(&mut wire, &mut requests, &keys, "0").await
            };
            acl.changed();
            grant.send(written(&["k3"])).ok().unwrap();
            let facts = getuser(&["on", "nopass"], "+@all -blpop -xread", "~*");
            let refused = denied("User vr:default has no permissions to run the command");
            let mut asked = 0;
            loop {
                match request(&mut requests).await {
                    Request::AclRead { argv, reply, .. } if argv[1] == b"GETUSER"[..] => {
                        reply.send(facts.clone().into()).unwrap();
                    }
                    Request::AclRead { reply, .. } => {
                        reply.send(refused.clone().into()).unwrap();
                    }
                    Request::Blocking(BlockRequest::Reads { batch, .. }) => {
                        asked += 1;
                        assert_eq!((asked, batch.reads.len()), (1, 1));
                        let found = if reads_streams { ELEMENT } else { b"+list\r\n" };
                        batch.reply.send(Ok(vec![found.into()])).unwrap();
                    }
                    Request::Blocking(BlockRequest::Remove(_)) => break,
                    _ => panic!("served without a permission"),
                }
            }
            assert_eq!(asked, 1);
            assert!(wire.response().await.starts_with(b"-NOPERM"));
        }
    }

    const ENTRY: &[u8] = b"*1\r\n*0\r\n";

    /// what a user without a password gets who may run XREAD with this first argument only: the facts of
    /// ACL GETUSER, and the verdict of ACL DRYRUN on the line it is given. valkey looks at that argument
    /// alone, whatever its case
    fn first_argument_rule(first: &str, argv: &[Bytes]) -> Bytes {
        let verdict = if argv[1] == b"GETUSER"[..] {
            getuser(&["on", "nopass"], &format!("-@all +xread|{first}"), "~*")
        } else if argv[3] == b"XREAD"[..] && argv[4].eq_ignore_ascii_case(first.as_bytes()) {
            OK.to_vec()
        } else {
            denied("User vr:default has no permissions to run the command")
        };
        verdict.into()
    }

    /// a rule for a first argument is about the line of the client. XREAD without BLOCK, which the node
    /// reads for it, begins with another argument: it neither gets the client an entry nor refuses it one
    #[tokio::test]
    async fn a_waiting_xread_is_judged_by_the_first_argument_its_client_sent() {
        let keys = many();
        let names: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
        for streams in [&names[3..4], &names] {
            for (first, allowed) in [("streams", false), ("block", true)] {
                let acl = Arc::new(Acl::open());
                let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
                wire.sign_in(&mut requests).await;
                let ids = vec!["5-1"; streams.len()];
                let grant = parked_reader(&mut wire, &mut requests, streams, &ids).await;
                acl.changed();
                grant.send(written(&["k3"])).ok().unwrap();
                loop {
                    match request(&mut requests).await {
                        Request::AclRead { argv, reply, .. } => {
                            reply.send(first_argument_rule(first, &argv)).unwrap();
                        }
                        Request::Blocking(BlockRequest::Reads { batch, .. }) => {
                            let frame = |(_, argv): &(bool, Vec<Bytes>)| match &argv[0][..] {
                                b"TYPE" => Bytes::from_static(b"+stream\r\n"),
                                _ => Bytes::from_static(ENTRY),
                            };
                            let frames = batch.reads.iter().map(frame).collect();
                            batch.reply.send(Ok(frames)).unwrap();
                        }
                        Request::Blocking(BlockRequest::Remove(_)) => break,
                        _ => panic!("expected a turn of a reader"),
                    }
                }
                let reply = wire.response().await;
                let case = format!("+xread|{first}, {} streams: {reply:?}", streams.len());
                assert_eq!(reply == ENTRY, allowed, "{case}");
                assert_eq!(reply.starts_with(b"-NOPERM"), !allowed, "{case}");
            }
        }
    }

    /// an ACL entry applied between the check of an XREAD that arrives and its first read: what that read
    /// found is no answer. the client's line is judged again, and then it reads again
    #[tokio::test]
    async fn an_acl_change_before_the_first_read_of_an_xread_is_not_lost() {
        const NONE: &[u8] = b"*-1\r\n";
        const OTHER: &[u8] = b"*1\r\n*1\r\n*0\r\n";
        let arrival: &[&[&str]] = &[
            &["XINFO", "STREAM", "s"],
            &["XREAD", "STREAMS", "s", "t", "$", "0"],
        ];
        // the last id of s is that of the first read, or of the first one that tells it
        let again: &[&[&str]] = &[&["XREAD", "STREAMS", "s", "t", "5-1", "0"]];
        for (first, found) in [
            ("streams", [INFO_S, ENTRY]),
            ("streams", [WRONGTYPE, WRONGTYPE]),
            ("block", [INFO_S, ENTRY]),
            ("block", [WRONGTYPE, WRONGTYPE]),
            // it waits, and nothing was refused or given: no permission is asked for
            ("streams", [INFO_S, NONE]),
        ] {
            let acl = Arc::new(Acl::open());
            let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
            wire.sign_in(&mut requests).await;
            wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "t", "$", "0"])
                .await;
            let (_grant, read) = reader(&mut requests, &["s", "t"]).await;
            acl.changed();
            first_read(read, arrival, &found);
            if found[1] == NONE {
                ended(&mut requests, false).await;
                assert!(requests.try_recv().is_err());
                continue;
            }
            for asked in ["GETUSER", "DRYRUN"] {
                let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
                    panic!("answered without a permission: {first} {found:?}");
                };
                assert_eq!(argv[1], asked.as_bytes());
                reply.send(first_argument_rule(first, &argv)).unwrap();
            }
            if first == "streams" {
                ended(&mut requests, true).await;
                assert!(wire.response().await.starts_with(b"-NOPERM"));
            } else if found[0] == INFO_S {
                // what is there now is the answer
                reads(&mut requests, again, &[OTHER]).await;
                ended(&mut requests, true).await;
                assert_eq!(wire.response().await, OTHER);
            } else {
                // s is a stream by now, and nothing is newer than its last id
                reads(&mut requests, arrival, &[INFO_S, NONE]).await;
                ended(&mut requests, false).await;
            }
        }
    }

    #[tokio::test]
    async fn rejudged_xread_consumes_the_first_reads_mark() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.send(&["HELLO", "3"]).await;
        assert!(wire.response().await.starts_with(b"%"));
        wire.send(&["CLIENT", "TRACKING", "ON"]).await;
        check(&mut requests, &OK).await;
        let backend = open_test_pin(&mut requests, &acl.subscribers).await;
        assert_eq!(wire.response().await, OK);

        wire.send(&["XREAD", "BLOCK", "0", "STREAMS", "s", "$"])
            .await;
        let (_grant, first) = reader(&mut requests, &["s"]).await;
        first.admission.send(OK).unwrap();
        let argv = bytes(&["XREAD", "STREAMS", "s", "$"]);
        assert_eq!(
            first.batch.reads,
            vec![
                (false, bytes(&["XINFO", "STREAM", "s"])),
                (true, argv.clone())
            ]
        );
        let invalidation = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\ns\r\n";
        backend
            .registrations
            .lock()
            .unwrap()
            .push_back([ENTRY, invalidation].concat().into());
        let frame = first.batch.pin.unwrap().read(0, argv).await.unwrap();
        acl.changed();
        let facts = getuser(&["on", "nopass"], "+@all", "~*");
        acl.remember(
            acl.generation(),
            "default".into(),
            UserFacts::parse(&facts).unwrap(),
        );
        first
            .batch
            .reply
            .send(Ok(vec![Bytes::from_static(INFO_S), frame]))
            .unwrap();

        let retry = held_reads(&mut requests, &[&["XREAD", "STREAMS", "s", "5-1"]]).await;
        backend
            .registrations
            .lock()
            .unwrap()
            .push_back(Bytes::from_static(ENTRY));
        let frame = retry
            .pin
            .unwrap()
            .read(0, retry.reads[0].1.clone())
            .await
            .unwrap();
        retry.reply.send(Ok(vec![frame])).unwrap();
        assert_eq!(wire.response().await, invalidation.as_slice());
        assert_eq!(wire.response().await, ENTRY);
    }

    /// WRONGTYPE for another key than the one that woke a waiter is a reply like its elements: not from
    /// types that were read after an ACL change, or before the check that follows it
    #[tokio::test]
    async fn an_acl_change_before_a_wrong_type_is_found_is_not_lost() {
        let user = ["ACL", "GETUSER", "vr:default"];
        let facts = getuser(&["on", "nopass"], "+@all -blpop -xread", "~*");
        let refused = denied("User vr:default has no permissions to run the command");
        let start = async || {
            let acl = Arc::new(Acl::open());
            let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
            wire.sign_in(&mut requests).await;
            (acl, wire, requests)
        };

        // few keys: an earlier waiter waits on a
        let (acl, mut wire, mut requests) = start().await;
        wire.send(&["BLPOP", "a", "b", "0"]).await;
        check(&mut requests, &OK).await;
        let (_, grant) = registration(&mut requests).await;
        grant.send(freed(&["b"])).ok().unwrap();
        types(&mut requests, &[("a", "none"), ("b", "none")]).await;
        ended(&mut requests, false).await;
        grant.send(written(&["b"])).ok().unwrap();
        types(&mut requests, &[("b", "list")]).await;
        let look = held_reads(&mut requests, &[&["TYPE", "a"], &["TYPE", "b"]]).await;
        acl.changed();
        let found = ["+string\r\n", "+list\r\n"].map(Bytes::from);
        look.reply.send(Ok(found.into())).unwrap();
        acl_read(&mut requests, &user, &facts).await;
        let pop = ["ACL", "DRYRUN", "vr:default", "BLPOP", "a", "b", "0"];
        acl_read(&mut requests, &pop, &OK).await;
        types(&mut requests, &[("a", "string"), ("b", "list")]).await;
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, WRONGTYPE);

        // many keys: k3 was seen with another type before
        let keys = many();
        let names: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
        for reads_streams in [false, true] {
            let (acl, mut wire, mut requests) = start().await;
            let grant = if reads_streams {
                let ids = vec!["5-1"; names.len()];
                parked_reader(&mut wire, &mut requests, &names, &ids).await
            } else {
                parked(&mut wire, &mut requests, &keys, "0").await
            };
            let newer = ["XREAD", "COUNT", "1", "STREAMS", "k9", "5-1"];
            let (look, strange, found): (&[&str], _, _) = if reads_streams {
                (&newer, WRONGTYPE, ENTRY)
            } else {
                (&["TYPE", "k9"], &b"+string\r\n"[..], &b"+list\r\n"[..])
            };
            let of_k3: Vec<&str> = look
                .iter()
                .map(|arg| if *arg == "k9" { "k3" } else { arg })
                .collect();
            grant.send(written(&["k3"])).ok().unwrap();
            reads(&mut requests, &[&of_k3], &[strange]).await;
            ended(&mut requests, false).await;
            grant.send(written(&["k9"])).ok().unwrap();
            reads(&mut requests, &[look], &[found]).await;
            let type_of_k3 = held_reads(&mut requests, &[&["TYPE", "k3"]]).await;
            acl.changed();
            let string = Bytes::from_static(b"+string\r\n");
            type_of_k3.reply.send(Ok(vec![string])).unwrap();
            reads(&mut requests, &[look], &[found]).await;
            acl_read(&mut requests, &user, &facts).await;
            let Request::AclRead { reply, .. } = request(&mut requests).await else {
                panic!("expected the check of the permissions");
            };
            reply.send(refused.clone().into()).unwrap();
            ended(&mut requests, true).await;
            assert!(wire.response().await.starts_with(b"-NOPERM"));
        }
    }

    /// a pop of many keys behind an earlier waiter: at its timeout it looks at the keys that one goes
    /// first at, and then at the full one of them only
    #[tokio::test]
    async fn a_pop_of_many_keys_behind_another_one_looks_at_the_keys_it_waits_its_turn_for() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let keys = many();
        with_a_stopped_clock(async {
            let line = ["BLPOP"].into_iter().chain(keys.iter().map(|k| &k[..]));
            let line: Vec<&str> = line.chain(["0.001"]).collect();
            wire.send(&line).await;
            check(&mut requests, &OK).await;
            let (_, grant) = registration(&mut requests).await;
            let own = keys
                .iter()
                .filter(|key| !["k3", "k600"].contains(&&key[..]));
            grant
                .send(freed(&own.map(|key| &key[..]).collect::<Vec<_>>()))
                .ok()
                .unwrap();
            // it reads on for longer than the first try may take: each portion has its time
            for portion in keys.chunks(PORTION) {
                let names: Vec<[&str; 2]> = portion.iter().map(|key| ["TYPE", key]).collect();
                let names: Vec<&[&str]> = names.iter().map(|argv| &argv[..]).collect();
                let look = held_reads(&mut requests, &names).await;
                pass(FIRST_TRY * 3 / 4).await;
                let none = Bytes::from_static(b"+none\r\n");
                look.reply.send(Ok(vec![none; names.len()])).unwrap();
            }
            ended(&mut requests, false).await;
            types(&mut requests, &[("k3", "none"), ("k600", "list")]).await;
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k600", "list")]).await;
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k600", "none")]).await;
            types(&mut requests, &[("k3", "list")]).await;
            // the pop of the key freed is taken back: that key counts as well
            let turn = Grant {
                freed: Keys::Of(bytes(&["k3"]).into_iter().collect()),
                ..written(&["k3"])
            };
            grant.send(turn).ok().unwrap();
            types(&mut requests, &[("k3", "list")]).await;
            let BlockRequest::Pop { reply, .. } = blocking(&mut requests).await else {
                panic!("expected a pop");
            };
            reply.send(Bytes::from_static(AGAIN)).unwrap();
            pass(FIRST_TRY).await;
            types(&mut requests, &[("k3", "list")]).await;
            grant.send(written(&["k3"])).ok().unwrap();
            types(&mut requests, &[("k3", "list")]).await;
            pops(&mut requests, "k3", ELEMENT).await;
            ended(&mut requests, true).await;
            assert_eq!(wire.response().await, ELEMENT);
        })
        .await;
    }

    /// a timeout that passes while a waiter of many keys waits for the looks of others hides no element
    /// from it, as long as they go on
    #[tokio::test]
    async fn a_timeout_does_not_count_while_the_looks_of_others_go_on() {
        let keys = many();
        let all = || Grant {
            freed: Keys::default(),
            written: Keys::All,
        };
        /// answers the look at this key and those behind it, one of which is a list
        fn answer(look: ReadBatch, first: &str, list: &str) {
            assert_eq!(look.reads[0].1[1], first.as_bytes());
            let found = |(_, argv): &(bool, Vec<Bytes>)| match argv[1] == list.as_bytes() {
                true => Bytes::from_static(b"+list\r\n"),
                false => Bytes::from_static(b"+none\r\n"),
            };
            let types = look.reads.iter().map(found).collect();
            look.reply.send(Ok(types)).unwrap();
        }
        // the timeout passes in the queue; in its own look, once the others have left; or while they hang
        for (goes_on, leave) in [(true, false), (true, true), (false, false)] {
            let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
            let mut others = vec![
                wire.another(&mut requests).await,
                wire.another(&mut requests).await,
            ];
            with_a_stopped_clock(async {
                let grant = parked(&mut wire, &mut requests, &keys, "0.15").await;
                let mut before = Vec::new();
                for (other, name) in others.iter_mut().zip(["a", "b"]) {
                    let keys: Vec<String> = keys.iter().map(|key| format!("{name}{key}")).collect();
                    before.push(parked(other, &mut requests, &keys, "0").await);
                }
                for grant in before.iter().chain([&grant]) {
                    grant.send(all()).ok().unwrap();
                    pass(Duration::ZERO).await;
                }
                let mut held = look(&mut requests).await;
                if goes_on {
                    for key in ["ak0", "bk0"] {
                        if leave {
                            pass(FIRST_TRY / 2).await;
                            drop(others.remove(0));
                            ended(&mut requests, true).await;
                        } else {
                            pass(FIRST_TRY * 3 / 4).await;
                            answer(held, key, "");
                        }
                        held = look(&mut requests).await;
                    }
                    pass(FIRST_TRY * 3 / 4).await;
                    answer(held, "k0", "k5");
                    // the first one reads on beside the pop
                    let mut looks = Vec::new();
                    let reply = loop {
                        match blocking(&mut requests).await {
                            BlockRequest::Reads { batch, .. } => looks.push(batch),
                            BlockRequest::Pop { start, reply, .. } => {
                                start.send(()).unwrap();
                                break reply;
                            }
                            _ => panic!("expected a pop"),
                        }
                    };
                    reply.send(Bytes::from_static(ELEMENT)).unwrap();
                    assert_eq!(wire.response().await, ELEMENT);
                } else {
                    pass(FIRST_TRY * 2).await;
                    ended(&mut requests, true).await;
                    assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
                }
            })
            .await;
            tokio::time::resume();
        }
    }

    /// answers a look: nothing is there
    fn finds_nothing(look: ReadBatch) {
        let none = |(_, argv): &(bool, Vec<Bytes>)| match argv[0] == b"TYPE"[..] {
            true => Bytes::from_static(b"+none\r\n"),
            false => Bytes::from_static(b"*-1\r\n"),
        };
        let frames = look.reads.iter().map(none).collect();
        look.reply.send(Ok(frames)).unwrap();
    }

    /// a write to a whole database makes every waiter look at all its keys. together they read one portion
    /// at a time, counted by the keys or by the bytes of their names, however few each of them has, one
    /// waiter after the other, and the store serves the others in between. short looks, and those of a
    /// command that arrives, wait for nobody
    #[tokio::test]
    async fn the_looks_of_a_node_take_one_portion_together() {
        let long = "n".repeat(PORTION_BYTES / 2);
        for (command, keys, name, clients, at_once) in [
            ("BLPOP", PORTION * 2, "k", 2, 1),
            ("XREAD", PORTION * 2, "k", 2, 1),
            ("BLPOP", 128, "k", 5, 4),
            ("XREAD", 128, "k", 5, 4),
            // the type of it, and the read
            ("XREAD", 1, &long, 2, 1),
            ("BLPOP", 1, "k", 5, 5),
        ] {
            let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
            let mut wires = Vec::new();
            let mut grants = Vec::new();
            for client in 0..clients {
                let mut wire = wire.another(&mut requests).await;
                let keys: Vec<String> = (0..keys).map(|i| format!("{client}-{i}{name}")).collect();
                grants.push(if command == "XREAD" {
                    let streams: Vec<&str> = keys.iter().map(|key| &key[..]).collect();
                    let ids = vec!["5-1"; streams.len()];
                    parked_reader(&mut wire, &mut requests, &streams, &ids).await
                } else {
                    parked(&mut wire, &mut requests, &keys, "0").await
                });
                wires.push(wire);
            }
            for grant in &grants {
                let all = Grant {
                    freed: Keys::default(),
                    written: Keys::All,
                };
                grant.send(all).ok().unwrap();
            }
            let mut looks = Vec::new();
            for _ in 0..at_once {
                looks.push(look(&mut requests).await);
            }
            let more = timeout(Duration::from_millis(100), requests.recv()).await;
            assert!(more.is_err(), "more looks at once: {command} of {keys}");
            let arrived = parked(&mut wire, &mut requests, &many(), "0").await;
            arrived.send(written(&["k9"])).ok().unwrap();
            types(&mut requests, &[("k9", "none")]).await;
            ended(&mut requests, false).await;
            // the names begin with the number of the client
            let client = |look: &ReadBatch| {
                let mut args = look.reads[0].1.iter();
                args.find(|arg| arg.contains(&b'-')).unwrap()[0]
            };
            let mut order: Vec<u8> = looks.iter().map(client).collect();
            looks.into_iter().for_each(finds_nothing);
            let mut waiting = 0;
            while waiting < clients {
                match blocking(&mut requests).await {
                    BlockRequest::Reads { batch, .. } => {
                        order.push(client(&batch));
                        finds_nothing(batch);
                    }
                    BlockRequest::EndTurn(_) => waiting += 1,
                    _ => panic!("expected looks and their ends"),
                }
            }
            let in_turn = order.windows(2).all(|two| two[0] != two[1]);
            assert!(in_turn, "{command} of {keys}: {order:?}");
        }
    }

    /// a look that the node refused, fenced or LOADING, leaves its room to the others until it is tried again
    #[tokio::test]
    async fn a_refused_look_does_not_hold_up_the_looks_of_others() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let mut other = wire.another(&mut requests).await;
        with_a_stopped_clock(async {
            let others: Vec<String> = many().iter().map(|key| format!("other-{key}")).collect();
            let grants = [
                parked(&mut wire, &mut requests, &many(), "0").await,
                parked(&mut other, &mut requests, &others, "0").await,
            ];
            for grant in &grants {
                let all = Grant {
                    freed: Keys::default(),
                    written: Keys::All,
                };
                grant.send(all).ok().unwrap();
                pass(Duration::ZERO).await;
            }
            let first = look(&mut requests).await;
            assert_eq!(first.reads[0].1[1], "k0");
            first.reply.send(Err(LOADING.into())).unwrap();
            let second = look(&mut requests).await;
            assert_eq!(second.reads[0].1[1], "other-k0");
        })
        .await;
    }

    /// the reads that answer them count with their streams, too: a write to a whole database can bring
    /// every reader entries in all of its streams
    #[tokio::test]
    async fn the_answers_of_wide_readers_go_one_after_the_other() {
        const ENTRY: Bytes = Bytes::from_static(b"*1\r\n*0\r\n");
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let mut other = wire.another(&mut requests).await;
        let keys = many();
        let streams: Vec<&str> = keys[..PORTION].iter().map(|key| &key[..]).collect();
        let ids = vec!["5-1"; streams.len()];
        let grants = [
            parked_reader(&mut wire, &mut requests, &streams, &ids).await,
            parked_reader(&mut other, &mut requests, &streams, &ids).await,
        ];
        for grant in &grants {
            let all = Grant {
                freed: Keys::default(),
                written: Keys::All,
            };
            grant.send(all).ok().unwrap();
        }
        for _ in &grants {
            let look = look(&mut requests).await;
            look.reply.send(Ok(vec![ENTRY; PORTION])).unwrap();
        }
        let answer = look(&mut requests).await;
        assert_eq!(answer.reads.len(), 1, "one read of all of them");
        let more = timeout(Duration::from_millis(100), requests.recv()).await;
        assert!(more.is_err(), "two answers at once");
        answer.reply.send(Ok(vec![ENTRY])).unwrap();
        ended(&mut requests, true).await;
        let answer = look(&mut requests).await;
        answer.reply.send(Ok(vec![ENTRY])).unwrap();
        ended(&mut requests, true).await;
        assert_eq!(wire.response().await, ENTRY);
        assert_eq!(other.response().await, ENTRY);
    }

    /// a written key wakes two pops at most, so the look of a pop at its other keys for it waits for
    /// nobody. when the timeouts of many have passed, their looks go in turn as those after a write to the
    /// whole database
    #[tokio::test]
    async fn the_look_of_a_pop_for_a_written_key_waits_for_nobody() {
        for (timeout_s, at_once) in [("0", 6), ("0.15", 4)] {
            let (wire, mut requests) = Wire::start(Mode::Quorum).await;
            let mut wires = Vec::new();
            for _ in 0..6 {
                wires.push(wire.another(&mut requests).await);
            }
            with_a_stopped_clock(async {
                let mut grants = Vec::new();
                for (client, wire) in wires.iter_mut().enumerate() {
                    let keys: Vec<String> = (0..128).map(|i| format!("{client}-{i}")).collect();
                    let mut line = vec!["BLPOP"];
                    line.extend(keys.iter().map(|key| &key[..]));
                    line.push(timeout_s);
                    wire.send(&line).await;
                    check(&mut requests, &OK).await;
                    let (_, grant) = registration(&mut requests).await;
                    let behind_another = Grant {
                        freed: Keys::default(),
                        written: Keys::All,
                    };
                    grant.send(behind_another).ok().unwrap();
                    nothing(&mut requests, &keys).await;
                    ended(&mut requests, false).await;
                    grants.push(grant);
                }
                if timeout_s == "0" {
                    let mut first = Vec::new();
                    for (client, grant) in grants.iter().enumerate() {
                        let key = format!("{client}-7");
                        let own = Grant {
                            freed: Keys::Of(bytes(&[&key]).into_iter().collect()),
                            ..written(&[&key])
                        };
                        grant.send(own).ok().unwrap();
                        first.push(held_reads(&mut requests, &[&["TYPE", &key]]).await);
                    }
                    for look in first {
                        let list = Bytes::from_static(b"+list\r\n");
                        look.reply.send(Ok(vec![list])).unwrap();
                    }
                } else {
                    pass(Duration::from_millis(200)).await;
                }
                let mut looks = Vec::new();
                for _ in 0..at_once {
                    looks.push(look(&mut requests).await);
                }
                let whole = looks.iter().all(|look| look.reads.len() == 128);
                assert!(whole, "looks at all the keys");
                pass(Duration::ZERO).await;
                assert!(requests.try_recv().is_err(), "more looks at once");
            })
            .await;
            tokio::time::resume();
        }
    }

    /// any number of readers can wait for one stream, so what one of them reads for a written stream does
    /// not follow the number of the others it waits on, unless they are few
    #[tokio::test]
    async fn an_xread_reads_all_its_streams_for_a_written_one_only_if_they_are_few() {
        let names: Vec<String> = (0..=FEW_STREAMS).map(|i| format!("s{i}")).collect();
        let names: Vec<&str> = names.iter().map(|name| &name[..]).collect();
        for streams in [&names[..FEW_STREAMS], &names] {
            let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
            let ids = vec!["5-1"; streams.len()];
            let grant = parked_reader(&mut wire, &mut requests, streams, &ids).await;
            grant.send(written(&["s3"])).ok().unwrap();
            let all = [&["XREAD", "STREAMS"], streams, &ids].concat();
            let look: &[&[&str]] = if streams.len() == FEW_STREAMS {
                &[&["TYPE", "s3"], &all]
            } else {
                &[&["XREAD", "COUNT", "1", "STREAMS", "s3", "5-1"]]
            };
            let nothing = [b"+stream\r\n".as_slice(), b"*-1\r\n"];
            reads(&mut requests, look, &nothing[2 - look.len()..]).await;
            ended(&mut requests, false).await;
        }
    }

    /// the permissions of a command that arrives are those of the ACL before the check of them, too
    #[tokio::test]
    async fn an_acl_change_during_the_check_on_arrival_is_not_lost() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        let user = ["ACL", "GETUSER", "vr:default"];
        let dryrun = ["ACL", "DRYRUN", "vr:default", "BLPOP", "k", "0"];
        let facts = getuser(&["on", "nopass"], "+blpop", "~k");
        wire.send(&["BLPOP", "k", "0"]).await;
        sign_in_read(&mut requests, &user, &facts).await;
        let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
            panic!("expected the check of the command");
        };
        assert_eq!(argv, bytes(&dryrun));
        acl.changed();
        reply.send(OK).unwrap();
        check(&mut requests, &OK).await;
        let (_, grant) = registration(&mut requests).await;
        grant.send(freed(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "list")]).await;
        // checked again before the pop
        acl_read(&mut requests, &user, &facts).await;
        acl_read(&mut requests, &dryrun, &OK).await;
        let BlockRequest::Pop { judged, .. } = blocking(&mut requests).await else {
            panic!("expected a pop");
        };
        assert_eq!(judged, acl.generation());
    }

    /// the permissions of a waiting command are those of the ACL before the check of them: a change
    /// during the check is one the node still refuses the pop for
    #[tokio::test]
    async fn an_acl_change_during_the_check_of_a_waiter_is_not_lost() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        let grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        acl.changed();
        let checked = acl.generation();
        grant.send(written(&["k"])).ok().unwrap();
        types(&mut requests, &[("k", "list")]).await;
        let facts = getuser(&["on", "nopass"], "+@all", "~*");
        let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
            panic!("expected the check of the waiter");
        };
        assert_eq!(argv[1], b"GETUSER".as_slice());
        acl.changed();
        reply.send(Bytes::from(facts)).unwrap();
        let BlockRequest::Pop { judged, .. } = blocking(&mut requests).await else {
            panic!("expected a pop");
        };
        assert_eq!(judged, checked);
        assert_ne!(judged, acl.generation());
    }

    /// what the node does for the commands of a transaction, as it does it: the time of one entry
    fn prepared(commands: &[Command]) -> Duration {
        let id = valkeyraft_proto::EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let runs = (0..5).map(|_| {
            let commands = commands.to_vec();
            let at = std::time::Instant::now();
            crate::proposal::prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, commands).unwrap();
            at.elapsed()
        });
        runs.min().unwrap()
    }

    /// the arguments of a blocking command are parsed by the task of its client and not by the node,
    /// which every client waits for: in a transaction it costs the node no more than a plain command
    /// of the same size
    #[tokio::test]
    async fn queued_blocking_commands_cost_the_node_what_plain_ones_do() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let mut cost = async |line: Vec<&str>, n: usize| {
            wire.begin().await;
            for _ in 0..n {
                let queued = wire.command(&mut requests, &line).await;
                assert_eq!(queued, b"+QUEUED\r\n".as_slice());
            }
            wire.send(&["EXEC"]).await;
            check(&mut requests, &OK).await;
            let submitted = request(&mut requests).await;
            let wide = line[0] == "XREAD";
            assert_eq!(matches!(submitted, Request::Prepared { .. }), wide);
            let submitted = match submitted {
                Request::Prepared {
                    generation,
                    retry,
                    request,
                } => {
                    assert_eq!(generation, 0, "the current ACL generation");
                    assert!(!retry.load(Ordering::Acquire));
                    *request
                }
                request => request,
            };
            let Request::Submit {
                commands,
                reply,
                applied,
                ..
            } = submitted
            else {
                panic!("expected the transaction");
            };
            assert_eq!(commands.len(), n);
            reply.send(Bytes::from_static(b"*0\r\n")).unwrap();
            applied.send(None).unwrap();
            wire.response().await;
            prepared(&commands)
        };
        let digits = format!("0.{}", "123".repeat(1701));
        assert_eq!(digits.len(), 5105);
        let blocking = cost(vec!["BLPOP", "k", &digits], 200).await;
        let plain = cost(vec!["SETRANGE", "k", "0", &digits], 200).await;
        assert!(blocking < plain * 10, "timeouts: {blocking:?}, {plain:?}");

        let pairs = |option| {
            let mut line = vec!["XREAD"];
            line.extend([option, "1"].repeat(20_000));
            line.extend(["STREAMS", "s", "0"]);
            line
        };
        let blocking = cost(pairs("BLOCK"), 1).await;
        let plain = cost(pairs("COUNT"), 1).await;
        assert!(blocking < plain * 10, "options: {blocking:?}, {plain:?}");
    }

    /// queues GET k this often and sends EXEC, up to the moment its commands are made ready for the
    /// node: the client's task lets others run between two of them, so this stops it in the middle
    async fn in_preparation(wire: &mut Wire, requests: &mut crate::api::Requests, n: usize) {
        wire.begin().await;
        for _ in 0..n {
            let queued = wire.command(requests, &["GET", "k"]).await;
            assert_eq!(queued, b"+QUEUED\r\n".as_slice());
        }
        wire.send(&["EXEC"]).await;
        check(requests, &OK).await;
        for _ in 0..n / 10 {
            tokio::task::yield_now().await;
        }
        assert!(requests.try_recv().is_err(), "still preparing");
    }

    #[tokio::test]
    async fn a_prepared_exec_rechecks_permissions_and_keeps_its_watch() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.send(&["WATCH", "watched"]).await;
        let Request::Watch { reply, .. } = request(&mut requests).await else {
            panic!("watch")
        };
        let watched = Watch {
            db: 0,
            key: Bytes::from_static(b"watched"),
            from: 7,
            seen_ms: 11,
            deadline: -1,
        };
        reply.send(Ok(vec![watched.clone()])).unwrap();
        assert_eq!(wire.response().await, OK);
        wire.begin().await;
        let mut del = vec!["DEL"];
        del.resize(160, "k");
        assert_eq!(wire.command(&mut requests, &del).await, "+QUEUED\r\n");
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        for attempt in 0..2 {
            let Request::Prepared {
                generation,
                retry,
                request: submission,
            } = request(&mut requests).await
            else {
                panic!("guarded submission")
            };
            let Request::Submit {
                watch,
                reply,
                applied,
                ..
            } = *submission
            else {
                panic!("transaction")
            };
            assert_eq!(generation, acl.generation());
            assert_eq!(watch.as_slice(), std::slice::from_ref(&watched));
            if attempt == 0 {
                acl.changed();
                retry.store(true, Ordering::Release);
                reply.send(Bytes::new()).unwrap();
                applied.send(None).unwrap();
                let facts = getuser(&["on", "nopass"], "+@all", "~*");
                acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &facts).await;
            } else {
                reply.send(Bytes::from_static(b"*1\r\n:0\r\n")).unwrap();
                applied.send(Some(8)).unwrap();
            }
        }
        assert_eq!(wire.response().await, "*1\r\n:0\r\n");
    }

    /// the permissions of a transaction are judged before its commands are made ready, which takes
    /// longer the larger it is: an ACL change of that time is not missed
    #[tokio::test]
    async fn an_acl_change_while_a_transaction_is_prepared_is_judged() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        in_preparation(&mut wire, &mut requests, 300).await;
        acl.changed();
        let facts = getuser(&["on", "nopass"], "+@all -get", "~*");
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &facts).await;
        acl_read(
            &mut requests,
            &["ACL", "DRYRUN", "vr:default", "GET", "k"],
            &denied("User vr:default has no permissions to run the 'get' command"),
        )
        .await;
    }

    /// the same for a change while the permissions themselves are judged
    #[tokio::test]
    async fn an_acl_change_while_a_transaction_is_judged_is_judged_too() {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.begin().await;
        wire.command(&mut requests, &["GET", "k"]).await;
        acl.changed();
        wire.send(&["EXEC"]).await;
        let user = ["ACL", "GETUSER", "vr:default"];
        let facts = getuser(&["on", "nopass"], "-@all +get +exec", "~k");
        let dryrun = ["ACL", "DRYRUN", "vr:default", "GET", "k"];
        let mut judged = 0;
        loop {
            match request(&mut requests).await {
                Request::Check(reply) => reply.send(OK).unwrap(),
                Request::AclRead { argv, reply, .. } if argv == bytes(&user) => {
                    reply.send(Bytes::from(facts.clone())).unwrap();
                }
                Request::AclRead { argv, reply, .. } => {
                    if argv == bytes(&dryrun) {
                        judged += 1;
                        if judged == 1 {
                            acl.changed();
                        }
                    }
                    reply.send(OK).unwrap();
                }
                Request::Submit { .. } => break,
                _ => panic!("an unexpected request"),
            }
        }
        assert_eq!(judged, 2);
    }

    /// a connection that ends while its transaction is prepared proposes nothing
    #[tokio::test]
    async fn a_connection_that_ends_during_the_preparation_proposes_nothing() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        in_preparation(&mut wire, &mut requests, 300).await;
        drop(wire);
        let next = timeout(WAIT, requests.recv()).await.expect("the end");
        assert!(next.is_none(), "a request of a connection that is gone");
    }

    /// an argument error is the reply however long permission and admission take: no timeout runs
    /// for a command that cannot block
    #[tokio::test]
    async fn an_argument_error_does_not_time_out() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        for (args, want) in [
            (
                ["XREAD", "BLOCK", "1", "STREAMS", "s"].as_slice(),
                b"-ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.\r\n".as_slice(),
            ),
            (&["XREAD", "BLOCK", "1", "COUNT", "x", "STREAMS", "s", "0"], b"-ERR value is not an integer or out of range\r\n"),
            (&["BLPOP", "k", "-1"], b"-ERR timeout is negative\r\n"),
        ] {
            wire.send(args).await;
            let (Request::Check(admission) | Request::CheckWrite(admission)) = request(&mut requests).await else {
                panic!("expected admission");
            };
            // longer than any command has whatever its timeout
            sleep(FIRST_TRY * 2).await;
            admission.send(OK).unwrap();
            assert_eq!(wire.response().await, want, "{args:?}");
        }
    }

    /// the buffer behind a waiting command is full: its client's close still ends the wait, without
    /// a busy loop over the data nobody reads
    #[tokio::test]
    async fn a_client_that_left_behind_a_full_buffer_deregisters() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let _grant = registered(&mut wire, &mut requests, &["BLPOP", "k", "0"]).await;
        types(&mut requests, &[("k", "none")]).await;
        ended(&mut requests, false).await;
        // more than the buffer takes; the kernel holds the rest. linux has room for about 45 KB there, and behind
        // more than that the close would wait
        let pipelined = vec![b'x'; MAX_REQUEST_BYTES + 10_000];
        timeout(WAIT, wire.stream.write_all(&pipelined))
            .await
            .unwrap()
            .unwrap();
        assert!(
            timeout(Duration::from_millis(200), requests.recv())
                .await
                .is_err(),
            "unread data is not a close"
        );
        wire.stream.shutdown().await.unwrap();
        ended(&mut requests, true).await;
    }

    /// a client whose host vanished sends no close: the kernel asks for it, as valkey has it do
    #[tokio::test]
    async fn connections_are_probed_while_they_are_idle() {
        use rustix::net::sockopt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        set_keepalive(&stream).unwrap();
        assert!(sockopt::socket_keepalive(&stream).unwrap());
        assert_eq!(sockopt::tcp_keepidle(&stream).unwrap(), KEEPALIVE);
        assert_eq!(sockopt::tcp_keepintvl(&stream).unwrap(), KEEPALIVE / 3);
        assert_eq!(sockopt::tcp_keepcnt(&stream).unwrap(), 3);
    }

    /// WAIT counts from the connection's last write; RING SYNC orders the
    /// connection but writes nothing (the node reports no slot for it)
    #[tokio::test]
    async fn wait_counts_from_the_last_write_not_a_barrier() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        for (args, slot) in [
            (["SET", "k", "v"].as_slice(), Some(5)),
            (["RING", "SYNC"].as_slice(), None),
        ] {
            wire.send(args).await;
            if args[0] == "RING" {
                check(&mut requests, &OK).await;
            }
            let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
                panic!("expected a submission");
            };
            reply.send(OK).unwrap();
            applied.send(slot).unwrap();
            assert_eq!(wire.response().await, OK);
        }
        wire.send(&["WAIT", "0", "0"]).await;
        check(&mut requests, &OK).await;
        let BlockRequest::Replicas { since, reply } = blocking(&mut requests).await else {
            panic!("expected a replica count");
        };
        assert_eq!(since, Some(5));
        reply.send(Ok(1)).unwrap();
        assert_eq!(wire.response().await, b":1\r\n".as_slice());
    }

    /// WAIT polls the other nodes until enough applied the connection's last write
    #[tokio::test]
    async fn wait_answers_when_enough_nodes_applied() {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        wire.send(&["WAIT", "2", "0"]).await;
        check(&mut requests, &OK).await;
        for count in [0, 1, 2] {
            let BlockRequest::Replicas { since: None, reply } = blocking(&mut requests).await
            else {
                panic!("expected a replica count without a write");
            };
            reply.send(Ok(count)).unwrap();
        }
        assert_eq!(wire.response().await, b":2\r\n".as_slice());
        let started = Instant::now();
        wire.send(&["WAIT", "3", "100"]).await;
        check(&mut requests, &OK).await;
        let answer = async {
            loop {
                if let Request::Blocking(BlockRequest::Replicas { reply, .. }) =
                    request(&mut requests).await
                {
                    // at its deadline WAIT drops the question that it has just sent
                    drop(reply.send(Ok(1)));
                }
            }
        };
        tokio::select! {
            () = answer => unreachable!(),
            reply = wire.response() => assert_eq!(reply, b":1\r\n".as_slice()),
        }
        assert!(started.elapsed() >= Duration::from_millis(100));
    }
}

/// decisions B4: a subscription opens its pinned connection under a store fence, whose refusal
/// (LOADING, the pinned bound) is the reply; inside MULTI the subscribe family is refused at queue
/// time
#[tokio::test]
async fn subscribe_needs_a_fence_and_is_refused_inside_multi() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    for refusal in [LOADING, crate::pinned::PINNED_FULL] {
        wire.send(&["SUBSCRIBE", "c"]).await;
        let Request::Fence {
            script: None,
            open: Some(crate::pinned::OpenPin { resp3: false, .. }),
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected a fence that opens a pinned connection");
        };
        assert!(reply.send(Err(Bytes::from_static(refusal))).is_ok());
        assert_eq!(wire.response().await, refusal);
    }
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["SUBSCRIBE", "c"]).await,
        b"-ERR command inside MULTI is not supported\r\n".as_slice()
    );
    assert!(
        wire.command(&mut requests, &["EXEC"])
            .await
            .starts_with(b"-EXECABORT")
    );
}

/// an UNSUBSCRIBE form without a subscription takes no store turn and no pinned
/// connection; it is admitted like any local command
#[tokio::test]
async fn unsubscribe_without_a_subscription_needs_no_fence() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    wire.send(&["UNSUBSCRIBE"]).await;
    check(&mut requests, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    assert_eq!(
        wire.command(&mut requests, &["PUNSUBSCRIBE", "p"]).await,
        b"*3\r\n$12\r\npunsubscribe\r\n$1\r\np\r\n:0\r\n".as_slice()
    );
}

/// an ACL entry applied between the permission check of a SUBSCRIBE and its store turn: the
/// permission is judged again before anything is subscribed, and never while the turn is held
#[tokio::test]
async fn subscribe_is_judged_again_after_an_acl_change() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["SUBSCRIBE", "c"]).await;
    let Request::Fence { reply, .. } = request(&mut requests).await else {
        panic!("expected a fence");
    };
    acl.changed();
    let (release, mut released) = oneshot::channel();
    let fence = Fence {
        _release: release,
        script_sha: None,
        read_generation: 0,
        deadline: Instant::now() + WAIT,
        pin: None,
    };
    assert!(reply.send(Ok(fence)).is_ok());
    let get = ["ACL", "GETUSER", "vr:default"];
    let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
        panic!("expected the permission check again");
    };
    assert_eq!(
        released.try_recv(),
        Err(oneshot::error::TryRecvError::Closed),
        "the store waits while the permission is judged"
    );
    let restricted = getuser(&["on", "nopass"], "-@all +subscribe", "~*");
    answer_acl_read(argv, reply, &get, &restricted);
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:default", "SUBSCRIBE", "c"],
        &denied("User vr:default has no permissions to access the 'c' channel"),
    )
    .await;
    assert_eq!(
        wire.response().await,
        b"-NOPERM No permissions to access a channel\r\n".as_slice()
    );
}

/// subscribes a RESP3 connection on a fake backend
async fn subscribed(wire: &mut Wire, requests: &mut crate::api::Requests) -> Fake {
    subscribed_among(&Arc::new(Subscribers::new(0)), wire, requests).await
}

async fn subscribed_among(
    all: &Arc<Subscribers>,
    wire: &mut Wire,
    requests: &mut crate::api::Requests,
) -> Fake {
    subscribing(all, wire, requests, false).await
}

/// `muted`: the backend confirms the subscription, and the command that asked for it is never done
async fn subscribing(
    all: &Arc<Subscribers>,
    wire: &mut Wire,
    requests: &mut crate::api::Requests,
    muted: bool,
) -> Fake {
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    wire.send(&["SUBSCRIBE", "c"]).await;
    let fake = open_test_pin_with_mute(requests, all, muted).await;
    assert_eq!(wire.response().await, CONFIRMED);
    fake
}

async fn open_test_pin(requests: &mut crate::api::Requests, all: &Arc<Subscribers>) -> Fake {
    open_test_pin_with_mute(requests, all, false).await
}

async fn open_test_pin_with_mute(
    requests: &mut crate::api::Requests,
    all: &Arc<Subscribers>,
    muted: bool,
) -> Fake {
    let Request::Fence {
        open: Some(crate::pinned::OpenPin { resp3, output }),
        script: None,
        reply,
    } = request(requests).await
    else {
        panic!("expected a fence that opens a pinned connection");
    };
    let (fake, pin) = Fake::start_with_protocol(all, output, resp3).await;
    fake.mute.store(muted, Ordering::Relaxed);
    let fence = Fence {
        _release: oneshot::channel().0,
        script_sha: None,
        read_generation: 0,
        deadline: Instant::now() + WAIT,
        pin: Some(pin),
    };
    assert!(reply.send(Ok(fence)).is_ok());
    fake
}

/// what a first SUBSCRIBE produces is written while the command runs: more of it than may be held for
/// a client closes no client that reads
#[tokio::test]
async fn a_first_subscribe_is_confirmed_before_it_is_done() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let all = Arc::new(Subscribers::new(0));
    let fake = subscribing(&all, &mut wire, &mut requests, true).await;
    for _ in 0..40 {
        fake.send(message(MB));
        assert_eq!(wire.response().await.len(), message(MB).len());
    }
}

#[tokio::test]
async fn self_redirect_uses_the_same_pin_as_the_commands() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    let id = wire.command(&mut requests, &["CLIENT", "ID"]).await;
    let id = valkeyraft_resp::parse_int(&id).unwrap().to_string();
    wire.send(&["CLIENT", "TRACKING", "ON", "REDIRECT", &id])
        .await;
    check(&mut requests, &OK).await;
    let _fake = open_test_pin(&mut requests, &acl.subscribers).await;
    assert_eq!(wire.response().await, OK);
    assert_eq!(
        wire.command(&mut requests, &["CLIENT", "GETREDIR"]).await,
        format!(":{id}\r\n").into_bytes()
    );
}

#[tokio::test]
async fn local_exec_upgrade_has_one_boundary() {
    for (queued, muted) in [
        (
            &[&["CLIENT", "TRACKINGINFO"][..], &["HELLO", "3"]][..],
            false,
        ),
        (
            &[&["HELLO", "3"][..], &["CLIENT", "TRACKINGINFO"]][..],
            false,
        ),
        (
            &[
                &["CLIENT", "TRACKINGINFO"][..],
                &["HELLO", "2"],
                &["HELLO", "3"],
            ][..],
            false,
        ),
        (
            &[&["CLIENT", "TRACKINGINFO"][..], &["HELLO", "3"]][..],
            true,
        ),
    ] {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.send(&["CLIENT", "TRACKING", "ON"]).await;
        check(&mut requests, &OK).await;
        let fake = open_test_pin(&mut requests, &acl.subscribers).await;
        assert_eq!(wire.response().await, OK);

        if muted {
            wire.send(&["CLIENT", "REPLY", "OFF"]).await;
            wire.send(&["MULTI"]).await;
        } else {
            wire.begin().await;
        }
        for command in queued {
            wire.send(command).await;
            check(&mut requests, &OK).await;
            if !muted {
                assert_eq!(wire.response().await, b"+QUEUED\r\n"[..]);
            }
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        let Request::Fence {
            script: None,
            open: None,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected the tracking snapshot fence");
        };
        drop(answer_monitor_fence(reply));
        if muted {
            wire.send(&["CLIENT", "REPLY", "ON"]).await;
            assert_eq!(wire.response().await, OK);
        } else {
            let exec = wire.response().await;
            let elements = split_array(&exec).unwrap();
            assert_eq!(elements.len(), queued.len());
            for (command, result) in queued.iter().zip(elements) {
                let expected = match *command {
                    ["HELLO", "3"] => b'%',
                    _ => b'*',
                };
                assert_eq!(result[0], expected);
            }
        }

        let change = Bytes::from_static(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n");
        fake.send(change.clone());
        assert_eq!(wire.response().await, change);
        wire.send(&["CLIENT", "REPLY", "SKIP"]).await;
        wire.send(&["GET", "k"]).await;
        let Request::Fence {
            script: None,
            open: None,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected the tracked read fence");
        };
        drop(answer_monitor_fence(reply));
        assert_eq!(
            wire.command(&mut requests, &["PING", "visible"]).await,
            b"$7\r\nvisible\r\n"[..],
        );
    }
}

#[tokio::test]
async fn reset_and_quit_release_subscriptions_before_their_reply() {
    for resp3 in [false, true] {
        for (command, unsubscribe) in [
            ("SUBSCRIBE", "UNSUBSCRIBE"),
            ("PSUBSCRIBE", "PUNSUBSCRIBE"),
            ("SSUBSCRIBE", "SUNSUBSCRIBE"),
        ] {
            for ending in ["RESET", "QUIT", unsubscribe] {
                let acl = Arc::new(Acl::open());
                let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
                wire.sign_in(&mut requests).await;
                if resp3 {
                    wire.send(&["HELLO", "3"]).await;
                    assert!(wire.response().await.starts_with(b"%"));
                }
                wire.send(&[command, "c"]).await;
                let fake = open_test_pin(&mut requests, &acl.subscribers).await;
                let confirm = wire.response().await;
                assert_eq!(confirm[0], if resp3 { b'>' } else { b'*' });

                wire.send(&[ending]).await;
                if ending == unsubscribe {
                    let Request::Fence {
                        script: None,
                        open: None,
                        reply,
                    } = request(&mut requests).await
                    else {
                        panic!("expected a final unsubscribe fence");
                    };
                    drop(answer_monitor_fence(reply));
                    assert!(wire.response().await.ends_with(b":0\r\n"));
                } else {
                    let expected = if ending == "RESET" {
                        &b"+RESET\r\n"[..]
                    } else {
                        &OK
                    };
                    assert_eq!(wire.response().await, expected);
                }
                assert_eq!(fake.available_slots(), 1);
                if ending == "RESET" {
                    wire.sign_in(&mut requests).await;
                }
            }
        }
    }
}

#[tokio::test]
async fn reset_preserves_one_ordinary_cache_reset_across_off_and_on() {
    for off_first in [false, true] {
        let acl = Arc::new(Acl::open());
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        wire.send(&["HELLO", "3"]).await;
        assert!(wire.response().await.starts_with(b"%"));
        wire.send(&["CLIENT", "TRACKING", "ON"]).await;
        check(&mut requests, &OK).await;
        let old = open_test_pin(&mut requests, &acl.subscribers).await;
        assert_eq!(wire.response().await, OK);
        wire.send(&["GET", "registered"]).await;
        let Request::Fence {
            script: None,
            open: None,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected the tracked read fence");
        };
        drop(answer_monitor_fence(reply));
        assert_eq!(wire.response().await, b"$11\r\ncache-value\r\n"[..]);
        if off_first {
            wire.send(&["CLIENT", "TRACKING", "OFF"]).await;
            check(&mut requests, &OK).await;
            let Request::Fence {
                script: None,
                open: None,
                reply,
            } = request(&mut requests).await
            else {
                panic!("expected a TRACKING OFF fence");
            };
            drop(answer_monitor_fence(reply));
            assert_eq!(wire.response().await, OK);
            assert_eq!(old.available_slots(), 1);
        }

        wire.send(&["RESET"]).await;
        assert_eq!(wire.response().await, b"+RESET\r\n"[..]);
        assert_eq!(old.available_slots(), 1);
        wire.sign_in(&mut requests).await;
        wire.send(&["HELLO", "3"]).await;
        assert!(wire.response().await.starts_with(b"%"));
        assert!(
            wire.command(
                &mut requests,
                &["CLIENT", "TRACKING", "ON", "OPTIN", "OPTOUT"]
            )
            .await
            .starts_with(b"-ERR")
        );
        wire.send(&["CLIENT", "TRACKING", "ON"]).await;
        check(&mut requests, &OK).await;
        let _new = open_test_pin(&mut requests, &acl.subscribers).await;
        assert_eq!(wire.response().await, OK);
        assert_eq!(
            wire.response().await,
            b">2\r\n$10\r\ninvalidate\r\n_\r\n"[..]
        );
        assert_eq!(
            wire.command(&mut requests, &["PING"]).await,
            b"+PONG\r\n"[..]
        );
    }
}

#[tokio::test]
async fn tracking_keeps_its_pin_after_the_last_unsubscribe_until_reset_inside_multi() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["HELLO", "3"]).await;
    assert!(wire.response().await.starts_with(b"%"));
    wire.send(&["CLIENT", "TRACKING", "ON"]).await;
    check(&mut requests, &OK).await;
    let fake = open_test_pin(&mut requests, &acl.subscribers).await;
    assert_eq!(wire.response().await, OK);
    for subscription in ["SUBSCRIBE", "UNSUBSCRIBE", "SUBSCRIBE"] {
        wire.send(&[subscription, "c"]).await;
        let Request::Fence {
            script: None,
            open: None,
            reply,
        } = request(&mut requests).await
        else {
            panic!("expected the existing tracking pin");
        };
        drop(answer_monitor_fence(reply));
        assert!(wire.response().await.starts_with(b">"));
        assert_eq!(fake.available_slots(), 0);
    }
    wire.begin().await;
    let frame = message(1);
    fake.send(frame.clone());
    assert_eq!(wire.response().await, frame);
    wire.send(&["RESET"]).await;
    assert_eq!(wire.response().await, b"+RESET\r\n"[..]);
    assert_eq!(fake.available_slots(), 1);
    wire.sign_in(&mut requests).await;
}

#[tokio::test]
async fn an_authenticated_client_controls_its_replies_while_backend_facts_are_unavailable() {
    let cases: &[(&[&[&str]], &[u8])] = &[
        (
            &[&["CLIENT", "REPLY", "SKIP"], &["PING", "a"], &["PING", "b"]],
            LOADING,
        ),
        (
            &[
                &["CLIENT", "REPLY", "OFF"],
                &["SET", "k", "one"],
                &["SET", "k", "two"],
                &["CLIENT", "REPLY", "ON"],
            ],
            b"+OK\r\n",
        ),
        (
            &[&["CLIENT", "REPLY", "SKIP"], &["RESET"], &["RESET"]],
            b"+RESET\r\n",
        ),
        (&[&["CLIENT", "REPLY", "ON"]], b"+OK\r\n"),
    ];
    for mode in [Mode::Quorum, Mode::Full] {
        for (commands, expected) in cases {
            let acl = Arc::new(Acl::open());
            let (mut wire, mut requests) = Wire::start_with(mode, acl.clone()).await;
            wire.sign_in(&mut requests).await;
            if *commands == [&["CLIENT", "REPLY", "ON"]] {
                wire.send(&["CLIENT", "REPLY", "OFF"]).await;
                wire.send(&["PING", "already-muted"]).await;
                check(&mut requests, &OK).await;
            }
            acl.changed();
            // the idle user check sees the same unavailable store as the next command
            facts_unavailable(&mut requests).await;
            for command in *commands {
                wire.send(command).await;
                if *command != ["RESET"] {
                    facts_unavailable(&mut requests).await;
                }
            }
            wire.send(&["QUIT"]).await;
            assert_eq!(wire.response().await.as_ref(), *expected);
            assert_eq!(wire.response().await, OK);
        }
    }
}

async fn facts_unavailable(requests: &mut crate::api::Requests) {
    acl_read(requests, &["ACL", "GETUSER", "vr:default"], LOADING).await;
}

#[tokio::test]
async fn unavailable_reply_control_does_not_skip_sign_in_or_transaction_admission() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.send(&["CLIENT", "REPLY", "SKIP"]).await;
    facts_unavailable(&mut requests).await;
    assert_eq!(wire.response().await, LOADING);
    wire.sign_in(&mut requests).await;
    wire.begin().await;
    let refused = wire
        .command(&mut requests, &["CLIENT", "REPLY", "SKIP"])
        .await;
    assert!(refused.starts_with(b"-ERR Command 'client|reply'"));
    assert!(
        wire.command(&mut requests, &["EXEC"])
            .await
            .starts_with(b"-EXECABORT")
    );
    wire.begin().await;
    acl.changed();
    facts_unavailable(&mut requests).await;
    wire.send(&["CLIENT", "REPLY", "SKIP"]).await;
    facts_unavailable(&mut requests).await;
    assert_eq!(wire.response().await, LOADING);
    wire.send(&["RESET"]).await;
    assert_eq!(wire.response().await, b"+RESET\r\n"[..]);
}

/// what a subscribed connection answers without the store still needs the node's
/// admission
#[tokio::test]
async fn a_subscribed_connection_passes_the_admission_check() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let _fake = subscribed(&mut wire, &mut requests).await;
    wire.send(&["PING"]).await;
    check(&mut requests, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    wire.send(&["UNSUBSCRIBE"]).await;
    let Request::Fence {
        script: None,
        open: None,
        reply,
    } = request(&mut requests).await
    else {
        panic!("expected a store turn");
    };
    assert!(reply.send(Err(Bytes::from_static(FENCED))).is_ok());
    assert_eq!(wire.response().await, FENCED);
    // the RESP2 subscribed state: its refusal is behind the check too
    wire.send(&["HELLO", "2"]).await;
    assert!(wire.response().await.starts_with(b"*14"));
    wire.send(&["GET", "k"]).await;
    check(&mut requests, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
}

/// the pinned connection is lost while a write of its client is applied. the client gets
/// the reply it is owed, then the connection closes
#[tokio::test]
async fn a_lost_pinned_connection_does_not_lose_the_reply_of_a_write() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let fake = subscribed(&mut wire, &mut requests).await;
    wire.send(&["PUBLISH", "c", "m"]).await;
    let Request::Submit {
        reply,
        applied,
        boundary: Some(_),
        ..
    } = request(&mut requests).await
    else {
        panic!("expected a write with a boundary");
    };
    drop(fake);
    tokio::time::sleep(Duration::from_millis(50)).await;
    reply.send(Bytes::from_static(b":1\r\n")).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b":1\r\n".as_slice());
    assert_eq!(
        wire.stream.read_u8().await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

/// a write of a subscribed client on its way: its boundary and how to answer it
async fn publish(
    wire: &mut Wire,
    requests: &mut crate::api::Requests,
) -> (Boundary, impl FnOnce() + use<>) {
    publish_for(wire, requests, Bytes::from_static(b":1\r\n")).await
}

async fn publish_for(
    wire: &mut Wire,
    requests: &mut crate::api::Requests,
    answered: Bytes,
) -> (Boundary, impl FnOnce() + use<>) {
    wire.send(&["PUBLISH", "c", "m"]).await;
    let Request::Submit {
        reply,
        applied,
        boundary: Some(boundary),
        ..
    } = request(requests).await
    else {
        panic!("expected a write with a boundary");
    };
    wire.subscription = Arc::downgrade(boundary.subscription());
    let answer = || {
        reply.send(answered).unwrap();
        // a client that is gone does not wait for it
        let _ = applied.send(None);
    };
    (boundary, answer)
}

const MB: usize = 1024 * 1024;

/// waits until more than `bytes` have arrived, so that the frame behind them is begun. that a message
/// is counted does not show it: it is counted before it is read
async fn begun(wire: &Wire, bytes: usize) {
    let mut arrived = vec![0; bytes + 1];
    let begun = async {
        while wire.stream.peek(&mut arrived).await.unwrap() <= bytes {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(WAIT, begun).await.expect("nothing is written");
}

/// waits until the output of the pinned connection is closed
async fn closed(boundary: &Boundary) {
    let closed = timeout(WAIT, boundary.subscription().output.closed());
    closed.await.expect("the pinned connection closes");
}

/// a subscriber that holds too much is closed while a write of it is applied. it still gets
/// the message that was half written and the reply, then the end: no reply of an applied write is lost
#[tokio::test]
async fn a_client_closed_for_its_size_gets_the_reply_of_its_write() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let fake = subscribed(&mut wire, &mut requests).await;
    let (boundary, answer) = publish(&mut wire, &mut requests).await;
    assert!(boundary.claim(), "the store sends the mark");
    (0..45).for_each(|_| fake.send(message(MB)));
    closed(&boundary).await;
    answer();
    let mut messages = 0;
    let reply = loop {
        let frame = wire.response().await;
        if frame != message(MB) {
            break frame;
        }
        messages += 1;
    };
    assert_eq!(reply, b":1\r\n".as_slice());
    assert!((1..45).contains(&messages), "{messages}");
    assert_eq!(wire.stream.read(&mut [0]).await.unwrap(), 0);
}

/// a client that is reset and subscribes again gets what its new pinned connection has for it
#[tokio::test]
async fn a_client_subscribes_again_after_a_reset() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let _first = subscribed(&mut wire, &mut requests).await;
    wire.send(&["RESET"]).await;
    assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
    wire.sign_in(&mut requests).await;
    let second = subscribed(&mut wire, &mut requests).await;
    second.send(message(10));
    assert_eq!(wire.response().await, message(10));
}

/// a client that has its last reply, has sent more and does not close its side takes no connection from
/// the others. its socket is read out apart for a short time
#[tokio::test]
async fn a_client_that_stays_after_its_end_keeps_no_connection() {
    let (wire, _requests) = Wire::start(Mode::Quorum).await;
    let addr = wire.stream.peer_addr().unwrap();
    let end = async |request: &[u8]| {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(request).await.unwrap();
        let mut reply = Vec::new();
        let ended = client.read_to_end(&mut reply).await;
        (client, reply, ended)
    };
    let quit = b"*1\r\n$4\r\nQUIT\r\n".as_slice();
    // more than the node reads at once
    let more = [quit, &[b'x'; 32 * 1024]].concat();
    let mut stay = Vec::new();
    // none of them has to wait until RETIRE_TIME gives a connection back
    without_timers(async {
        for n in 0..MAX_CLIENTS + 10 {
            let (client, reply, ended) = end(&more).await;
            if n < MAX_RETIRING {
                assert_eq!((reply, ended.unwrap()), (OK.to_vec(), OK.len()));
            }
            stay.push(client);
        }
        assert_eq!(end(quit).await.1, OK);
    })
    .await;
    stay[0].write_all(b"x").await.unwrap();
    tokio::time::pause();
    sleep(2 * RETIRE_TIME).await;
    tokio::time::resume();
    let closed = async { while stay[0].write_all(b"x").await.is_ok() {} };
    timeout(WAIT, closed).await.expect("closed in the end");
}

/// the client beyond the limit gets valkey's error and the end of the connection, also when it has sent
/// something that nobody reads. the place of a client that leaves goes to the next one
#[tokio::test]
async fn a_client_beyond_max_clients_is_told_and_closed() {
    let (wire, _requests) = Wire::start_with(Mode::Quorum, Arc::new(Acl::open())).await;
    let addr = wire.stream.peer_addr().unwrap();
    let quit = async |request: &[u8]| {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(request).await.unwrap();
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).await.unwrap();
        reply
    };
    let mut others = Vec::new();
    for _ in 1..MAX_CLIENTS {
        others.push(TcpStream::connect(addr).await.unwrap());
    }
    let full = b"-ERR max number of clients reached\r\n";
    let served = async {
        assert_eq!(quit(b"").await, full);
        assert_eq!(quit(b"*1\r\n$4\r\nQUIT\r\n").await, full);
        let metrics = crate::metrics::text(&wire.status);
        assert!(metrics.contains("valkeyraft_clients 256\n"));
        assert!(metrics.contains("valkeyraft_clients_max 256\n"));
        assert!(metrics.contains("valkeyraft_clients_refused_total{reason=\"limit\"} 2\n"));
        others.pop();
        // the node may see the new client before the end of the old one
        while quit(b"*1\r\n$4\r\nQUIT\r\n").await != OK {}
    };
    timeout(WAIT, served).await.unwrap();
}

/// a client whose pinned connection is lost gets the reply of its write also when the node has not read
/// its next command: linux resets a connection that is closed with unread input, and what the client
/// has not received by then is gone
#[tokio::test]
async fn a_command_behind_a_write_does_not_cost_its_reply() {
    for left in [10_000, 50_000, 100_000, 200_000] {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let fake = subscribed(&mut wire, &mut requests).await;
        let (boundary, answer) = publish(&mut wire, &mut requests).await;
        wire.send(&["PING", "later"]).await;
        fake.send(message(MB));
        begun(&wire, 0).await;
        boundary.lost();
        answer();
        // the node is done with the connection while its end is still in the socket buffers
        let mut read = vec![0; message(MB).len() + 4 - left];
        wire.stream.read_exact(&mut read).await.unwrap();
        sleep(Duration::from_millis(100)).await;
        let mut end = Vec::new();
        let ended = timeout(WAIT, wire.stream.read_to_end(&mut end))
            .await
            .unwrap();
        assert!(
            end.ends_with(b"\r\n:1\r\n"),
            "{} of {left}: {ended:?}",
            end.len()
        );
        assert_eq!(ended.unwrap(), left);
    }
}

/// when the permission is revoked, the message that was half written is finished, and none of
/// those behind it follows
#[tokio::test]
async fn a_revoked_client_gets_no_message_that_was_not_begun() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let fake = subscribed(&mut wire, &mut requests).await;
    let (boundary, answer) = publish(&mut wire, &mut requests).await;
    let sent = 20;
    (0..sent).for_each(|_| fake.send(message(MB)));
    begun(&wire, 0).await;
    // each is larger than what the sockets take, so none of them is written to its end yet
    let all = FIXED + sent * (message(MB).len() + FRAME_COST);
    let counted = async {
        while boundary.subscription().account.held() < all {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(WAIT, counted).await.expect("all are counted");
    boundary.lost();
    answer();
    assert_eq!(wire.response().await, message(MB));
    assert_eq!(wire.response().await, b":1\r\n".as_slice());
}

/// a client is closed whose socket accepts no byte for WRITE_STALL while output waits for
/// it. any byte that it accepts starts the time again
#[tokio::test]
async fn a_client_that_reads_nothing_is_closed_in_time() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let fake = subscribed(&mut wire, &mut requests).await;
    let (boundary, _answer) = publish(&mut wire, &mut requests).await;
    let subscription = boundary.subscription().clone();
    let recipient = Recipient::of(&subscription);
    drop(boundary);
    // what the host may take between a byte that the socket accepts and the stopped clock
    let margin = Duration::from_secs(10);
    // nothing to write: no time runs
    tokio::time::pause();
    sleep(2 * WRITE_STALL).await;
    tokio::time::resume();

    // below the soft limit, so that only the socket counts; one message, so that a byte of it counts
    // and not its end
    fake.send(message(7 * MB));
    begun(&wire, 0).await;
    for _ in 0..2 {
        tokio::time::pause();
        sleep(WRITE_STALL - margin).await;
        tokio::time::resume();
        assert!(!subscription.output.is_closed());
        // more than the sockets hold: some of it is written now
        wire.stream.read_exact(&mut vec![0; MB]).await.unwrap();
    }
    // what is on its way may make room for a few bytes more, and each starts the time again
    tokio::time::pause();
    let closed = timeout(100 * WRITE_STALL, subscription.output.closed()).await;
    tokio::time::resume();
    closed.expect("the client reads nothing");
    closed_by_the_client_side(&subscription).await;
    recipient.settled();
}

/// once its pinned connection is closed, a client has WRITE_STALL in all for what is in hand and its
/// reply: one that reads a little now and then does not hold the memory for longer, whether the
/// connection closes before there is a reply, while a message in front of it is written, or while the
/// reply itself is
#[tokio::test]
async fn a_closed_client_that_reads_slowly_is_not_waited_for() {
    for (before, message_len, reply_len) in
        [(true, 16 * MB, 1), (false, 16 * MB, 1), (false, 1, 40 * MB)]
    {
        let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
        let fake = subscribed(&mut wire, &mut requests).await;
        let reply = super::bulk(&vec![b'r'; reply_len]);
        let (boundary, answer) = publish_for(&mut wire, &mut requests, reply).await;
        let subscription = boundary.subscription().clone();
        fake.send(message(message_len));
        begun(&wire, 0).await;
        if before {
            boundary.lost();
            answer();
        } else {
            answer();
            // the reply waits behind the message, or is begun
            sleep(Duration::from_millis(100)).await;
            if reply_len > 1 {
                begun(&wire, message(message_len).len()).await;
            }
            boundary.lost();
        }
        drop(boundary);
        for _ in 0..2 {
            sleep(Duration::from_millis(100)).await;
            assert!(subscription.account.held() > MB);
            wire.stream.read_exact(&mut vec![0; MB]).await.unwrap();
            tokio::time::pause();
            sleep(WRITE_STALL / 2 + Duration::from_secs(1)).await;
            tokio::time::resume();
        }
        closed_by_the_client_side(&subscription).await;
    }
}

/// a write that the node answers ahead of the apply: its reply, and how the node tells of the apply
async fn blind_write(
    requests: &mut crate::api::Requests,
) -> (oneshot::Sender<Bytes>, oneshot::Sender<Option<Slot>>) {
    let Request::Submit {
        reply,
        applied,
        early,
        boundary: None,
        ..
    } = request(requests).await
    else {
        panic!("expected a write");
    };
    early.store(true, Ordering::Relaxed);
    (reply, applied)
}

/// the early +OK of async mode (A1) waits for nothing of the pinned connection, whether
/// the entry is applied by the time the client's connection looks at the reply or not. the next command
/// waits for the apply, and any other reply for the barrier behind the messages before it
#[tokio::test]
async fn an_early_ok_needs_no_barrier() {
    const SET: [&str; 3] = ["SET", "k", "v"];
    let (mut wire, mut requests) = Wire::start(Mode::Async).await;
    let fake = subscribed(&mut wire, &mut requests).await;
    fake.send(message(3));
    wire.send(&SET).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a write");
    };
    applied.send(None).unwrap();
    reply.send(OK).unwrap();
    assert_eq!(wire.response().await, message(3));
    assert_eq!(wire.response().await, OK);

    fake.mute.store(true, Ordering::Relaxed);
    wire.send(&SET).await;
    let (reply, applied) = blind_write(&mut requests).await;
    reply.send(OK).unwrap();
    assert_eq!(wire.response().await, OK);
    wire.send(&SET).await;
    let next = timeout(Duration::from_millis(100), requests.recv()).await;
    assert!(next.is_err(), "the entry is not applied yet");
    applied.send(None).unwrap();
    let (reply, applied) = blind_write(&mut requests).await;
    applied.send(None).unwrap();
    reply.send(OK).unwrap();
    assert_eq!(wire.response().await, OK, "applied already");

    wire.send(&SET).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a write");
    };
    applied.send(None).unwrap();
    reply.send(OK).unwrap();
    let waits = timeout(Duration::from_millis(100), wire.stream.readable()).await;
    assert!(waits.is_err(), "not an early one");
}

/// an early +OK behind a message that the client reads slowly has WRITE_STALL in all
/// from the close of the pinned connection, as any other reply
#[tokio::test]
async fn an_early_ok_behind_a_slow_message_is_not_waited_for() {
    let (mut wire, mut requests) = Wire::start(Mode::Async).await;
    let fake = subscribed(&mut wire, &mut requests).await;
    let (boundary, answer) = publish(&mut wire, &mut requests).await;
    let subscription = boundary.subscription().clone();
    answer();
    assert_eq!(wire.response().await, b":1\r\n".as_slice());
    fake.send(message(16 * MB));
    begun(&wire, 0).await;
    wire.send(&["SET", "k", "v"]).await;
    let (reply, _applied) = blind_write(&mut requests).await;
    reply.send(OK).unwrap();
    sleep(Duration::from_millis(100)).await;
    boundary.lost();
    for _ in 0..2 {
        sleep(Duration::from_millis(100)).await;
        assert!(subscription.account.held() > MB);
        wire.stream.read_exact(&mut vec![0; MB]).await.unwrap();
        tokio::time::pause();
        sleep(WRITE_STALL / 2 + Duration::from_secs(1)).await;
        tokio::time::resume();
    }
    closed_by_the_client_side(&subscription).await;
}

/// writes to the node's end of a connection until it takes no more; how many bytes it took
async fn fill(stream: &TcpStream) -> usize {
    let mut filled = 0;
    while let Ok(writable) = timeout(Duration::from_millis(200), stream.writable()).await {
        writable.unwrap();
        filled += stream.try_write(&[0; 65536]).unwrap_or(0);
    }
    filled
}

/// the two ends of a connection whose socket takes no more, how many bytes it took, and who sees
/// whether it stays full
async fn full_socket() -> (TcpStream, TcpStream, usize, Fullness) {
    let (listener, client) = loopback().await;
    let stream = listener.accept().await.unwrap().0;
    let filled = fill(&stream).await;
    let stream = stream.into_std().unwrap();
    let second = TcpStream::from_std(stream.try_clone().unwrap()).unwrap();
    let stream = TcpStream::from_std(stream).unwrap();
    (client, stream, filled, Fullness(second))
}

/// a second handle on a full socket, with which nothing is written. the system tells it of room when it
/// tells the relay, and it keeps that, also when the relay has used the room since
struct Fullness(TcpStream);

/// the socket made room before the event that the test is about
#[derive(Clone, Copy, Debug)]
struct SetupMissed;

impl Fullness {
    /// Err when there has been room since the socket was full. to be asked without an await before the
    /// event
    fn held(self) -> Result<(), SetupMissed> {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let room = pin!(self.0.writable()).poll(&mut context).is_ready();
        // a socket that was shut down counts as writable, and is no room
        let shut = || matches!(self.0.try_write(b"0"), Err(e) if e.kind() != ErrorKind::WouldBlock);
        if room && !shut() {
            return Err(SetupMissed);
        }
        Ok(())
    }
}

/// a full socket does not stay full: seconds later the system can move its last bytes on and make room.
/// a run whose setup missed shows nothing and is tried again. the first one whose setup held decides
async fn with_a_full_socket<T: PartialEq + std::fmt::Debug>(
    want: T,
    run: impl AsyncFn() -> Result<T, SetupMissed>,
) {
    for _ in 0..5 {
        if let Ok(got) = run().await {
            return assert_eq!(got, want);
        }
    }
    panic!("the socket made room too early in every try");
}

#[tokio::test]
async fn only_a_missed_setup_is_tried_again() {
    let missed = Err(SetupMissed);
    for (runs, tried, failure) in [
        (vec![Ok(1)], 1, None),
        (vec![missed, Ok(1)], 2, None),
        (vec![Ok(2), Ok(1)], 1, Some("left: 2")),
        (vec![missed, Ok(2), Ok(1)], 2, Some("left: 2")),
        (vec![missed; 5], 5, Some("too early in every try")),
    ] {
        let count = Arc::new(AtomicUsize::new(0));
        let next = count.clone();
        let local = tokio::task::LocalSet::new();
        let test = local.spawn_local(async move {
            let run = async || runs[next.fetch_add(1, Ordering::Relaxed)];
            with_a_full_socket(1, run).await;
        });
        let failed = local.run_until(test).await.err().map(|error| {
            let panic = error.into_panic();
            let text = panic.downcast_ref::<String>().cloned();
            text.unwrap_or_else(|| panic.downcast_ref::<&str>().unwrap().to_string())
        });
        match (&failed, failure) {
            (Some(failed), Some(failure)) => assert!(failed.contains(failure), "{failed}"),
            _ => assert_eq!(failed.is_some(), failure.is_some()),
        }
        assert_eq!(count.load(Ordering::Relaxed), tried);
    }
}

/// what decides whether a setup held is the socket, not what a relay does with it
#[tokio::test]
async fn room_in_a_full_socket_is_remembered() {
    let (_client, _stream, _, fullness) = full_socket().await;
    assert!(fullness.held().is_ok());

    let (mut client, stream, filled, fullness) = full_socket().await;
    client.read_exact(&mut vec![0; filled]).await.unwrap();
    timeout(WAIT, stream.writable()).await.unwrap().unwrap();
    fill(&stream).await;
    assert!(fullness.held().is_err(), "it is full again, and was not");

    let (_client, mut stream, _, fullness) = full_socket().await;
    stream.shutdown().await.unwrap();
    timeout(WAIT, fullness.0.writable()).await.unwrap().unwrap();
    assert!(fullness.held().is_ok(), "shut down by its user, no room");
}

/// what a missing reply is reported with
#[tokio::test]
async fn both_ends_of_a_connection_are_listed() {
    let (_listener, client) = loopback().await;
    let rows = match sockets(client.local_addr().unwrap(), client.peer_addr().unwrap()) {
        Err(error) if cfg!(not(target_os = "linux")) => return println!("no netstat: {error}"),
        rows => rows.unwrap(),
    };
    // linux lists a row more than once when the table changes while it is read
    let local = if cfg!(target_os = "linux") { 1 } else { 3 };
    let ends = rows.lines().map(|row| row.split_whitespace().nth(local));
    let ends: std::collections::BTreeSet<_> = ends.collect();
    assert_eq!(ends.len(), 2, "{rows}");
}

/// a message that found no room in the socket is not begun, and only the reply follows the
/// close. the socket is full beforehand: of a nearly full one, linux takes a part of a small message
#[tokio::test]
async fn a_message_not_begun_is_dropped_at_the_close() {
    with_a_full_socket((true, b":1\r\n".to_vec()), async || {
        let (mut client, stream, filled, fullness) = full_socket().await;
        let (fake, mut pin) = Fake::start(&Arc::new(Subscribers::new(0))).await;
        (0..3).for_each(|_| fake.send(message(100)));
        pin.barrier().await.unwrap();
        let mut relay = Relay::new(
            ClientIo::from(stream).split(WRITE_STALL).1,
            pin.subscription().clone(),
        );
        // it takes the first one in hand
        let waits = timeout(Duration::from_millis(50), relay.run()).await;
        fullness.held()?;
        pin.boundary().unwrap().lost();
        let mut read = vec![0; filled + 4];
        let replied = relay.reply(None, Bytes::from_static(b":1\r\n"), false);
        let both = async { tokio::join!(replied, client.read_exact(&mut read)) };
        let (replied, arrived) = timeout(WAIT, both).await.unwrap();
        replied.unwrap();
        arrived.unwrap();
        // whether the message still waited, and what came behind what filled the socket
        Ok((waits.is_err(), read.split_off(filled)))
    })
    .await;
}

/// a reply that waits for a full socket when the pinned connection closes is still written
#[tokio::test]
async fn a_reply_not_begun_outlives_the_pinned_connection() {
    with_a_full_socket((b":1\r\n".to_vec(), true), async || {
        let (mut client, stream, filled, fullness) = full_socket().await;
        let (_fake, pin) = Fake::start(&Arc::new(Subscribers::new(0))).await;
        let mut relay = Relay::new(
            ClientIo::from(stream).split(WRITE_STALL).1,
            pin.subscription().clone(),
        );
        let close = async {
            sleep(Duration::from_millis(50)).await;
            let held = fullness.held();
            pin.boundary().unwrap().lost();
            sleep(Duration::from_millis(50)).await;
            let mut read = vec![0; filled + 4];
            client.read_exact(&mut read).await.unwrap();
            held.map(|()| read.split_off(filled))
        };
        let replied = relay.reply(None, Bytes::from_static(b":1\r\n"), false);
        let (replied, read) = timeout(WAIT, async { tokio::join!(replied, close) })
            .await
            .unwrap();
        let read = read?;
        replied.unwrap();
        Ok((read, relay.closed()))
    })
    .await;
}

/// a client whose socket accepted nothing for most of WRITE_STALL when its pinned
/// connection closes has what is left of that time, not a new minute
#[tokio::test]
async fn a_close_gives_a_stalled_write_no_more_time() {
    with_a_full_socket((true, WRITE_STALL.as_secs_f32()), async || {
        let (_client, stream, _, fullness) = full_socket().await;
        let (_fake, pin) = Fake::start(&Arc::new(Subscribers::new(0))).await;
        let mut relay = Relay::new(
            ClientIo::from(stream).split(WRITE_STALL).1,
            pin.subscription().clone(),
        );
        tokio::time::pause();
        let start = Instant::now();
        let close = async {
            sleep(WRITE_STALL - Duration::from_secs(10)).await;
            pin.boundary().unwrap().lost();
        };
        let replied = async {
            let reply = Bytes::from_static(b":1\r\n");
            let replied = relay.reply(None, reply, false).await;
            (replied, fullness.held())
        };
        let both = async { tokio::join!(replied, close) };
        let ((replied, held), ()) = timeout(2 * WRITE_STALL, both).await.expect("it ends");
        let after = start.elapsed().as_secs_f32().round();
        tokio::time::resume();
        held.map(|()| (replied.is_err() && relay.closed(), after))
    })
    .await;
}

/// a client that reads a reply larger than the total slowly is closed for it, and no other: a
/// small one gets every message meanwhile, and so does a new one. the slow one gets its reply whole
#[tokio::test]
async fn a_large_reply_read_slowly_closes_no_other_subscriber() {
    let all = Arc::new(Subscribers::new(20 * MB));
    let mut acl = Acl::open();
    acl.subscribers = all.clone();
    let acl = Arc::new(acl);
    let (mut slow, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    slow.sign_in(&mut requests).await;
    let _backend = subscribed_among(&all, &mut slow, &mut requests).await;
    let reply = super::bulk(&vec![b'r'; 30 * MB]);
    let (boundary, answer) = publish_for(&mut slow, &mut requests, reply.clone()).await;
    let subscription = boundary.subscription().clone();
    drop(boundary);
    answer();
    let counted = async {
        while subscription.account.held() < 30 * MB {
            sleep(Duration::from_millis(50)).await;
        }
    };
    timeout(WAIT, counted).await.expect("the reply is counted");
    for _ in 0..2 {
        let (mut small, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        small.sign_in(&mut requests).await;
        let fake = subscribed_among(&all, &mut small, &mut requests).await;
        for len in [10, 100, MB] {
            fake.send(message(len));
            assert_eq!(small.response().await, message(len));
        }
        assert!(subscription.output.is_closed());
        assert!(subscription.account.held() >= 30 * MB);
    }
    assert_eq!(slow.response().await, reply);
    assert_eq!(slow.stream.read(&mut [0]).await.unwrap(), 0);
}

/// a transaction has a boundary wherever its publish stands, and none without one
#[tokio::test]
async fn a_publish_anywhere_in_a_transaction_takes_a_boundary() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let _fake = subscribed(&mut wire, &mut requests).await;
    let (set, publish) = (["SET", "k", "v"], ["PUBLISH", "c", "m"]);
    for (commands, publishes) in [([set, publish, set], true), ([set, set, set], false)] {
        wire.begin().await;
        for command in &commands {
            let queued = wire.command(&mut requests, command).await;
            assert_eq!(queued, b"+QUEUED\r\n".as_slice());
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        let Request::Submit {
            reply,
            applied,
            boundary,
            ..
        } = request(&mut requests).await
        else {
            panic!("expected the transaction");
        };
        assert_eq!(boundary.is_some(), publishes);
        reply.send(Bytes::from_static(b"*0\r\n")).unwrap();
        applied.send(None).unwrap();
        assert_eq!(wire.response().await, b"*0\r\n".as_slice());
    }
}

async fn closed_by_the_client_side(subscription: &Subscription) {
    let closed = timeout(WAIT, subscription.output.closed());
    closed.await.expect("the client's connection ended");
    assert_eq!(subscription.account.held(), 0);
}

/// what a pinned RESP3 client asks about shard channels is read by the store, which hides
/// the private ones, and SUNSUBSCRIBE without arguments and without a shard channel needs no backend
#[tokio::test]
async fn shard_channels_of_a_subscribed_client_are_read_by_the_store() {
    let (mut wire, mut requests) = Wire::start(Mode::Quorum).await;
    let _fake = subscribed(&mut wire, &mut requests).await;
    for sub in ["SHARDCHANNELS", "ShardNumSub"] {
        wire.send(&["PUBSUB", sub]).await;
        let Request::Read { reply, .. } = request(&mut requests).await else {
            panic!("expected a read of the store");
        };
        reply.send(Bytes::from_static(b"*0\r\n")).unwrap();
        assert_eq!(wire.response().await, b"*0\r\n".as_slice());
    }
    assert_eq!(
        wire.command(&mut requests, &["SUNSUBSCRIBE"]).await,
        b">3\r\n$12\r\nsunsubscribe\r\n_\r\n:0\r\n".as_slice()
    );
}

/// the state of a node whose backend answers only the questions of a password check: the password
/// `right-pw` is accepted for every user
async fn auth_backend() -> Acl {
    auth_backend_held(None).await
}

/// with the notes it tells of each password check that it gets, and answers it when it is told to
async fn auth_backend_held(held: Option<(Arc<Notify>, Arc<Notify>)>) -> Acl {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let held = held.clone();
            tokio::spawn(async move {
                let mut input = BytesMut::new();
                while stream.read_buf(&mut input).await.is_ok_and(|n| n > 0) {
                    while let Ok(Some((argv, used))) = valkeyraft_resp::parse_request(&input) {
                        input.advance(used);
                        if argv[0] == "AUTH"
                            && let Some((asked, answer)) = &held
                        {
                            asked.notify_one();
                            answer.notified().await;
                        }
                        let reply: &[u8] = if argv[0] == "INFO" {
                            b"$12\r\nrun_id:run\r\n\r\n"
                        } else if argv.last().is_some_and(|p| p.as_ref() == b"right-pw") {
                            b"+OK\r\n"
                        } else {
                            b"-WRONGPASS invalid username-password pair or user is disabled.\r\n"
                        };
                        stream.write_all(reply).await.unwrap();
                    }
                }
            });
        }
    });
    let acl = Acl::with_initial(&addr, Vec::new());
    acl.verified(Some("run"));
    acl
}

/// a read of the backend ACL the gate sends to the node: its argv, answered with `frame`
async fn acl_read(requests: &mut crate::api::Requests, want: &[&str], frame: &[u8]) {
    let Request::AclRead { argv, reply, .. } = request(requests).await else {
        panic!("expected an ACL read {want:?}");
    };
    answer_acl_read(argv, reply, want, frame);
}

/// a read that establishes a sign-in: the node answers it with the admission of data commands
async fn sign_in_read(requests: &mut crate::api::Requests, want: &[&str], frame: &[u8]) {
    let Request::AclRead {
        argv,
        reply,
        sign_in: true,
        ..
    } = request(requests).await
    else {
        panic!("expected a sign-in read {want:?}");
    };
    answer_acl_read(argv, reply, want, frame);
}

fn answer_acl_read(argv: Vec<Bytes>, reply: crate::api::Reply, want: &[&str], frame: &[u8]) {
    assert_eq!(
        argv,
        want.iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect::<Vec<_>>()
    );
    reply.send(Bytes::copy_from_slice(frame)).unwrap();
}

pub(crate) fn getuser(flags: &[&str], commands: &str, keys: &str) -> Vec<u8> {
    let mut buf = BytesMut::new();
    encode::array_header(&mut buf, 14);
    encode::bulk(&mut buf, b"flags");
    encode::array_header(&mut buf, flags.len());
    for f in flags {
        encode::bulk(&mut buf, f.as_bytes());
    }
    for (field, value) in [
        ("commands", commands),
        ("keys", keys),
        ("channels", "&*"),
        ("databases", "alldbs"),
    ] {
        encode::bulk(&mut buf, field.as_bytes());
        encode::bulk(&mut buf, value.as_bytes());
    }
    encode::bulk(&mut buf, b"selectors");
    encode::array_header(&mut buf, 0);
    encode::bulk(&mut buf, b"roles");
    encode::array_header(&mut buf, 0);
    buf.to_vec()
}

fn denied(text: &str) -> Vec<u8> {
    let mut buf = BytesMut::new();
    encode::bulk(&mut buf, text.as_bytes());
    buf.to_vec()
}

/// decisions B6 on one connection: NOAUTH before authentication, WRONGPASS, HELLO AUTH, NOPERM from
/// DRYRUN with an ACL LOG entry, WHOAMI, and the close after the user is deleted
#[tokio::test]
async fn authentication_and_permissions() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.send(&["PING"]).await;
    acl_read(
        &mut requests,
        &["ACL", "GETUSER", "vr:default"],
        &getuser(&["on"], "+@all", "~*"),
    )
    .await;
    let noauth = b"-NOAUTH Authentication required.\r\n".as_slice();
    assert_eq!(wire.response().await, noauth);
    // the cached facts of default refuse at once, on a node that admits data commands
    for args in [
        ["GET", "k"].as_slice(),
        &["nosuch"],
        &["GET"],
        &["RING", "INFO"],
    ] {
        wire.send(args).await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, noauth, "{args:?}");
    }
    // probe 2 D1: a node that does not admit data commands answers with its refusal, never NOAUTH
    for unavailable in [FENCED, LOADING] {
        wire.send(&["PING"]).await;
        check(&mut requests, unavailable).await;
        assert_eq!(wire.response().await, unavailable);
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    assert_eq!(
        wire.response().await,
        b"-EXECABORT Transaction discarded because of: NOAUTH Authentication required.\r\n"
            .as_slice()
    );
    wire.send(&["HELLO", "3"]).await;
    check(&mut requests, &OK).await;
    assert!(
        wire.response()
            .await
            .starts_with(b"-NOAUTH HELLO must be called")
    );
    wire.send(&["HELLO", "4", "AUTH", "alice", "right-pw"])
        .await;
    assert!(wire.response().await.starts_with(b"-NOPROTO"));
    wire.send(&["AUTH", "x", "y", "z"]).await;
    assert_eq!(wire.response().await, b"-ERR syntax error\r\n".as_slice());
    assert!(requests.try_recv().is_err());

    let alice = getuser(&["on"], "-@all +get +acl", "~a*");
    let wrongpass =
        b"-WRONGPASS invalid username-password pair or user is disabled.\r\n".as_slice();
    wire.send(&["AUTH", "alice", "wrong-pw"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    assert_eq!(wire.response().await, wrongpass);
    wire.send(&["AUTH", "nobody", "wrong-pw"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:nobody"], b"$-1\r\n").await;
    assert_eq!(wire.response().await, wrongpass);
    let judged = acl.metrics.auth_failures.get();
    assert_eq!(judged, 3, "syntax error and two refused passwords");
    wire.send(&["AUTH", "alice", "right-pw"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], LOADING).await;
    assert_eq!(wire.response().await, LOADING, "fails closed");
    // the backend was reopened around the password check: it proves nothing
    wire.send(&["AUTH", "alice", "right-pw"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    let Request::AclRead { reply, .. } = request(&mut requests).await else {
        panic!("expected the ACL read after the password check");
    };
    acl.reopening();
    reply.send(Bytes::from(alice.clone())).unwrap();
    assert_eq!(wire.response().await, LOADING);
    assert_eq!(acl.metrics.auth_failures.get(), judged);
    wire.send(&["HELLO", "3", "AUTH", "alice", "right-pw", "SETNAME", "c1"])
        .await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    assert!(wire.response().await.starts_with(b"%7\r\n"));

    // a restricted user: DRYRUN judges each command in the connection's db
    wire.send(&["GET", "k"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    let key = denied("User vr:alice has no permissions to access the 'k' key");
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "GET", "k"],
        &key,
    )
    .await;
    assert_eq!(
        wire.response().await,
        b"-NOPERM No permissions to access a key\r\n".as_slice()
    );
    // RING MODE and SYNC for every user, RING INFO, DEBUG and BACKUP need every command
    assert_eq!(
        wire.command(&mut requests, &["RING", "MODE"]).await,
        b"$6\r\nquorum\r\n".as_slice()
    );
    wire.send(&["RING", "SYNC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit {
        kind: EntryKind::Barrier,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected a barrier");
    };
    reply.send(OK).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, OK);
    for line in [
        "INFO",
        "DEBUG",
        "BACKUP",
        "MEMBERS",
        "ADD 3 a:1",
        "PROMOTE 3",
        "REMOVE 1",
        "ADDR 1 a:1",
    ] {
        let line: Vec<_> = ["RING"].into_iter().chain(line.split(' ')).collect();
        wire.send(&line).await;
        assert_eq!(
            wire.response().await,
            b"-NOPERM User alice has no permissions to run the 'ring' command\r\n".as_slice()
        );
    }
    wire.send(&["ACL", "WHOAMI"]).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "WHOAMI"],
        b"+OK\r\n",
    )
    .await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"$5\r\nalice\r\n".as_slice());
    wire.send(&["ACL", "LOG"]).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "LOG"],
        b"+OK\r\n",
    )
    .await;
    check(&mut requests, &OK).await;
    let log = wire.response().await;
    assert!(
        log.starts_with(b"*4\r\n%10\r\n"),
        "ring (grouped), key and two auth denials"
    );
    for reason in [
        b"$4\r\nring\r\n".as_slice(),
        b"$1\r\nk\r\n",
        b"$4\r\nauth\r\n",
        b"$6\r\nnobody\r\n",
    ] {
        assert!(log.windows(reason.len()).any(|w| w == reason));
    }

    // the user is deleted on some node: the idle connection is closed
    acl.changed();
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], b"$-1\r\n").await;
    assert_eq!(
        timeout(WAIT, wire.stream.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

/// decisions B6: a sign-in hands the subscriptions of its connection to the new user in a store turn. an
/// ACL write applied between the password check and the turn makes the node check again. after a
/// transaction, which has run, the connection is closed instead
#[tokio::test]
async fn a_sign_in_takes_the_subscriptions_over_in_a_store_turn() {
    /// the password check of `user`, up to the store turn. the function grants it and returns when it is
    /// over
    async fn checked(
        requests: &mut crate::api::Requests,
        user: &str,
    ) -> impl AsyncFnOnce() + use<> {
        let facts = getuser(&["on"], "+@all", "~*");
        for _ in 0..2 {
            let read = ["ACL", "GETUSER", &format!("vr:{user}")];
            sign_in_read(requests, &read, &facts).await;
        }
        let Request::Fence {
            open: None,
            script: None,
            reply,
        } = request(requests).await
        else {
            panic!("expected a store turn");
        };
        async || {
            let (_release, over) = oneshot::channel();
            let fence = Fence {
                _release,
                read_generation: 0,
                script_sha: None,
                deadline: Instant::now() + WAIT,
                pin: None,
            };
            assert!(reply.send(Ok(fence)).is_ok());
            assert!(over.await.is_err());
        }
    }
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let _fake = subscribed_among(&acl.subscribers, &mut wire, &mut requests).await;
    let owner = || acl.subscribers.users().pop_first().expect("a subscriber");

    wire.send(&["AUTH", "alice", "right-pw"]).await;
    let stale = checked(&mut requests, "alice").await;
    acl.changed();
    stale().await;
    let current = checked(&mut requests, "alice").await;
    assert_eq!(owner(), "default");
    current().await;
    assert_eq!(owner(), "alice");
    assert_eq!(wire.response().await, OK);
    let facts = getuser(&["on"], "+@all", "~*");
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &facts).await;

    // refused at the second check
    wire.send(&["HELLO", "3", "AUTH", "bob", "right-pw"]).await;
    let stale = checked(&mut requests, "bob").await;
    acl.changed();
    stale().await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    assert_eq!(owner(), "alice");
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &facts).await;

    let recipient = Recipient::of(&only(&acl.subscribers));
    for (from, to, changes) in [("alice", "bob", false), ("bob", "carol", true)] {
        wire.send(&["MULTI"]).await;
        if from == "bob" {
            acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &facts).await;
        }
        assert_eq!(wire.response().await, OK);
        let queued = wire.command(&mut requests, &["AUTH", to, "right-pw"]).await;
        assert_eq!(queued, b"+QUEUED\r\n".as_slice());
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        let turn = checked(&mut requests, to).await;
        if changes {
            acl.changed();
        }
        turn().await;
        assert_eq!(wire.response().await, b"*1\r\n+OK\r\n".as_slice());
        if !changes {
            assert_eq!(owner(), to);
        }
    }
    wire.ended().await;
    recipient.settled();
}

/// so is one whose transaction held a write: the reply of the entry, then the end
#[tokio::test]
async fn a_transaction_with_a_write_ends_with_a_sign_in_that_is_too_old() {
    // an ACL write after the password check, and the end of all sessions: before the reply, and behind the sign-in
    // at the turn of the store for its MONITOR
    for (over, late) in [(false, false), (true, false), (false, true)] {
        let acl = Arc::new(auth_backend().await);
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        let _fake = subscribed_among(&acl.subscribers, &mut wire, &mut requests).await;
        let recipient = Recipient::of(&only(&acl.subscribers));
        wire.begin().await;
        for command in [&["AUTH", "alice", "right-pw"][..], &["SET", "k", "v"]] {
            let queued = wire.command(&mut requests, command).await;
            assert_eq!(queued, b"+QUEUED\r\n".as_slice());
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        let user = ["ACL", "GETUSER", "vr:alice"];
        let facts = getuser(&["on"], "+@all", "~*");
        for _ in 0..2 {
            sign_in_read(&mut requests, &user, &facts).await;
        }
        acl_read(&mut requests, &user, &facts).await;
        let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
            panic!("expected the transaction");
        };
        if over {
            acl.sessions_end();
        } else if !late {
            acl.changed();
        }
        reply.send(Bytes::from_static(b"*1\r\n+OK\r\n")).unwrap();
        applied.send(None).unwrap();
        if !over {
            let Request::Fence {
                open: None,
                script: None,
                reply,
            } = request(&mut requests).await
            else {
                panic!("expected a store turn");
            };
            if late {
                acl.sessions_end();
            }
            drop(answer_monitor_fence(reply));
        }
        let reply = tokio::select! {
            reply = wire.response() => reply,
            _ = requests.recv() => panic!("a request of a session that is over"),
        };
        let signed_in = if over {
            "-ERR the session has ended, and this command did not run\r\n"
        } else {
            "+OK\r\n"
        };
        assert_eq!(reply, format!("*2\r\n{signed_in}+OK\r\n"));
        wire.ended().await;
        recipient.settled();
    }
}

/// ACL rules that change between MULTI and EXEC are checked again at EXEC, element by element: a
/// queued command the user may no longer run is valkey's NOPERM element and is not proposed, the
/// others run
#[tokio::test]
async fn exec_checks_queued_commands_again_after_an_acl_change() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    let alice = getuser(&["on"], "-@all +get +multi +exec +acl", "~a*");
    wire.send(&["AUTH", "alice", "right-pw"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    assert_eq!(wire.response().await, OK);
    wire.send(&["MULTI"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "MULTI"],
        b"+OK\r\n",
    )
    .await;
    assert_eq!(wire.response().await, OK);
    for key in ["a:1", "a:2"] {
        wire.send(&["GET", key]).await;
        acl_read(
            &mut requests,
            &["ACL", "DRYRUN", "vr:alice", "GET", key],
            b"+OK\r\n",
        )
        .await;
        check(&mut requests, &OK).await;
        assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
    }

    // the idle connection looks its user up at once; EXEC then finds the facts cached
    acl.changed();
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    wire.send(&["EXEC"]).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "EXEC"],
        b"+OK\r\n",
    )
    .await;
    check(&mut requests, &OK).await;
    let key = denied("User vr:alice has no permissions to access the 'a:1' key");
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "GET", "a:1"],
        &key,
    )
    .await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "GET", "a:2"],
        b"+OK\r\n",
    )
    .await;
    let Request::Submit {
        kind: EntryKind::Txn,
        commands,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the allowed element alone");
    };
    assert_eq!(
        plain(commands),
        [[Bytes::from_static(b"GET"), Bytes::from_static(b"a:2")]]
    );
    reply
        .send(Bytes::from_static(b"*1\r\n$1\r\nv\r\n"))
        .unwrap();
    applied.send(None).unwrap();
    assert_eq!(
        wire.response().await,
        b"*2\r\n-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to touch the specified keys\r\n$1\r\nv\r\n"
            .as_slice()
    );

    // the transaction is over, and the denial is logged in its context
    wire.send(&["ACL", "LOG"]).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "LOG"],
        b"+OK\r\n",
    )
    .await;
    check(&mut requests, &OK).await;
    let log = wire.response().await;
    assert!(log.starts_with(b"*1\r\n"));
    assert!(log.windows(11).any(|w| w == b"$5\r\nmulti\r\n"));
    assert!(log.windows(9).any(|w| w == b"$3\r\na:1\r\n"));
}

/// the gate reads the backend ACL by its own request, which the node answers without quorum: a
/// signed-in connection with a cold cache gets RING INFO while data commands keep their admission
#[tokio::test]
async fn a_cold_acl_cache_reads_the_backend_acl_not_the_data_path() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    acl.changed();
    let open = getuser(&["on", "nopass"], "+@all", "~*");
    // the idle connection looks its user up at once
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &open).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    wire.send(&["RING", "INFO"]).await;
    let Request::Info(reply) = request(&mut requests).await else {
        panic!("expected info");
    };
    reply
        .send(Bytes::from_static(b"$7\r\nready:0\r\n"))
        .unwrap();
    assert_eq!(wire.response().await, b"$7\r\nready:0\r\n".as_slice());
    wire.send(&["GET", "x"]).await;
    let Request::Read { reply, .. } = request(&mut requests).await else {
        panic!("expected a data read");
    };
    reply.send(Bytes::from_static(FENCED)).unwrap();
    assert_eq!(wire.response().await, FENCED);
}

/// no sign-in while the node is not ready. the reads
/// that establish one carry the admission of data commands, so the nopass `default`, AUTH and
/// HELLO AUTH get LOADING or FENCED and the connection stays signed out; MULTI still keeps the
/// pipelined commands after it in a (dirty) transaction
#[tokio::test]
async fn a_sign_in_waits_for_the_node_to_be_ready() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl).await;
    let open = getuser(&["on", "nopass"], "+@all", "~*");
    for unavailable in [LOADING, FENCED] {
        // RING INFO as well: no identity, no diagnostics
        for args in [["PING"].as_slice(), &["RING", "INFO"]] {
            wire.send(args).await;
            sign_in_read(
                &mut requests,
                &["ACL", "GETUSER", "vr:default"],
                unavailable,
            )
            .await;
            assert_eq!(wire.response().await, unavailable);
        }
        wire.send(&["AUTH", "alice", "right-pw"]).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], unavailable).await;
        assert_eq!(wire.response().await, unavailable);
        wire.send(&["HELLO", "3", "AUTH", "alice", "right-pw"])
            .await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], unavailable).await;
        assert_eq!(wire.response().await, unavailable);
    }
    // a password check that passed while the node stopped being ready proves nothing
    wire.send(&["AUTH", "alice", "right-pw"]).await;
    let alice = getuser(&["on"], "+@all", "~*");
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], FENCED).await;
    assert_eq!(wire.response().await, FENCED);

    wire.send(&["MULTI"]).await;
    wire.send(&["SET", "k", "v"]).await;
    wire.send(&["EXEC"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:default"], LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    // the node is ready by now
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &open).await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
    check(&mut requests, &OK).await;
    assert!(wire.response().await.starts_with(b"-EXECABORT"));
    assert!(requests.try_recv().is_err(), "nothing was submitted");
}

/// a session whose user is deleted is closed, even when the same batch or transaction
/// creates the user again; a session signed in after the deletion stays
#[tokio::test]
async fn a_deleted_user_closes_sessions_signed_in_before() {
    let acl = Arc::new(auth_backend().await);
    let bob = getuser(&["on"], "+@all", "~*");
    let mut wires = Vec::new();
    for _ in 0..2 {
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.send(&["AUTH", "bob", "right-pw"]).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
        assert_eq!(wire.response().await, OK);
        wires.push((wire, requests));
        if wires.len() == 1 {
            // ACL DELUSER bob and ACL SETUSER bob, applied in one batch
            acl.deleted(vec![Bytes::from_static(b"bob")]);
        }
    }
    acl.changed();
    let (mut old, _old_requests) = wires.remove(0);
    assert_eq!(
        timeout(WAIT, old.stream.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof,
        "the session from before the deletion is closed without a lookup"
    );
    let (mut new, mut requests) = wires.remove(0);
    // the newer session looks bob up after the change and finds him
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:bob"], &bob).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        new.command(&mut requests, &["PING"]).await,
        b"+PONG\r\n".as_slice()
    );
}

/// probe S1: SORT reads other keys through BY and GET; valkey refuses them to a user without a
/// selector that reads every key and allows the rest of the command too, and ACL DRYRUN does not see
/// it. alone and inside MULTI, where EXEC answers it in the place of the command
#[tokio::test]
async fn sort_patterns_need_read_access_to_every_key() {
    let acl = Arc::new(auth_backend().await);
    let read = ["SORT", "alist", "BY", "nosort", "GET", "b*"];
    let store = ["SORT", "alist", "GET", "b*", "STORE", "adest"];
    let denied = b"-ERR GET option of SORT denied due to insufficient ACL permissions.\r\n";
    for (keys, line, refused) in [
        ("~a*", &read[..], true),
        ("%R~*", &read, false),
        ("%W~* %R~a*", &read, true),
        // DRYRUN found the write of the destination in another selector
        ("%R~*", &store, true),
        ("%R~* %W~b*", &store, true),
        ("%R~* %W~adest", &store, false),
        ("%R~* %W~*", &store, false),
    ] {
        for multi in [false, true] {
            let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
            acl.changed();
            let user = getuser(&["on"], "+@all", keys);
            wire.send(&["AUTH", "carol", "right-pw"]).await;
            sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
            sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
            assert_eq!(wire.response().await, OK);
            let dryrun = |line: &[&'static str]| [&["ACL", "DRYRUN", "vr:carol"], line].concat();
            if multi {
                wire.send(&["MULTI"]).await;
                acl_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
                acl_read(&mut requests, &dryrun(&["MULTI"]), b"+OK\r\n").await;
                assert_eq!(wire.response().await, OK);
            }
            wire.send(line).await;
            if !multi {
                acl_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
            }
            acl_read(&mut requests, &dryrun(line), b"+OK\r\n").await;
            if multi {
                check(&mut requests, &OK).await;
                assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
                wire.send(&["EXEC"]).await;
                acl_read(&mut requests, &dryrun(&["EXEC"]), b"+OK\r\n").await;
                check(&mut requests, &OK).await;
            }
            let frame = |element: &[u8]| {
                let array: &[u8] = if multi { b"*1\r\n" } else { b"" };
                [array, element].concat()
            };
            if refused {
                assert_eq!(wire.response().await, frame(denied), "{keys} {line:?}");
                assert!(requests.try_recv().is_err(), "nothing is proposed");
            } else {
                let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
                    panic!("expected SORT to run for {keys} {line:?}");
                };
                reply.send(Bytes::from(frame(b"*0\r\n"))).unwrap();
                applied.send(None).unwrap();
                assert_eq!(wire.response().await, frame(b"*0\r\n"), "{keys} {line:?}");
            }
        }
    }
}

/// the printed rule `~*` proves the right to an empty key name only for a user with one
/// selector and no role; `~ ~*` proves it for every user
#[tokio::test]
async fn sort_of_an_empty_key_needs_a_clear_rule_beside_a_selector_or_a_role() {
    let acl = Arc::new(auth_backend().await);
    let line = ["SORT", "", "GET", "b*"];
    let selector = b"*8\r\n$8\r\ncommands\r\n$10\r\n-@all +get\r\n$4\r\nkeys\r\n$2\r\n~x\r\n\
$8\r\nchannels\r\n$0\r\n\r\n$9\r\ndatabases\r\n$6\r\nalldbs\r\n";
    let none = b"*0\r\n".to_vec();
    let one = [&b"*1\r\n"[..], selector].concat();
    for (keys, selectors, role, refused) in [
        ("~*", &none, false, false),
        ("~*", &one, false, true),
        ("~*", &none, true, true),
        ("~ ~*", &one, false, false),
    ] {
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        acl.changed();
        let mut user = getuser(&["on"], "+@all", keys);
        user.truncate(user.len() - b"*0\r\n$5\r\nroles\r\n*0\r\n".len());
        user.extend_from_slice(selectors);
        user.extend_from_slice(b"$5\r\nroles\r\n");
        user.extend_from_slice(if role {
            b"*1\r\n$4\r\nvr:r\r\n"
        } else {
            b"*0\r\n"
        });
        wire.send(&["AUTH", "carol", "right-pw"]).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
        assert_eq!(wire.response().await, OK);
        wire.send(&line).await;
        acl_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
        let dryrun = [&["ACL", "DRYRUN", "vr:carol"], &line[..]].concat();
        acl_read(&mut requests, &dryrun, b"+OK\r\n").await;
        if role {
            let granted = [
                &b"*10\r\n"[..],
                &selector[4..],
                b"$9\r\nselectors\r\n*0\r\n",
            ]
            .concat();
            acl_read(&mut requests, &["ACL", "GETROLE", "vr:r"], &granted).await;
        }
        if refused {
            assert_eq!(
                wire.response().await,
                b"-ERR GET option of SORT denied due to insufficient ACL permissions.\r\n"
                    .as_slice(),
                "{keys} {role}"
            );
            assert!(requests.try_recv().is_err(), "nothing is proposed");
        } else {
            let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
                panic!("expected SORT to run for {keys}");
            };
            reply.send(Bytes::from_static(b"*0\r\n")).unwrap();
            applied.send(None).unwrap();
            assert_eq!(wire.response().await, b"*0\r\n".as_slice(), "{keys}");
        }
    }
}

/// valkey prints the key rules `~*` and `%RW~*` alike, and the second does not match an empty key
/// name: a user who looks unrestricted is checked for a command that names one, and for no other
#[tokio::test]
async fn an_empty_key_name_is_checked_for_a_user_with_every_key() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["GET", ""]).await;
    let key = denied("User vr:default has no permissions to access the '' key");
    let dryrun = ["ACL", "DRYRUN", "vr:default", "GET", ""];
    acl_read(&mut requests, &dryrun, &key).await;
    assert_eq!(
        wire.response().await,
        b"-NOPERM No permissions to access a key\r\n".as_slice()
    );
    assert_eq!(
        wire.command(&mut requests, &["ECHO", ""]).await,
        b"$0\r\n\r\n".as_slice()
    );
}

/// the form of SORT that has no defined order is refused before anything is proposed, alone
/// and when it is queued; a user whom valkey refuses the pattern keeps valkey's error in both
#[tokio::test]
async fn sort_without_a_defined_order_is_refused_after_the_acl_check() {
    let acl = Arc::new(auth_backend().await);
    let line = ["SORT", "alist", "BY", "w*", "ALPHA", "STORE", "adest"];
    for (keys, text) in [
        (
            "~a*",
            "-ERR BY option of SORT denied due to insufficient ACL permissions.\r\n",
        ),
        (
            "%R~* %W~*",
            "-ERR 'sort' with ALPHA, STORE and a BY pattern is rejected by design: equal weights have no defined order\r\n",
        ),
    ] {
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        acl.changed();
        let user = getuser(&["on"], "+@all", keys);
        wire.send(&["AUTH", "carol", "right-pw"]).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
        assert_eq!(wire.response().await, OK);
        for queued in [false, true] {
            let dryrun = [&["ACL", "DRYRUN", "vr:carol"], &line[..]].concat();
            if queued {
                wire.send(&["MULTI"]).await;
                acl_read(
                    &mut requests,
                    &["ACL", "DRYRUN", "vr:carol", "MULTI"],
                    b"+OK\r\n",
                )
                .await;
                assert_eq!(wire.response().await, OK);
            }
            wire.send(&line).await;
            if !queued {
                acl_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
            }
            acl_read(&mut requests, &dryrun, b"+OK\r\n").await;
            if text.contains("by design") {
                check(&mut requests, &OK).await;
            }
            assert_eq!(wire.response().await, text.as_bytes(), "{keys} {queued}");
        }
        wire.send(&["EXEC"]).await;
        acl_read(
            &mut requests,
            &["ACL", "DRYRUN", "vr:carol", "EXEC"],
            b"+OK\r\n",
        )
        .await;
        check(&mut requests, &OK).await;
        assert!(wire.response().await.starts_with(b"-EXECABORT"), "{keys}");
        assert!(requests.try_recv().is_err(), "nothing is proposed");
    }
}

#[tokio::test]
async fn sort_syntax_and_nul_option_follow_acl_order() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl).await;
    let user = getuser(&["on"], "+sort +sort_ro", "~a*");
    wire.send(&["AUTH", "carol", "right-pw"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
    assert_eq!(wire.response().await, OK);

    wire.send(&["SORT", "alist", "BOGUS"]).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:carol"], &user).await;
    let deny = denied("User vr:carol has no permissions to access the 'alist' key");
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:carol", "SORT", "alist", "BOGUS"],
        &deny,
    )
    .await;
    assert!(wire.response().await.starts_with(b"-NOPERM"));

    wire.send(&["SORT_RO", "alist", "STORE", "adest"]).await;
    acl_read(
        &mut requests,
        &[
            "ACL", "DRYRUN", "vr:carol", "SORT_RO", "alist", "STORE", "adest",
        ],
        &OK,
    )
    .await;
    check(&mut requests, &OK).await;
    assert_eq!(wire.response().await, b"-ERR syntax error\r\n".as_slice());

    assert_eq!(
        wire.command(&mut requests, &["SORT", "alist", "GET\0", "#"])
            .await,
        b"-ERR syntax error\r\n".as_slice()
    );
    assert!(requests.try_recv().is_err());
}

/// AUTH, HELLO .. AUTH and ACL subcommands are queued and run at EXEC in order; an AUTH
/// that succeeds switches the user for the elements after it, whose permissions are checked again
/// as that user, and only the commands left are proposed. HELLO AUTH no longer switches
/// the user when it is queued
#[tokio::test]
async fn auth_and_acl_inside_multi_run_at_exec() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let alice = getuser(&["on"], "-@all +get +acl", "~a*");
    wire.begin().await;
    for args in [
        ["GET", "r1"].as_slice(),
        &["AUTH", "alice", "right-pw"],
        &["ACL", "WHOAMI"],
        &["GET", "x1"],
        &["ACL", "LOG"],
        &["ACL", "LOG", "RESET"],
    ] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice()
        );
    }
    for args in [
        ["HELLO", "3", "AUTH", "alice", "wrong-pw"].as_slice(),
        &["ACL", "WHOAMI"],
    ] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice()
        );
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    // AUTH alice runs: her password check, then her facts and each later element as alice
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "WHOAMI"],
        b"+OK\r\n",
    )
    .await;
    let key = denied("User vr:alice has no permissions to access the 'x1' key");
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "GET", "x1"],
        &key,
    )
    .await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "LOG"],
        b"+OK\r\n",
    )
    .await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "LOG", "RESET"],
        b"+OK\r\n",
    )
    .await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "WHOAMI"],
        b"+OK\r\n",
    )
    .await;
    let Request::Submit {
        kind: EntryKind::Txn,
        commands,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the backend element alone");
    };
    assert_eq!(
        plain(commands),
        [[Bytes::from_static(b"GET"), Bytes::from_static(b"r1")]]
    );
    assert_eq!(acl.metrics.auth_failures.get(), 0);
    reply.send(Bytes::from_static(b"*1\r\n$-1\r\n")).unwrap();
    applied.send(None).unwrap();
    let reply = wire.response().await;
    assert_eq!(acl.metrics.auth_failures.get(), 1);
    let elements = split_array(&reply).unwrap();
    assert_eq!(elements.len(), 8);
    assert_eq!(
        elements[..3],
        [b"$-1\r\n".as_slice(), b"+OK\r\n", b"$5\r\nalice\r\n"]
    );
    assert_eq!(elements[3], b"-NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: no permission to touch the specified keys\r\n");
    // the ACL LOG element shows the denial of the element before it
    let log = split_array(elements[4]).unwrap();
    assert_eq!(log.len(), 1, "{:?}", String::from_utf8_lossy(elements[4]));
    let entry = split_array(log[0]).unwrap();
    for (at, value) in [(3, "key"), (5, "multi"), (7, "x1"), (9, "alice")] {
        assert_eq!(parse_bulk(entry[at]), Some(value.as_bytes()), "field {at}");
    }
    assert_eq!(
        elements[5..],
        [
            b"+OK\r\n".as_slice(),
            b"-WRONGPASS invalid username-password pair or user is disabled.\r\n",
            b"$5\r\nalice\r\n"
        ]
    );

    // the connection is alice's now. in element order: the key denial was logged, the log reset,
    // then the failed HELLO AUTH logged as its own entry
    wire.send(&["ACL", "LOG"]).await;
    acl_read(
        &mut requests,
        &["ACL", "DRYRUN", "vr:alice", "ACL", "LOG"],
        b"+OK\r\n",
    )
    .await;
    check(&mut requests, &OK).await;
    let log = wire.response().await;
    assert!(log.starts_with(b"*1\r\n"), "{log:?}");
    for needle in [
        b"$5\r\nHELLO\r\n".as_slice(),
        b"$4\r\nauth\r\n",
        b"$5\r\nmulti\r\n",
    ] {
        assert!(log.windows(needle.len()).any(|w| w == needle));
    }
}

/// an EXEC aborted by WATCH runs none of its elements: a queued AUTH changes nothing
#[tokio::test]
async fn a_watch_abort_runs_no_queued_auth() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.send(&["WATCH", "k"]).await;
    let Request::Watch { keys, reply, .. } = request(&mut requests).await else {
        panic!("expected a watch observation");
    };
    reply
        .send(Ok(vec![Watch {
            db: 0,
            key: keys[0].clone(),
            from: 0,
            seen_ms: 1,
            deadline: -1,
        }]))
        .unwrap();
    assert_eq!(wire.response().await, OK);
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["AUTH", "alice", "right-pw"])
            .await,
        b"+QUEUED\r\n".as_slice()
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let alice = getuser(&["on"], "+@all", "~*");
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    let Request::Submit {
        commands,
        watch,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the watched transaction");
    };
    assert!(commands.is_empty() && watch.len() == 1);
    reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
    assert_eq!(
        wire.command(&mut requests, &["ACL", "WHOAMI"]).await,
        b"$7\r\ndefault\r\n".as_slice()
    );
}

/// an ACL LOG element of a transaction is read in element order with the entries and
/// resets of the elements before it, as valkey runs them; its count is valkey's integer, and an
/// EXEC aborted by WATCH resets nothing
#[tokio::test]
async fn an_acl_log_element_sees_the_elements_before_it() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let entry = || {
        acl.deny(
            "key",
            "toplevel",
            Bytes::from_static(b"k0"),
            Bytes::from_static(b"u"),
            String::new(),
        )
    };
    entry();
    let not_integer = b"-ERR value is not an integer or out of range\r\n".as_slice();
    for count in ["+1", "01", "-0", "", "9223372036854775808"] {
        assert_eq!(
            wire.command(&mut requests, &["ACL", "LOG", count]).await,
            not_integer,
            "{count:?}"
        );
    }
    for (count, shown) in [("-1", 0), ("0", 0), ("1", 1), ("9223372036854775807", 1)] {
        let reply = wire.command(&mut requests, &["ACL", "LOG", count]).await;
        assert_eq!(split_array(&reply).unwrap().len(), shown, "{count}");
    }

    wire.begin().await;
    for args in [
        ["ACL", "LOG"].as_slice(),
        &["ACL", "LOG", "RESET"],
        &["ACL", "LOG"],
        &["ACL", "LOG", "01"],
    ] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice()
        );
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let reply = wire.response().await;
    let elements = split_array(&reply).unwrap();
    assert_eq!(elements.len(), 4);
    assert_eq!(
        split_array(elements[0]).unwrap().len(),
        1,
        "before the reset"
    );
    assert_eq!(
        elements[1..],
        [b"+OK\r\n".as_slice(), b"*0\r\n", not_integer]
    );
    assert_eq!(
        wire.command(&mut requests, &["ACL", "LOG"]).await,
        b"*0\r\n".as_slice()
    );

    // aborted by WATCH: the queued reset does not run
    entry();
    wire.send(&["WATCH", "k"]).await;
    let Request::Watch { keys, reply, .. } = request(&mut requests).await else {
        panic!("expected a watch observation");
    };
    reply
        .send(Ok(vec![Watch {
            db: 0,
            key: keys[0].clone(),
            from: 0,
            seen_ms: 1,
            deadline: -1,
        }]))
        .unwrap();
    assert_eq!(wire.response().await, OK);
    wire.begin().await;
    assert_eq!(
        wire.command(&mut requests, &["ACL", "LOG", "RESET"]).await,
        b"+QUEUED\r\n".as_slice()
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected the watched transaction");
    };
    reply.send(Bytes::from_static(b"*-1\r\n")).unwrap();
    applied.send(None).unwrap();
    assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
    let reply = wire.command(&mut requests, &["ACL", "LOG"]).await;
    assert_eq!(split_array(&reply).unwrap().len(), 1, "the entry stays");
}

/// valkey's HELLO option loop and texts; ACL LOG shows 10 entries by default
#[tokio::test]
async fn hello_syntax_errors_and_the_default_log_count() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    for (args, text) in [
        (["HELLO", "3", "BOGUS"].as_slice(), "BOGUS"),
        (&["HELLO", "3", "AUTH", "default"], "AUTH"),
        (&["HELLO", "2", "SETNAME"], "SETNAME"),
    ] {
        wire.send(args).await;
        assert_eq!(
            wire.response().await,
            Bytes::from(format!("-ERR Syntax error in HELLO option '{text}'\r\n"))
        );
    }
    // the protocol version is valkey's integer (string2ll)
    for (version, reply) in [
        (
            "+3",
            "-ERR Protocol version is not an integer or out of range\r\n",
        ),
        (
            "03",
            "-ERR Protocol version is not an integer or out of range\r\n",
        ),
        (
            "-0",
            "-ERR Protocol version is not an integer or out of range\r\n",
        ),
        ("4", "-NOPROTO unsupported protocol version\r\n"),
        ("-1", "-NOPROTO unsupported protocol version\r\n"),
    ] {
        wire.send(&["HELLO", version]).await;
        assert_eq!(wire.response().await, reply.as_bytes(), "{version}");
    }
    for i in 0..12 {
        acl.deny(
            "key",
            "toplevel",
            Bytes::from(format!("k{i}")),
            Bytes::from_static(b"u"),
            String::new(),
        );
    }
    assert!(
        wire.command(&mut requests, &["ACL", "LOG"])
            .await
            .starts_with(b"*10\r\n")
    );
    assert!(
        wire.command(&mut requests, &["ACL", "LOG", "20"])
            .await
            .starts_with(b"*12\r\n")
    );
    // the arity error quotes the subcommand as the client typed it
    for sub in ["log", "LOG", "Log"] {
        assert_eq!(
            wire.command(&mut requests, &["ACL", sub, "1", "2"]).await,
            format!("-ERR unknown subcommand or wrong number of arguments for '{sub}'. Try ACL HELP.\r\n").as_bytes()
        );
    }

    // a HELLO without AUTH is queued in MULTI, and a DISCARD runs none
    wire.begin().await;
    for args in [["HELLO"].as_slice(), &["HELLO", "3"]] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice()
        );
    }
    assert_eq!(wire.command(&mut requests, &["DISCARD"]).await, OK);
    wire.send(&["HELLO"]).await;
    assert!(wire.response().await.starts_with(b"*14\r\n"), "still RESP2");
}

/// the client name in the client-info of an ACL LOG entry is cut to 128 bytes, as
/// the object and the user name are
#[tokio::test]
async fn the_logged_client_name_is_cut() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let name = "n".repeat(300);
    assert_eq!(
        wire.command(&mut requests, &["CLIENT", "SETNAME", &name])
            .await,
        OK
    );
    wire.send(&["AUTH", "alice", "wrong-pw"]).await;
    let alice = getuser(&["on"], "+@all", "~*");
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
    assert!(wire.response().await.starts_with(b"-WRONGPASS"));
    let log = acl.log_reply(10, false);
    let entries = split_array(&log).unwrap();
    let fields = split_array(entries[0]).unwrap();
    let info = fields
        .chunks(2)
        .find(|pair| parse_bulk(pair[0]) == Some(b"client-info".as_slice()))
        .and_then(|pair| parse_bulk(pair[1]))
        .expect("client-info");
    let cut = format!(" name={} db=", "n".repeat(128));
    assert!(
        String::from_utf8_lossy(info).contains(&cut),
        "{}",
        String::from_utf8_lossy(info)
    );
}

/// probe C3: a database denial is valkey's NOPERM text for the client, and its ACL LOG entry
/// names the database, or the command for FLUSHALL, each as its own entry
#[tokio::test]
async fn database_denials_are_logged_per_object() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    let dbu = getuser(&["on"], "-@all +swapdb +flushall", "~*");
    wire.send(&["AUTH", "dbu", "right-pw"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:dbu"], &dbu).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:dbu"], &dbu).await;
    assert_eq!(wire.response().await, OK);
    for (args, object) in [
        (["SWAPDB", "0", "1"].as_slice(), "1"),
        (&["FLUSHALL"], "FLUSHALL"),
        (&["SWAPDB", "1", "0"], "1"),
    ] {
        wire.send(args).await;
        loop {
            let Request::AclRead { argv, reply, .. } = request(&mut requests).await else {
                panic!("expected an ACL read for {args:?}");
            };
            if argv[1].as_ref() == b"GETUSER" {
                reply.send(Bytes::from(dbu.clone())).unwrap();
                continue;
            }
            assert_eq!(argv[1].as_ref(), b"DRYRUN");
            let text = format!("User vr:dbu has no permissions to access database {object}");
            reply.send(Bytes::from(denied(&text))).unwrap();
            break;
        }
        assert_eq!(
            wire.response().await,
            b"-NOPERM No permissions to access database\r\n".as_slice(),
            "{args:?}"
        );
    }
    let log = acl.log_reply(10, false);
    let entries = split_array(&log).unwrap();
    assert_eq!(entries.len(), 2, "the two SWAPDB denials are grouped");
    for (entry, (count, object)) in entries
        .iter()
        .zip([(b":2\r\n", "1"), (b":1\r\n", "flushall")])
    {
        let fields = split_array(entry).unwrap();
        assert_eq!(fields[1], count);
        assert_eq!(parse_bulk(fields[3]), Some(b"database".as_slice()));
        assert_eq!(parse_bulk(fields[7]), Some(object.as_bytes()));
    }
}

/// a queued HELLO .. AUTH .. SETNAME changes the user, the protocol and
/// the name only once the EXEC reply is the element array; an EXEC aborted by WATCH changes none
#[tokio::test]
async fn a_queued_hello_auth_takes_effect_with_the_element_array() {
    let acl = Arc::new(auth_backend().await);
    let alice = getuser(&["on"], "-@all +get +hello +multi +exec +watch", "~a*");
    for aborted in [true, false] {
        let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
        wire.sign_in(&mut requests).await;
        if aborted {
            wire.send(&["WATCH", "a:1"]).await;
            let Request::Watch { keys, reply, .. } = request(&mut requests).await else {
                panic!("expected a watch observation");
            };
            reply
                .send(Ok(vec![Watch {
                    db: 0,
                    key: keys[0].clone(),
                    from: 0,
                    seen_ms: 1,
                    deadline: -1,
                }]))
                .unwrap();
            assert_eq!(wire.response().await, OK);
        }
        wire.begin().await;
        assert_eq!(
            wire.command(
                &mut requests,
                &["HELLO", "3", "AUTH", "alice", "right-pw", "SETNAME", "c9"]
            )
            .await,
            b"+QUEUED\r\n".as_slice()
        );
        if !aborted {
            assert_eq!(
                wire.command(&mut requests, &["GET", "a:1"]).await,
                b"+QUEUED\r\n".as_slice()
            );
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
        if !aborted {
            acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &alice).await;
            acl_read(
                &mut requests,
                &["ACL", "DRYRUN", "vr:alice", "GET", "a:1"],
                b"+OK\r\n",
            )
            .await;
        }
        let Request::Submit {
            commands,
            reply,
            applied,
            ..
        } = request(&mut requests).await
        else {
            panic!("expected the transaction");
        };
        assert_eq!(commands.len(), usize::from(!aborted));
        let output: &[u8] = if aborted {
            b"*-1\r\n"
        } else {
            b"*1\r\n$1\r\nv\r\n"
        };
        reply.send(Bytes::from_static(output)).unwrap();
        applied.send(None).unwrap();
        let exec = wire.response().await;
        if aborted {
            assert_eq!(exec, b"*-1\r\n".as_slice());
            assert_eq!(
                wire.command(&mut requests, &["ACL", "WHOAMI"]).await,
                b"$7\r\ndefault\r\n".as_slice()
            );
            // still RESP2: HELLO's reply is an array
            wire.send(&["HELLO"]).await;
            assert!(wire.response().await.starts_with(b"*14\r\n"));
            continue;
        }
        // the HELLO map under RESP3, then the GET reply, in one RESP2 array
        assert!(exec.starts_with(b"*2\r\n%7\r\n"), "{exec:?}");
        assert!(exec.ends_with(b"$1\r\nv\r\n"));
        // alice, RESP3 and the name c9 from now on: a denial shows them in the log
        wire.send(&["GET", "x"]).await;
        acl_read(
            &mut requests,
            &["ACL", "DRYRUN", "vr:alice", "GET", "x"],
            &denied("User vr:alice has no permissions to access the 'x' key"),
        )
        .await;
        assert_eq!(
            wire.response().await,
            b"-NOPERM No permissions to access a key\r\n".as_slice()
        );
        let log = acl.log_reply(1, false);
        let info = String::from_utf8_lossy(&log);
        assert!(info.contains("name=c9") && info.contains("user=alice") && info.contains("resp=3"));
    }
}

/// HELLO is queued inside MULTI in every form, as valkey does, and passes the admission
/// check like any queued command. at EXEC a plain HELLO switches the protocol and the name, and a
/// HELLO its handler refuses is an error element. the GET after HELLO 3 keeps the protocol of the
/// EXEC (exec.rs; valkey 9.2.2 encodes it in RESP3)
#[tokio::test]
async fn a_plain_hello_is_queued_and_runs_at_exec() {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    wire.begin().await;
    wire.send(&["HELLO"]).await;
    check(&mut requests, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    assert_eq!(
        wire.command(&mut requests, &["EXEC"]).await,
        b"-EXECABORT Transaction discarded because of previous errors.\r\n".as_slice()
    );

    wire.begin().await;
    for args in [
        ["HELLO", "3", "SETNAME", "c9"].as_slice(),
        &["HELLO", "4"],
        &["HELLO", "3", "BOGUS"],
        &["AUTH", "fixture"],
        &["GET", "a"],
    ] {
        assert_eq!(
            wire.command(&mut requests, args).await,
            b"+QUEUED\r\n".as_slice(),
            "{args:?}"
        );
    }
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    sign_in_read(
        &mut requests,
        &["ACL", "GETUSER", "vr:default"],
        &getuser(&["on", "nopass"], "+@all", "~*"),
    )
    .await;
    let Request::Submit {
        commands,
        resp3: false,
        reply,
        applied,
        ..
    } = request(&mut requests).await
    else {
        panic!("expected the GET alone, in the protocol of the EXEC");
    };
    assert_eq!(
        plain(commands),
        [[Bytes::from_static(b"GET"), Bytes::from_static(b"a")]]
    );
    assert_eq!(acl.metrics.auth_failures.get(), 0);
    reply.send(Bytes::from_static(b"*1\r\n$-1\r\n")).unwrap();
    applied.send(None).unwrap();
    let exec = wire.response().await;
    assert!(exec.starts_with(b"*5\r\n%7\r\n"), "{exec:?}");
    assert!(
        exec.ends_with(
            format!("-NOPROTO unsupported protocol version\r\n-ERR Syntax error in HELLO option 'BOGUS'\r\n-{}\r\n$-1\r\n", valkeyraft_cmd::acl::AUTH_WITHOUT_PASSWORD).as_bytes()
        ),
        "{exec:?}"
    );
    assert_eq!(acl.metrics.auth_failures.get(), 1);
    // RESP3 and the name c9 from now on
    assert_eq!(
        wire.command(&mut requests, &["CLIENT", "GETNAME"]).await,
        b"$2\r\nc9\r\n".as_slice()
    );
    wire.send(&["HELLO"]).await;
    assert!(wire.response().await.starts_with(b"%7\r\n"));
}

#[tokio::test]
async fn a_sign_in_without_a_judgement_or_owner_fence_adds_no_auth_failure() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    wire.sign_in(&mut requests).await;
    let _backend = subscribed_among(&acl.subscribers, &mut wire, &mut requests).await;
    let alice = getuser(&["on"], "+@all", "~*");
    let user = ["ACL", "GETUSER", "vr:alice"];

    wire.send(&["HELLO", "3", "AUTH", "alice", "right-pw"])
        .await;
    sign_in_read(&mut requests, &user, LOADING).await;
    assert_eq!(wire.response().await, LOADING);
    assert_eq!(acl.metrics.auth_failures.get(), 0);

    for unavailable in [LOADING, FENCED] {
        wire.send(&["AUTH", "alice", "right-pw"]).await;
        for _ in 0..2 {
            sign_in_read(&mut requests, &user, &alice).await;
        }
        let Request::Fence { reply, .. } = request(&mut requests).await else {
            panic!("expected the subscription owner transfer fence");
        };
        assert!(reply.send(Err(Bytes::from_static(unavailable))).is_ok());
        assert_eq!(wire.response().await, unavailable);
        assert_eq!(acl.metrics.auth_failures.get(), 0);
        assert_eq!(
            acl.subscribers.users(),
            [Bytes::from_static(b"default")].into()
        );
    }
}

/// a password check without a verdict (here the backend closes the check connection and is
/// away then; the timeout of one that stalls or closes for ever is tested in auth.rs) answers LOADING
/// and signs nobody in
#[tokio::test]
async fn a_failed_password_check_is_loading_and_signs_nobody_in() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { drop(listener.accept().await) });
    let acl = Arc::new(Acl::with_initial(&addr, Vec::new()));
    acl.verified(Some("run"));
    let (mut wire, mut requests) = Wire::start_with(Mode::Quorum, acl.clone()).await;
    let user = getuser(&["on"], "+@all", "~*");
    wire.send(&["AUTH", "alice", "fixture"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &user).await;
    assert_eq!(wire.response().await, LOADING);
    assert_eq!(acl.metrics.auth_failures.get(), 0);
    wire.send(&["PING"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &user).await;
    assert_eq!(
        wire.response().await,
        b"-NOAUTH Authentication required.\r\n".as_slice()
    );
}
