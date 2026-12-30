//! the backend behind a unix socket, and who can reach it (docs/decisions.md section 2).
//! no socket passes the border of a docker machine on macOS, so the tests here put one of the host in
//! front of a backend. with VR_BACKEND_SOCKETS every test of this binary reaches its backend over the
//! socket of valkey itself: the tests then run in a linux container that shares a volume with the
//! backends (docs/TESTING.md).

use std::io;

use tokio::{
    io::{AsyncRead, AsyncWrite, copy_bidirectional},
    net::{UnixListener, UnixStream},
};
use valkeyraft_backend::{Checked, Draw, Hints, UNIX_PREFIX};

use super::*;

/// the docker volume with the sockets and where this process has it, `<volume>:<directory>`
fn shared() -> Option<(String, String)> {
    let shared = std::env::var("VR_BACKEND_SOCKETS").ok()?;
    let (volume, dir) = shared.split_once(':').expect("<volume>:<directory>");
    Some((volume.into(), dir.into()))
}

/// a private backend and the address of its socket, when the tests run over sockets
pub(super) fn backend() -> Option<(Private, String)> {
    let (volume, dir) = shared()?;
    let name = container_name();
    let path = format!("{dir}/{name}.sock");
    let mut flags = profile().unwrap().flags;
    flags.extend(["--unixsocket".into(), path.clone()]);
    let mount = format!("{volume}:{dir}");
    let docker = [
        "-p",
        "127.0.0.1::6379",
        "--env-file",
        ENV_FILE,
        "-v",
        &mount,
        // a load comes from the host, and on linux the name exists only with this
        "--add-host=host.docker.internal:host-gateway",
    ];
    let private = Private::create(&name, &docker, &flags).and_then(Private::start_created);
    let private = private.unwrap_or_else(|e| panic!("a backend with a socket: {e:#}"));
    Some((private, format!("{UNIX_PREFIX}{path}")))
}

async fn carry(
    mut client: impl AsyncRead + AsyncWrite + Unpin,
    mut server: impl AsyncRead + AsyncWrite + Unpin,
) {
    // either side can end first
    let _ = copy_bidirectional(&mut client, &mut server).await;
}

/// a connection of the test itself to the address of a backend
pub(super) async fn dial(addr: impl AsRef<str>) -> io::Result<TcpStream> {
    let Some(path) = addr.as_ref().strip_prefix(UNIX_PREFIX) else {
        return TcpStream::connect(addr.as_ref()).await;
    };
    let server = UnixStream::connect(path).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = TcpStream::connect(listener.local_addr()?).await?;
    let (inner, _) = listener.accept().await?;
    client.set_nodelay(true)?;
    inner.set_nodelay(true)?;
    tokio::spawn(carry(inner, server));
    Ok(client)
}

/// the address of a socket that leads to `target`
fn in_front_of(target: &str) -> String {
    let name = format!(
        "vr-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    );
    let path = std::env::temp_dir().join(name);
    // a run before this one can have had the same pid
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).unwrap();
    let addr = format!("{UNIX_PREFIX}{}", path.display());
    let target = target.to_owned();
    tokio::spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((client, _)) = listener.accept().await {
            let server = dial(&target).await.unwrap();
            server.set_nodelay(true).unwrap();
            connections.spawn(carry(client, server));
        }
    });
    addr
}

/// what the node gets for the address of a relay: a socket too, when the tests run over sockets
pub(super) fn front(addr: String) -> String {
    match shared() {
        Some(_) => in_front_of(&addr),
        None => addr,
    }
}

/// a backend and the address of a socket that leads to it
fn behind_socket() -> (Backend, String) {
    let backend = super::backend();
    let addr = if backend.addr.starts_with(UNIX_PREFIX) {
        backend.addr.clone()
    } else {
        in_front_of(&backend.addr)
    };
    (backend, addr)
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_loading_question_goes_over_a_socket() {
    let (_backend, addr) = behind_socket();
    assert_eq!(loading_process(&addr).await.unwrap(), None);
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_read_pool_goes_over_a_socket() {
    let (backend, addr) = behind_socket();
    let mut admin = dial(&backend.addr).await.unwrap();
    command(&mut admin, &["SET", "k", "v"]).await;
    let pool = ReadPool::connect(&addr, 1).await.unwrap();
    for resp3 in [false, true] {
        let read = pool.exec(0, resp3, &argv(&["GET", "k"])).await.unwrap();
        assert_eq!(&read[..], b"$1\r\nv\r\n", "resp3 {resp3}");
    }
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_flagged_reader_goes_over_a_socket() {
    let (backend, addr) = behind_socket();
    let mut admin = dial(&backend.addr).await.unwrap();
    command(&mut admin, &["SET", "k", "v", "PXAT", "1"]).await;
    command(&mut admin, &["SET", "live", "v"]).await;
    let mut reader = FlaggedReader::connect(&addr).await.unwrap();
    let deadlines = reader.deadlines(0, &argv(&["live", "none"])).await;
    assert_eq!(deadlines.unwrap(), [-1, -2]);
}

/// the applier, the observer that it opens for a window without replies, and the marker that another
/// connection reads
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_applier_and_its_observer_go_over_a_socket() {
    let (backend, addr) = behind_socket();
    let t0 = now_ms();
    let log = silent_log(t0);
    let mut applier = rebuilt(&addr).await;
    applier.apply_batch(&unreceived(&log, 0)).await.unwrap();
    assert_eq!(published_marker(&addr).await.unwrap(), Some((5, t0 + 5)));
    let mut admin = dial(&backend.addr).await.unwrap();
    let list = command(&mut admin, &["LRANGE", "l", "0", "-1"]).await;
    let want = b"*4\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n";
    assert_eq!(&list[..], want, "four moves of four");
    let clients = command(&mut admin, &["CLIENT", "LIST"]).await;
    let clients = String::from_utf8_lossy(&clients).into_owned();
    assert_eq!(
        clients.matches(" cmd=client|list ").count(),
        2,
        "the observer and this one: {clients}"
    );
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_pinned_connection_goes_over_a_socket() {
    let (backend, addr) = behind_socket();
    for resp3 in [false, true] {
        let mut pin = Pinned::connect_with_protocol(&addr, resp3).await.unwrap();
        exchange(&mut pin, &[&["SUBSCRIBE", "c"]]).await;
        assert!(pin.is_idle());
        let mut admin = dial(&backend.addr).await.unwrap();
        let publish = command(&mut admin, &["PUBLISH", "c", "m"]).await;
        assert_eq!(&publish[..], b":1\r\n");
        // is_idle looks at the socket itself
        tokio::time::timeout(Duration::from_secs(10), async {
            while pin.is_idle() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the message shows on the socket");
        let frames = exchange(&mut pin, &[]).await;
        assert!(frames[0].ends_with("$1\r\nc\r\n$1\r\nm\r\n"), "{frames:?}");
    }
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_hints_go_over_a_socket() {
    let (backend, addr) = behind_socket();
    let mut admin = dial(&backend.addr).await.unwrap();
    command(&mut admin, &["SADD", "s", "m"]).await;
    let hints = Hints::new(&addr);
    hints.open(Pinned::connect(&addr).await.unwrap().run_id());
    let key = Bytes::from_static(b"s");
    let draw = Draw {
        key: &key,
        needed: 1,
        spares: 0,
    };
    // the second draw is on the connection that the first one gave back
    for _ in 0..2 {
        let drawn: Vec<Bytes> = hints
            .draw(0, &[draw], |all: &mut Vec<Bytes>, _, drawn| {
                all.extend(drawn.members)
            })
            .await;
        assert_eq!(drawn, ["m"]);
    }
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_check_of_a_password_goes_over_a_socket() {
    let (backend, addr) = behind_socket();
    let mut admin = dial(&backend.addr).await.unwrap();
    command(&mut admin, &["ACL", "SETUSER", "vr:a", "on", ">abc"]).await;
    let run_id = super::process(&addr).await;
    let mut auth = AuthCheck::new(&addr);
    for (password, right) in [(b"abc", true), (b"abd", false)] {
        let judged = auth.check(&run_id, b"vr:a", password).await;
        assert_eq!(judged.unwrap(), Some(right));
    }
}

/// what the check says of a backend
#[derive(Debug)]
enum Said {
    /// others cannot reach it: no warning
    Safe,
    /// refused with this text unless the node permits an exposed backend
    Exposed(&'static str),
    /// a configuration error with this text
    Refused(&'static str),
    /// valkey itself lets nobody from outside in
    Away,
}
use Said::{Away, Exposed, Refused, Safe};

/// the check of a backend, and what it writes to the log
async fn checked(addr: &str, allow_insecure: bool) -> (Result<Checked, Error>, String) {
    // with one subscriber only, a thread without it can switch a log call off for the whole process
    let _ = tracing_subscriber::fmt().with_writer(io::sink).try_init();
    let path = std::env::temp_dir().join(format!("{}.log", container_name()));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Arc::new(std::fs::File::create(&path).unwrap()));
    let capture = tracing::subscriber::set_default(subscriber.finish());
    let opened = Checked::connect(addr, allow_insecure).await;
    drop(capture);
    let warned = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    (opened, warned)
}

/// each state of a backend, as a node sees it over TCP from another host and over its socket. for a
/// backend in a container this host is another one, so the three safe states show only over the socket
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn each_state_of_a_backend_is_told() {
    const SECRET: &str = "a-secret-of-the-operator";
    const PASSWORD: Said = Refused("the backend demands a password");
    let wide = "on port 6379 with bind \"0.0.0.0\", which is more than loopback addresses, and \
                protected-mode is not yes";
    let set = |settings: &[&'static str]| [&["CONFIG", "SET"], settings].concat();
    let states = [
        (set(&["port", "6379"]), Exposed(wide), Exposed(wide)),
        (
            set(&["bind", "*"]),
            Exposed("with bind \"*\""),
            Exposed("with bind \"*\""),
        ),
        (set(&["port", "0"]), Away, Safe),
        (set(&["bind", "127.0.0.1"]), Away, Safe),
        (
            set(&["bind", "localhost"]),
            Away,
            Exposed("with bind \"localhost\""),
        ),
        (set(&["protected-mode", "yes"]), Away, Safe),
        (set(&["requirepass", SECRET]), PASSWORD, PASSWORD),
        (
            set(&["requirepass", SECRET, "protected-mode", "yes"]),
            PASSWORD,
            PASSWORD,
        ),
        // the last one: CONFIG SET does not switch the user on again
        (vec!["ACL", "SETUSER", "default", "off"], PASSWORD, PASSWORD),
    ];

    let over_socket = backend();
    let over_tcp = over_socket
        .is_none()
        .then(|| start_private(true, &["--env-file", ENV_FILE]));
    let addr = match (&over_socket, &over_tcp) {
        (Some((_, addr)), _) => addr.as_str(),
        (None, Some(private)) => private.addr(),
        (None, None) => unreachable!(),
    };
    // it stays open and signed in through all that follows
    let mut admin = dial(addr).await.unwrap();
    for (state, from_outside, through_socket) in states {
        for change in [
            &set(&[
                "port",
                "6379",
                "bind",
                "0.0.0.0",
                "protected-mode",
                "no",
                "requirepass",
                "",
            ]),
            &state,
        ] {
            let reply = command(&mut admin, change).await;
            assert_eq!(&reply[..], b"+OK\r\n", "{change:?}");
        }
        let (opened, warned) = checked(addr, false).await;
        let said = opened.as_ref().map(drop).map_err(ToString::to_string);
        let want = match &over_socket {
            Some(_) => through_socket,
            None => from_outside,
        };
        let holds = match (&want, &opened) {
            (Safe, Ok(_)) => warned.is_empty(),
            (Exposed(text), Err(Error::Config(told))) => {
                told.contains(text)
                    && told.contains("allow_insecure")
                    && Checked::connect(addr, true).await.is_ok()
            }
            (Refused(text), Err(Error::Config(told))) => told.starts_with(text),
            (Away, Err(Error::Io(_) | Error::Closed)) => true,
            (Away, Err(Error::Backend(reply))) => reply.starts_with("-DENIED"),
            _ => false,
        };
        assert!(
            holds,
            "{state:?}: {want:?}, not {said:?} with the log {warned:?}"
        );
        assert!(!format!("{said:?}{warned}").contains(SECRET), "{state:?}");
    }
}

/// the setting of the file in deploy/ is 700, and nothing else here looks at it
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_socket_for_every_user_of_the_host_gives_a_warning() {
    let mut flags = profile().unwrap().flags;
    let open = ["--unixsocket", "/tmp/v.sock", "--unixsocketperm", "777"];
    flags.extend(open.map(String::from));
    let docker = ["-p", "127.0.0.1::6379", "--env-file", ENV_FILE];
    let private = Private::create(&container_name(), &docker, &flags)
        .and_then(Private::start_created)
        .unwrap();
    let (opened, warned) = checked(private.addr(), true).await;
    assert!(opened.is_ok());
    assert!(
        warned.contains("unixsocketperm is 777: every user of this host")
            && warned.contains("backend_socket_open"),
        "{warned}"
    );
}
