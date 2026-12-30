//! the feed against a scripted backend: the test itself plays the replica.

use std::sync::{Arc, Mutex};

use tokio::{sync::mpsc, task::JoinHandle};
use valkeyraft_resp::{encode, parse_request};

use super::*;

/// a guard against a hang only
const GUARD: Duration = Duration::from_secs(50);
const MARKER: Option<(Slot, u64)> = Some((7, 1000));

async fn soon<T>(what: impl Future<Output = T>) -> T {
    timeout(GUARD, what).await.expect("a hang")
}

/// what the backend answers on the applier's connection
struct State {
    /// how often `NO ONE` gets -LOADING
    loading: usize,
    /// the primary that it had last
    replid: String,
    marker: [&'static str; 2],
    keys: &'static str,
    /// the first command that begins so gets this error, which repeats the command
    refuses: Option<&'static str>,
    /// the connection ends in place of an answer to a command that begins so
    ends: Option<&'static str>,
    sent: Vec<String>,
    /// the port that REPLICAOF named
    port: Option<u16>,
    /// the commands behind the release that came while that port still took connections
    open: Vec<String>,
}

struct Backend {
    applier: Option<Applier>,
    state: Arc<Mutex<State>>,
    /// where each REPLICAOF points to, and the password at that moment
    dials: mpsc::UnboundedReceiver<(u16, String)>,
}

type Ended = (Applier, Result<Loaded, LoadError>);

impl Backend {
    async fn new() -> Backend {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let applier = Applier::unchecked(listener.local_addr().unwrap().to_string()).await;
        let (mut stream, _) = listener.accept().await.unwrap();
        let state = Arc::new(Mutex::new(State {
            loading: 0,
            replid: "0".repeat(40),
            marker: ["7 1000"; 2],
            keys: "",
            refuses: None,
            ends: None,
            sent: Vec::new(),
            port: None,
            open: Vec::new(),
        }));
        let (dial, dials) = mpsc::unbounded_channel();
        let shared = state.clone();
        tokio::spawn(async move {
            let (mut unread, mut token) = (BytesMut::new(), String::new());
            loop {
                let Some((argv, used)) = parse_request(&unread).unwrap() else {
                    if stream.read_buf(&mut unread).await.unwrap_or(0) == 0 {
                        return;
                    }
                    continue;
                };
                unread.advance(used);
                let line = String::from_utf8(argv.join(&b" "[..])).unwrap();
                let reply = {
                    let mut state = shared.lock().unwrap();
                    state.sent.push(line.clone());
                    if let Some(port) = state.port
                        && !RELEASE.contains(&&line[..])
                        && std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
                    {
                        state.open.push(line.clone());
                    }
                    if state.ends.is_some_and(|ends| line.starts_with(ends)) {
                        return;
                    }
                    let refused = state
                        .refuses
                        .is_some_and(|refused| line.starts_with(refused));
                    let bulk = |text: &str| format!("${}\r\n{text}\r\n", text.len());
                    match line.split(' ').collect::<Vec<_>>()[..] {
                        _ if refused => format!("-ERR refused, with args {line}\r\n"),
                        ["CONFIG", "SET", "primaryauth", password] => {
                            token = password.to_owned();
                            "+OK\r\n".into()
                        }
                        ["REPLICAOF", "NO", "ONE"] if state.loading > 0 => {
                            state.loading -= 1;
                            "-LOADING valkey is loading\r\n".into()
                        }
                        ["REPLICAOF", _, port] if port != "ONE" => {
                            let port = port.parse().unwrap();
                            state.port = Some(port);
                            dial.send((port, token.clone())).unwrap();
                            "+OK\r\n".into()
                        }
                        ["INFO", "replication"] => bulk(&format!(
                            "role:master\r\nmaster_replid2:{}\r\n",
                            state.replid
                        )),
                        ["INFO", ..] => bulk(&format!(
                            "loading:0\r\nrole:master\r\nnumber_of_libraries:0\r\n{}\r\n",
                            state.keys
                        )),
                        ["GET", key] => match state.marker[usize::from(key != "__vr:applied")] {
                            "" => "$-1\r\n".into(),
                            text => bulk(text),
                        },
                        _ => "+OK\r\n".into(),
                    }
                };
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        Backend {
            applier: Some(applier),
            state,
            dials,
        }
    }

    fn set(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.state.lock().unwrap());
    }

    fn sent(&self) -> Vec<String> {
        self.state.lock().unwrap().sent.clone()
    }

    fn load(&mut self, rdb: Vec<u8>, end: RdbEnd, expected: Expected) -> JoinHandle<Ended> {
        self.load_within(rdb, end, expected, LoadDeadlines::default())
    }

    fn load_within(
        &mut self,
        rdb: Vec<u8>,
        end: RdbEnd,
        expected: Expected,
        deadlines: LoadDeadlines,
    ) -> JoinHandle<Ended> {
        let mut applier = self.applier.take().unwrap();
        tokio::spawn(async move {
            let mut feed = Feed::bind("127.0.0.1:0", "127.0.0.1").await.unwrap();
            feed.deadlines = deadlines;
            let loaded = feed.load(&mut applier, &rdb[..], end, expected).await;
            (applier, loaded)
        })
    }

    async fn dialed(&mut self) -> (u16, String) {
        soon(self.dials.recv()).await.unwrap()
    }

    /// a replica that has got the RDB of `load` up to its header, as valkey does it
    async fn replica(&mut self) -> Replica {
        let (port, token) = self.dialed().await;
        self.replica_at(port, &token).await
    }

    async fn replica_at(&mut self, port: u16, token: &str) -> Replica {
        let mut replica = Replica::new(port).await;
        replica.sign_in(token).await;
        let replid = replica.header().await;
        self.set(|state| state.replid = replid);
        replica
    }
}

struct Replica {
    stream: TcpStream,
    unread: BytesMut,
    mark: String,
}

fn commands(lines: &[&str]) -> Vec<u8> {
    let mut wire = BytesMut::new();
    for line in lines {
        encode::command(&mut wire, &line.split(' ').collect::<Vec<_>>());
    }
    wire.to_vec()
}

const PSYNC: &str = "PSYNC 1111111111111111111111111111111111111111 5";

impl Replica {
    async fn new(port: u16) -> Replica {
        Replica {
            stream: TcpStream::connect(("127.0.0.1", port)).await.unwrap(),
            unread: BytesMut::new(),
            mark: String::new(),
        }
    }

    async fn send(&mut self, wire: &[u8]) {
        self.stream.write_all(wire).await.unwrap();
    }

    async fn line(&mut self) -> String {
        loop {
            if let Some(end) = self.unread.iter().position(|&b| b == b'\n') {
                let line = self.unread.split_to(end + 1);
                return String::from_utf8(line.trim_ascii_end().to_vec()).unwrap();
            }
            assert_ne!(
                soon(self.stream.read_buf(&mut self.unread)).await.unwrap(),
                0
            );
        }
    }

    /// PING gets its answer before the token is sent, as valkey waits for it. the last command is on its way
    async fn sign_in(&mut self, token: &str) {
        self.send(&commands(&["PING"])).await;
        assert_eq!(self.line().await, "+PONG");
        let auth = format!("AUTH {token}");
        self.send(&commands(&[
            &auth,
            "REPLCONF listening-port 6379",
            "REPLCONF capa eof",
        ]))
        .await;
        for _ in 0..3 {
            assert_eq!(self.line().await, "+OK");
        }
        self.send(&commands(&[PSYNC])).await;
    }

    /// the replication id
    async fn header(&mut self) -> String {
        let line = self.line().await;
        let [first, replid, "0"] = line.split(' ').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        let mark = self.line().await;
        let mark = mark.strip_prefix("$EOF:").unwrap();
        assert_eq!((first, replid.len(), mark.len()), ("+FULLRESYNC", 40, 40));
        assert!(!PSYNC.contains(replid), "the id of the backend came back");
        self.mark = mark.to_owned();
        replid.to_owned()
    }

    async fn bytes(&mut self, len: usize) -> Vec<u8> {
        while self.unread.len() < len {
            assert_ne!(
                soon(self.stream.read_buf(&mut self.unread)).await.unwrap(),
                0
            );
        }
        self.unread.split_to(len).to_vec()
    }

    /// the RDB up to its mark
    async fn takes(&mut self, rdb: &[u8]) {
        assert!(self.bytes(rdb.len()).await == rdb);
        assert_eq!(self.bytes(40).await, self.mark.as_bytes());
    }

    async fn acknowledges(&mut self) {
        self.send(b"\n\n").await;
        self.send(&commands(&["REPLCONF ACK 0"])).await;
    }

    /// everything up to the end of the connection, or up to the mark, which must not come then
    async fn rest(&mut self) -> Vec<u8> {
        let marked = |got: &[u8], mark: &str| !mark.is_empty() && got.ends_with(mark.as_bytes());
        soon(async {
            // closed with unread bytes, it is reset
            while !marked(&self.unread, &self.mark)
                && matches!(self.stream.read_buf(&mut self.unread).await, Ok(1..))
            {}
        })
        .await;
        self.unread.to_vec()
    }
}

#[tokio::test]
async fn the_feed_probes_the_replica() {
    let feed = Feed::bind("127.0.0.1:0", "127.0.0.1").await.unwrap();
    let mut replica = Replica::new(feed.port).await;
    let (peer, ()) =
        soon(async { tokio::join!(feed.sign_in(), replica.sign_in(&feed.token)) }).await;
    crate::conn::check_tcp(&peer.stream);
}

/// an RDB of that many bytes
fn rdb(len: usize) -> (Vec<u8>, RdbEnd) {
    let body = len - rdb::START.len() - 1 - rdb::SUM_LEN;
    let mut bytes = rdb::START.to_vec();
    bytes.extend((0..body).map(|n| (n * 31 % 251) as u8));
    bytes.push(rdb::END);
    let crc64 = rdb::crc64(0, &bytes);
    bytes.extend(crc64.to_le_bytes());
    let len = len as u64;
    (bytes, RdbEnd { len, crc64 })
}

const RELEASE: [&str; 2] = ["REPLICAOF NO ONE", "CONFIG SET primaryauth "];

/// the listener of a load is gone
async fn closed(port: u16) {
    let error = TcpStream::connect(("127.0.0.1", port)).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
}

#[tokio::test]
async fn a_load_goes_out_whole_whatever_its_length() {
    let large = CHUNK + rdb::SUM_LEN;
    for len in [
        18,
        30,
        CHUNK,
        large - 1,
        large,
        large + 1,
        2 * CHUNK + 3,
        3 * CHUNK + 9,
    ] {
        let mut backend = Backend::new().await;
        let (bytes, end) = rdb(len);
        let load = backend.load(bytes.clone(), end, Expected::Marker(MARKER));
        let (port, token) = backend.dialed().await;
        let mut replica = backend.replica_at(port, &token).await;
        replica.takes(&bytes).await;
        replica.acknowledges().await;
        let (mut applier, loaded) = soon(load).await.unwrap();
        assert_eq!(loaded.unwrap().bytes, len as u64);
        assert_eq!(applier.marker(), MARKER);
        assert!(applier.contents().await.unwrap().is_empty());
        assert_eq!(token.len(), 64);
        let password = format!("CONFIG SET primaryauth {token}");
        let follow = format!("REPLICAOF 127.0.0.1 {port}");
        assert_eq!(
            backend.sent()[..4],
            [&password, &follow, RELEASE[0], RELEASE[1]]
        );
        closed(port).await;
    }
}

/// step 7 ends before step 8: a connection that comes behind the release would find nobody to answer it
#[tokio::test]
async fn the_port_is_closed_before_the_proof_begins() {
    for (expected, behind) in [
        (Expected::Marker(MARKER), "GET"),
        (Expected::Marker(Some((8, 1000))), "FLUSHALL"),
        (Expected::Empty, "INFO"),
    ] {
        let mut backend = Backend::new().await;
        let (bytes, end) = rdb(100);
        let load = backend.load(bytes.clone(), end, expected);
        let mut replica = backend.replica().await;
        replica.takes(&bytes).await;
        replica.acknowledges().await;
        let _ = soon(load).await.unwrap();
        let sent = backend.sent();
        let release = sent.iter().position(|line| line == RELEASE[1]).unwrap();
        assert!(sent[release..].iter().any(|line| line.starts_with(behind)));
        assert_eq!(backend.state.lock().unwrap().open, [""; 0]);
    }
}

/// a primary waits for the answer to PING before it sends the token, or sends all at once, and TCP cuts it
/// anywhere
#[tokio::test]
async fn the_commands_may_come_in_any_segments() {
    let (bytes, end) = rdb(100);
    let tail = [
        "REPLCONF listening-port 6379",
        "REPLCONF capa eof capa psync2",
        PSYNC,
    ];
    let len = commands(&tail).len() + commands(&["PING"]).len() + 85;
    for cut in (0..len).step_by(7) {
        let mut backend = Backend::new().await;
        let load = backend.load(bytes.clone(), end, Expected::Marker(MARKER));
        let (port, token) = backend.dialed().await;
        let auth = format!("AUTH {token}");
        let wire = commands(&[&["PING", &auth][..], &tail].concat());
        assert!(wire.len() >= len);
        let mut replica = Replica::new(port).await;
        replica.stream.set_nodelay(true).unwrap();
        replica.send(&wire[..cut]).await;
        sleep(Duration::from_millis(5)).await;
        replica.send(&wire[cut..]).await;
        for answer in ["+PONG", "+OK", "+OK", "+OK"] {
            assert_eq!(replica.line().await, answer, "cut at {cut}");
        }
        let replid = replica.header().await;
        backend.set(|state| state.replid = replid);
        replica.takes(&bytes).await;
        replica.acknowledges().await;
        soon(load).await.unwrap().1.unwrap();
    }
}

#[tokio::test]
async fn nobody_without_the_token_gets_more_than_a_pong() {
    let mut backend = Backend::new().await;
    let (bytes, end) = rdb(100);
    let load = backend.load(bytes.clone(), end, Expected::Marker(MARKER));
    let (port, token) = backend.dialed().await;
    let near = format!("AUTH {}x", &token[..63]);
    let short = format!("AUTH {}", &token[..63]);
    let user = format!("AUTH default {token}");
    let long = format!("AUTH {}", "x".repeat(MAX_COMMAND));
    let endless = [b"*2\r\n$4\r\nAUTH\r\n$16000\r\n", &[b'x'; 2000][..]].concat();
    let wrong = [
        commands(&["AUTH wrong", PSYNC]),
        commands(&[&near, PSYNC]),
        commands(&[&short, PSYNC]),
        commands(&[&user, PSYNC]),
        commands(&["AUTH", PSYNC]),
        commands(&["REPLCONF capa eof", PSYNC]),
        commands(&[PSYNC]),
        commands(&["PING", &long]),
        commands(&["PING a b c d e f g h i j k", PSYNC]),
        b"PSYNC ? -1\r\n".to_vec(),
        endless,
        vec![b'x'; 5000],
        b"*1000000\r\n".to_vec(),
        b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03 not a request\r\n".to_vec(),
    ];
    for wire in &wrong {
        for pings in [&[][..], &["PING"], &["PING", "PING"]] {
            let mut stranger = Replica::new(port).await;
            // it may be closed already
            let _ = stranger
                .stream
                .write_all(&[commands(pings), wire.clone()].concat())
                .await;
            let got = String::from_utf8(stranger.rest().await).unwrap();
            let text = String::from_utf8_lossy(wire);
            // a reset can take the answer away
            assert!(["", "+PONG\r\n"].contains(&got.as_str()), "{text}: {got}");
        }
    }
    let mut silent = Vec::new();
    for _ in 0..100 {
        silent.push(Replica::new(port).await);
    }
    let mut replica = backend.replica_at(port, &token).await;
    // a second one with the token is one too many, and so are those that said nothing
    let mut second = Replica::new(port).await;
    let _ = second.stream.write_all(&commands(&["PING"])).await;
    assert_eq!(second.rest().await, b"");
    for mut stranger in silent {
        assert_eq!(stranger.rest().await, b"");
    }
    replica.takes(&bytes).await;
    replica.acknowledges().await;
    soon(load).await.unwrap().1.unwrap();
}

/// the mark is what makes a load complete, and the last bytes of the RDB stay behind too
#[tokio::test]
async fn a_source_that_is_not_the_rdb_gets_no_mark() {
    type Named = fn(&SourceError) -> bool;
    for len in [100, 2 * CHUNK + 100] {
        let (good, end) = rdb(len);
        let changed = |at: usize| {
            let mut bytes = good.clone();
            bytes[at] ^= 1;
            bytes
        };
        let other = RdbEnd {
            crc64: end.crc64 ^ 1,
            ..end
        };
        let checksum: Named = |e| matches!(e, SourceError::Checksum { .. });
        let cases: [(&str, Vec<u8>, RdbEnd, Named); 8] = [
            ("a wrong byte", changed(20), end, checksum),
            ("a wrong byte at the end", changed(len - 10), end, checksum),
            ("a wrong checksum", changed(len - 1), end, checksum),
            ("another RDB", good.clone(), other, checksum),
            // its own checksum is right, and it is not what the caller has checked
            ("an RDB of that length", self::other(len), end, checksum),
            ("one byte less", good[..len - 1].to_vec(), end, |e| {
                matches!(e, SourceError::Short(_))
            }),
            ("nothing", Vec::new(), end, |e| {
                matches!(e, SourceError::Short(_))
            }),
            ("one byte more", [&good[..], b"x"].concat(), end, |e| {
                matches!(e, SourceError::Long(_))
            }),
        ];
        for (case, source, end, named) in cases {
            let mut backend = Backend::new().await;
            let load = backend.load(source, end, Expected::Marker(MARKER));
            let mut replica = backend.replica().await;
            let got = replica.rest().await;
            assert!(got.len() < len, "{case}: {} bytes", got.len());
            let mark = replica.mark.as_bytes();
            assert!(!got.windows(40).any(|part| part == mark), "{case}");
            match soon(load).await.unwrap().1 {
                Err(LoadError::Source(error)) => assert!(named(&error), "{case}: {error:?}"),
                other => panic!("{case}: {other:?}"),
            }
            assert_eq!(backend.sent()[2..], RELEASE, "{case}");
        }
    }
}

/// a good RDB with other bytes than those of `rdb`
fn other(len: usize) -> Vec<u8> {
    let (mut bytes, _) = rdb(len);
    bytes[20] ^= 1;
    let body = len - rdb::SUM_LEN;
    let sum = rdb::crc64(0, &bytes[..body]).to_le_bytes();
    bytes[body..].copy_from_slice(&sum);
    bytes
}

fn quick() -> LoadDeadlines {
    LoadDeadlines {
        ping: Duration::from_millis(30),
        ..LoadDeadlines::default()
    }
}

/// from the mark to `NO ONE`: valkey drops a primary that says nothing after its load, and loads again
#[tokio::test]
async fn the_backend_hears_pings_until_it_is_released() {
    let mut backend = Backend::new().await;
    let (bytes, end) = rdb(100);
    let load = backend.load_within(bytes.clone(), end, Expected::Marker(MARKER), quick());
    let mut replica = backend.replica().await;
    backend.set(|state| state.loading = 30);
    replica.takes(&bytes).await;
    let pings = PING_COMMAND.repeat(3);
    assert_eq!(replica.bytes(pings.len()).await, pings);
    assert!(!load.is_finished());
    replica.acknowledges().await;
    assert_eq!(replica.bytes(pings.len()).await, pings);
    assert!(backend.state.lock().unwrap().loading > 0, "released before");
    soon(load).await.unwrap().1.unwrap();
}

/// while the backend is in the replica role, nobody else can take the port that it dials with the token
#[tokio::test]
async fn a_failed_load_keeps_the_port_and_closes_each_connection_until_the_release() {
    let mut backend = Backend::new().await;
    let (bytes, end) = rdb(100);
    let load = backend.load(bytes[..50].to_vec(), end, Expected::Marker(MARKER));
    let (port, token) = backend.dialed().await;
    backend.set(|state| state.loading = 20);
    let mut replica = backend.replica_at(port, &token).await;
    replica.rest().await;
    let auth = format!("AUTH {token}");
    for _ in 0..5 {
        let mut again = Replica::new(port).await;
        let _ = again
            .stream
            .write_all(&commands(&["PING", &auth, PSYNC]))
            .await;
        assert_eq!(again.rest().await, b"");
    }
    assert!(backend.state.lock().unwrap().loading > 0, "released before");
    let (_, loaded) = soon(load).await.unwrap();
    assert!(matches!(loaded, Err(LoadError::Source(_))), "{loaded:?}");
    let sent = backend.sent();
    assert_eq!(sent.len(), 2 + 20 + 2, "{sent:?}");
    assert_eq!(sent[22..], RELEASE);
    closed(port).await;
}

/// each cause has its name, the backend is released, the applier goes on, and the token shows nowhere
#[tokio::test]
async fn a_failed_load_releases_the_backend() {
    let clear = [
        "FLUSHALL SYNC",
        "FUNCTION FLUSH SYNC",
        "SCRIPT FLUSH SYNC",
        "SLOWLOG RESET",
        "COMMANDLOG RESET large-request",
        "COMMANDLOG RESET large-reply",
        "HOTKEYS RESET",
    ];
    let asked = ["INFO replication", "GET __vr:applied", "GET __vr:verified"];
    let flushed = [&RELEASE[..], &asked, &clear].concat();
    let read = [
        &RELEASE[..],
        &asked[..1],
        &["INFO persistence replication memory keyspace"],
    ]
    .concat();
    type Named = fn(&LoadError) -> bool;
    let marker: Named = |e| {
        matches!(
            e,
            LoadError::Marker {
                expected: MARKER,
                ..
            }
        )
    };
    let cases: [(&str, Named, &[&str]); 11] = [
        (
            "nobody comes",
            |e| matches!(e, LoadError::NotConnected { .. }),
            &RELEASE,
        ),
        (
            "no token",
            |e| matches!(e, LoadError::NotConnected { .. }),
            &RELEASE,
        ),
        (
            "no PSYNC",
            |e| matches!(e, LoadError::NotConnected { .. }),
            &RELEASE,
        ),
        (
            "takes nothing",
            |e| matches!(e, LoadError::Stalled(_)),
            &RELEASE,
        ),
        (
            "closes in the middle",
            |e| matches!(e, LoadError::Dropped),
            &RELEASE,
        ),
        (
            "closes behind the mark",
            |e| matches!(e, LoadError::Dropped),
            &RELEASE,
        ),
        (
            "followed somebody else",
            |e| matches!(e, LoadError::Dropped),
            &[RELEASE[0], RELEASE[1], asked[0]],
        ),
        ("another marker", marker, &flushed),
        ("no verifier", marker, &flushed),
        ("no marker", marker, &flushed),
        (
            "keys",
            |e| matches!(e, LoadError::NotEmpty(found) if found.databases == [(3, 2)]),
            &read,
        ),
    ];
    for (case, named, end_of_it) in cases {
        let mut backend = Backend::new().await;
        // more than the buffers of two sockets hold
        let (bytes, end) = rdb(if case == "takes nothing" {
            32 << 20
        } else {
            3 * CHUNK
        });
        backend.set(|state| match case {
            "another marker" => state.marker = ["6 1000"; 2],
            "no verifier" => state.marker[1] = "",
            "no marker" => state.marker = [""; 2],
            "keys" => state.keys = "db3:keys=2,expires=0,avg_ttl=0\r\n",
            _ => {}
        });
        let expected = match case {
            "keys" => Expected::Empty,
            _ => Expected::Marker(MARKER),
        };
        // only the cases that wait for a deadline have a short one
        let mut deadlines = quick();
        match case {
            "nobody comes" | "no token" | "no PSYNC" => {
                deadlines.connect = Duration::from_millis(1500);
            }
            "takes nothing" => deadlines.stall = Duration::from_millis(500),
            _ => {}
        }
        let load = backend.load_within(bytes.clone(), end, expected, deadlines);
        let (port, token) = backend.dialed().await;
        let kept = match case {
            "nobody comes" => None,
            "no token" => {
                let mut replica = Replica::new(port).await;
                replica.send(&commands(&["PING"])).await;
                Some(replica)
            }
            "no PSYNC" => {
                let mut replica = Replica::new(port).await;
                let auth = format!("AUTH {token}");
                replica
                    .send(&commands(&["PING", &auth, "REPLCONF capa eof"]))
                    .await;
                Some(replica)
            }
            "takes nothing" => Some(backend.replica_at(port, &token).await),
            "closes in the middle" => {
                let mut replica = backend.replica_at(port, &token).await;
                replica.bytes(1000).await;
                None
            }
            _ => {
                let mut replica = backend.replica_at(port, &token).await;
                replica.takes(&bytes).await;
                if case == "followed somebody else" {
                    backend.set(|state| state.replid = "f".repeat(40));
                }
                if case != "closes behind the mark" {
                    replica.acknowledges().await;
                }
                (case != "closes behind the mark").then_some(replica)
            }
        };
        let (mut applier, loaded) = soon(load).await.unwrap();
        let error = loaded.unwrap_err();
        assert!(named(&error), "{case}: {error:?}");
        let shown = format!("{error} {error:?}");
        assert!(!shown.contains(&token), "{case}");
        if let LoadError::NotConnected { .. } = error {
            assert!(shown.contains("feed_listen") && shown.contains("feed_advertise"));
        }
        assert_eq!(backend.sent()[2..], *end_of_it, "{case}");
        assert_eq!(applier.marker(), None);
        applier.contents().await.expect(case);
        closed(port).await;
        drop(kept);
    }
}

/// both keys absent is the marker of a file that has none
#[tokio::test]
async fn a_file_without_a_marker_and_an_empty_one_load() {
    for expected in [Expected::Marker(None), Expected::Empty] {
        let mut backend = Backend::new().await;
        backend.set(|state| state.marker = [""; 2]);
        let (bytes, end) = rdb(100);
        let load = backend.load(bytes.clone(), end, expected);
        let mut replica = backend.replica().await;
        replica.takes(&bytes).await;
        replica.acknowledges().await;
        let (applier, loaded) = soon(load).await.unwrap();
        loaded.unwrap();
        assert_eq!(applier.marker(), None);
        assert!(
            !backend
                .sent()
                .iter()
                .any(|line| line.starts_with("FLUSHALL"))
        );
    }
}

/// the state of the backend is not known then, and the applier is of no use
#[tokio::test]
async fn a_failure_of_the_applier_poisons_it() {
    let (bytes, end) = rdb(100);
    for (refused, step) in [
        (true, "CONFIG SET primaryauth"),
        (true, "REPLICAOF 127"),
        (true, "REPLICAOF NO"),
        (false, "CONFIG SET primaryauth"),
        (false, "REPLICAOF 127"),
        (false, "REPLICAOF NO"),
        (false, "INFO"),
        (false, "GET"),
    ] {
        let mut backend = Backend::new().await;
        backend.set(|state| {
            if refused {
                state.refuses = Some(step);
            } else {
                state.ends = Some(step);
            }
        });
        let load = backend.load(bytes.clone(), end, Expected::Marker(MARKER));
        if !step.contains("primaryauth") && !step.contains("127") {
            let mut replica = backend.replica().await;
            replica.takes(&bytes).await;
            replica.acknowledges().await;
        }
        let (mut applier, loaded) = soon(load).await.unwrap();
        let error = loaded.unwrap_err();
        assert!(matches!(error, LoadError::Applier(_)), "{step}: {error:?}");
        let password = backend.sent()[0].split(' ').next_back().unwrap().to_owned();
        assert_eq!(password.len(), 64);
        assert!(!format!("{error} {error:?}").contains(&password), "{step}");
        let after = applier.contents().await;
        assert!(matches!(after, Err(Error::Poisoned)), "{after:?}");
    }
}

#[tokio::test]
async fn a_load_that_is_given_up_poisons_the_applier() {
    let backend = Backend::new().await;
    let mut applier = backend.applier.unwrap();
    let feed = Feed::bind("127.0.0.1:0", "127.0.0.1").await.unwrap();
    let port = feed.port;
    let (bytes, end) = rdb(100);
    let load = feed.load(&mut applier, &bytes[..], end, Expected::Marker(MARKER));
    assert!(timeout(Duration::from_millis(200), load).await.is_err());
    assert!(matches!(applier.contents().await, Err(Error::Poisoned)));
    closed(port).await;
}

#[tokio::test]
async fn an_address_that_cannot_be_listened_on_is_named() {
    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let error = Feed::bind(&addr, "127.0.0.1").await.map(drop).unwrap_err();
    assert!(error.to_string().contains(&addr), "{error}");
}
