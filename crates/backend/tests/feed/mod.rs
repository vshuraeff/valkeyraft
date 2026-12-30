//! the load of an RDB into a real backend, and what a node asks a backend and tells it as a whole
//! (docs/decisions.md C9 and C10).

use std::{path::PathBuf, pin::Pin, task, time::Instant};

use tokio::io::{AsyncRead, ReadBuf};
use valkeyraft_backend::{
    Checked, Clear, Contents, Deadlines, Expected, Feed, LoadError, Loaded, RdbEnd, SourceError,
    backend_contents,
};
use valkeyraft_proto::VERIFIED_KEY;

use super::{
    take::{HOLD, info, populate, set, take},
    *,
};

/// a container reaches the host through the bridge gateway on linux, and that does not reach the loopback
/// interface
const LISTEN: &str = if cfg!(target_os = "linux") {
    "0.0.0.0:0"
} else {
    "127.0.0.1:0"
};
const ADVERTISE: &str = "host.docker.internal";
/// a guard against a hang only
const GUARD: Duration = Duration::from_secs(120);

pub(super) async fn load(
    applier: &mut Applier,
    rdb: impl AsyncRead + Unpin,
    end: RdbEnd,
    expected: Expected,
) -> Result<Loaded, LoadError> {
    let feed = Feed::bind(LISTEN, ADVERTISE).await.unwrap();
    let load = feed.load(applier, rdb, end, expected);
    tokio::time::timeout(GUARD, load).await.expect("a hang")
}

async fn admin(addr: &str) -> TcpStream {
    dial(addr).await.unwrap()
}

async fn ok(admin: &mut TcpStream, line: &str) {
    let words: Vec<_> = line.split(' ').collect();
    assert_eq!(command(admin, &words).await, "+OK\r\n", "{line}");
}

async fn text(admin: &mut TcpStream, words: &[&str]) -> String {
    String::from_utf8_lossy(&command(admin, words).await).into_owned()
}

/// the backend as it is, whatever it holds
async fn applier(addr: &str) -> Applier {
    Applier::inspect(addr, true).await.unwrap().0
}

async fn rdb_of(applier: &mut Applier) -> (Vec<u8>, RdbEnd) {
    let mut rdb = Vec::new();
    let snapshot = take(applier, Deadlines::new(HOLD)).await;
    let end = snapshot.read(|bytes| {
        rdb.extend(bytes);
        Ok(())
    });
    let end = end.await.unwrap();
    (rdb, end)
}

const LIBRARY: &str = "#!lua name=someone
redis.register_function('greet', function() return 'hello' end)";

async fn library(admin: &mut TcpStream, code: &str) {
    let reply = text(admin, &["FUNCTION", "LOAD", code]).await;
    assert!(reply.starts_with('$'), "{reply}");
}

/// neither a replica nor in possession of a password
async fn released(admin: &mut TcpStream) {
    assert_eq!(info(admin, "role").await, "master");
    let password = text(admin, &["CONFIG", "GET", "primaryauth"]).await;
    assert_eq!(password, "*2\r\n$11\r\nprimaryauth\r\n$0\r\n\r\n");
}

/// a file that goes away with the test
pub(super) struct Kept(pub PathBuf);

impl Kept {
    pub fn new() -> Kept {
        Kept(std::env::temp_dir().join(container_name()))
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// counts what the feed asks for at once
struct Counted<R>(R, Arc<AtomicUsize>);

impl<R: AsyncRead + Unpin> AsyncRead for Counted<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> task::Poll<std::io::Result<()>> {
        self.1.fetch_max(buf.remaining(), Ordering::Relaxed);
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

/// resident memory of this process in KiB
fn resident() -> u64 {
    let pid = std::process::id().to_string();
    let ps = Command::new("ps").args(["-o", "rss=", "-p", &pid]).output();
    let ps = String::from_utf8(ps.unwrap().stdout).unwrap();
    ps.trim().parse().unwrap()
}

/// the second half of the test of a take of 1 GiB
pub(super) async fn a_large_file_loads_in_pieces(
    file: &Kept,
    end: RdbEnd,
    held: Option<(Slot, u64)>,
) {
    let c = backend();
    let mut applier = rebuilt(&c.addr).await;
    let largest = Arc::new(AtomicUsize::new(0));
    let source = Counted(
        tokio::fs::File::open(&file.0).await.unwrap(),
        largest.clone(),
    );
    let before = resident();
    let peak = Arc::new(AtomicUsize::new(0));
    let highest = peak.clone();
    let watch = tokio::spawn(async move {
        loop {
            highest.fetch_max(resident() as usize, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let feed = Feed::bind(LISTEN, ADVERTISE).await.unwrap();
    let loaded = feed.load(&mut applier, source, end, Expected::Marker(held));
    let loaded = loaded.await.unwrap();
    watch.abort();
    let seconds = loaded.took.as_secs_f64();
    println!(
        "load of {} bytes in {seconds:.2} s, {:.0} MB/s; resident {before} KiB before, at most {} KiB",
        loaded.bytes,
        loaded.bytes as f64 / 1e6 / seconds,
        peak.load(Ordering::Relaxed)
    );
    assert_eq!(loaded.bytes, end.len);
    let largest = largest.load(Ordering::Relaxed);
    assert!(largest <= 1 << 20, "a piece of {largest}");
    assert_eq!(published_marker(&c.addr).await.unwrap(), held);
}

/// for each database: each key with its deadline and its digest. on a flagged connection
async fn sweep(admin: &mut TcpStream) -> Vec<String> {
    let mut found = Vec::new();
    for db in 0..17 {
        ok(admin, &format!("SELECT {db}")).await;
        let keys = command(admin, &["KEYS", "*"]).await;
        let mut keys: Vec<_> = split_array(&keys)
            .unwrap()
            .into_iter()
            .map(|key| Bytes::copy_from_slice(valkeyraft_resp::parse_bulk(key).unwrap()))
            .collect();
        keys.sort();
        for key in keys {
            let deadline = command(admin, &[&b"PEXPIRETIME"[..], &key[..]]).await;
            let digest = command(admin, &[&b"DEBUG"[..], b"DIGEST-VALUE", &key[..]]).await;
            found.push(format!("{db} {key:?} {deadline:?} {digest:?}"));
        }
    }
    found.push(text(admin, &["DEBUG", "DIGEST"]).await);
    found.push(text(admin, &["FUNCTION", "LIST", "WITHCODE"]).await);
    found
}

/// every type in 17 databases, with deadlines of every kind, over an old dataset
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_load_gives_the_dataset_of_the_source() {
    let (source, target) = (backend(), backend());
    let mut writer = rebuilt(&source.addr).await;
    let t0 = now_ms();
    let first = [(
        0,
        entry(EntryKind::Cmd, 0, t0, 0, &["n"], &[&["SET", "n", "1"]]),
        false,
    )];
    writer.apply_batch(&items(&first)).await.unwrap();
    let held = writer.marker();
    let mut from = admin(&source.addr).await;
    ok(&mut from, "CLIENT IMPORT-SOURCE ON").await;
    library(&mut from, LIBRARY).await;
    let (soon, later) = ((t0 + 1500).to_string(), (t0 + 3_600_000).to_string());
    for db in 0..17 {
        ok(&mut from, &format!("SELECT {db}")).await;
        for line in [
            "SET string some",
            "SET number 12",
            "APPEND raw abc",
            "SETBIT bits 1000 1",
            "RPUSH list a b c",
            "SADD numbers 1 2 3",
            "SADD set a b c",
            "HSET hash f v g w",
            "ZADD zset 1 a 2.5 b",
            "XADD stream 1-1 f v",
            "PFADD hll a b c",
            "GEOADD geo 13.36 38.11 palermo",
            "HSET fields gone v kept w stays x",
            "SET zero v",
            "SET past v",
            "SET future v",
            "PEXPIREAT zero 0",
            &format!("PEXPIREAT past {}", t0 - 1000),
            &format!("PEXPIREAT future {later}"),
            &format!("HPEXPIREAT fields {soon} FIELDS 1 gone"),
            &format!("HPEXPIREAT fields {later} FIELDS 1 kept"),
        ] {
            let words: Vec<_> = line.split(' ').collect();
            let reply = text(&mut from, &words).await;
            assert!(!reply.starts_with('-'), "{line}: {reply}");
        }
    }
    populate(&mut from, "3000", "many", "300").await;
    while now_ms() < t0 + 2000 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut into = admin(&target.addr).await;
    ok(&mut into, "CLIENT IMPORT-SOURCE ON").await;
    ok(&mut into, "SET old v").await;
    library(
        &mut into,
        &LIBRARY.replace("someone", "old").replace("greet", "bye"),
    )
    .await;
    let mut applier = applier(&target.addr).await;
    let run_id = applier.run_id().await.unwrap();

    let (rdb, end) = rdb_of(&mut writer).await;
    let loaded = load(&mut applier, &rdb[..], end, Expected::Marker(held)).await;
    assert_eq!(loaded.unwrap().bytes, rdb.len() as u64);
    assert_eq!(applier.marker(), held);
    let (wanted, got) = (sweep(&mut from).await, sweep(&mut into).await);
    assert!(wanted.len() > 17 * 15 + 3000, "{}", wanted.len());
    assert_eq!(got, wanted);
    assert_eq!(info(&mut into, "expired_keys").await, "0");
    let fields = [
        "HPEXPIRETIME",
        "fields",
        "FIELDS",
        "3",
        "gone",
        "kept",
        "stays",
    ];
    let deadlines = format!("*3\r\n:{soon}\r\n:{later}\r\n:-1\r\n");
    assert_eq!(text(&mut into, &fields).await, deadlines);
    released(&mut into).await;
    assert_eq!(applier.run_id().await.unwrap(), run_id);

    // the applier goes on behind the marker that it loaded, on both backends alike
    let next = [
        (0, Value::Noop, false),
        (
            1,
            entry(EntryKind::Cmd, 1, t0 + 1, 0, &["n"], &[&["INCR", "n"]]),
            false,
        ),
    ];
    for applier in [&mut writer, &mut applier] {
        let out = applier.apply_batch(&items(&next)).await.unwrap();
        assert_eq!(slots(&out), [(0, false), (1, true)]);
        assert_eq!(replies(&out[1]), [":2\r\n"]);
    }
}

/// a node that adopts an empty backend proves the way from the backend to itself
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_rdb_of_an_empty_backend_leaves_it_empty() {
    let c = backend();
    let mut control = admin(&c.addr).await;
    let mut applier = applier(&c.addr).await;
    let run_id = applier.run_id().await.unwrap();
    applier.clear(Clear::BesideKeys).await.unwrap();
    let (rdb, end) = rdb_of(&mut applier).await;
    load(&mut applier, &rdb[..], end, Expected::Empty)
        .await
        .unwrap();
    assert!(applier.contents().await.unwrap().is_empty());
    assert_eq!(applier.marker(), None);
    released(&mut control).await;
    assert_eq!(applier.run_id().await.unwrap(), run_id);

    // an address that the backend cannot reach (TEST-NET-1)
    let feed = Feed::bind(LISTEN, "192.0.2.1").await.unwrap();
    let started = Instant::now();
    let error = feed
        .load(&mut applier, &rdb[..], end, Expected::Empty)
        .await
        .unwrap_err();
    let within = started.elapsed();
    assert!(matches!(error, LoadError::NotConnected { .. }), "{error:?}");
    let said = error.to_string();
    assert!(
        said.contains("feed_listen") && said.contains("feed_advertise"),
        "{said}"
    );
    assert!((10..13).contains(&within.as_secs()), "{within:?}");
    released(&mut control).await;

    // somebody writes into it meanwhile, and that is kept
    ok(&mut control, "SET k v").await;
    library(&mut control, LIBRARY).await;
    let (rdb, end) = rdb_of(&mut applier).await;
    match load(&mut applier, &rdb[..], end, Expected::Empty).await {
        Err(LoadError::NotEmpty(found)) => {
            assert_eq!((found.libraries, &found.databases[..]), (1, &[(0, 1)][..]));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(text(&mut control, &["GET", "k"]).await, bulk("v"));
}

/// a load that did not end leaves nothing, and the next one is as good as a first one
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_source_that_breaks_or_is_wrong_leaves_an_empty_backend() {
    let (source, target) = (backend(), backend());
    let mut from = admin(&source.addr).await;
    library(&mut from, LIBRARY).await;
    set(&mut from, "rdbcompression", "no").await;
    populate(&mut from, "2000", "k", "4096").await;
    let mut writer = applier(&source.addr).await;
    let (rdb, end) = rdb_of(&mut writer).await;
    let mut applier = rebuilt(&target.addr).await;
    let run_id = applier.run_id().await.unwrap();
    let mut into = admin(&target.addr).await;
    let with = |at: usize| {
        let mut rdb = rdb.clone();
        rdb[at] ^= 1;
        rdb
    };
    let other = RdbEnd {
        crc64: end.crc64 ^ 1,
        ..end
    };
    let sources = [
        ("half", rdb[..rdb.len() / 2].to_vec(), end),
        ("a byte too short", rdb[..rdb.len() - 1].to_vec(), end),
        ("a byte too long", [&rdb[..], b"x"].concat(), end),
        ("a wrong byte in a value", with(rdb.len() / 2), end),
        ("a wrong byte in the checksum", with(rdb.len() - 1), end),
        ("not the RDB that was checked", rdb.clone(), other),
    ];
    for (case, bytes, end) in sources {
        let error = load(&mut applier, &bytes[..], end, Expected::Marker(None)).await;
        let named = match error {
            Err(LoadError::Source(SourceError::Short(_))) => "short",
            Err(LoadError::Source(SourceError::Long(_))) => "long",
            Err(LoadError::Source(SourceError::Checksum { .. })) => "checksum",
            other => panic!("{case}: {other:?}"),
        };
        println!("{case}: {named}");
        let found = applier.contents().await.unwrap();
        assert!(found.is_empty(), "{case}: {found}");
        released(&mut into).await;
        load(&mut applier, &rdb[..], end_of(&rdb), Expected::Marker(None))
            .await
            .unwrap();
        assert_eq!(sweep(&mut into).await, sweep(&mut from).await, "{case}");
        applier.clear(Clear::All).await.unwrap();
    }
    assert_eq!(applier.run_id().await.unwrap(), run_id);
}

fn end_of(rdb: &[u8]) -> RdbEnd {
    RdbEnd {
        len: rdb.len() as u64,
        crc64: u64::from_le_bytes(*rdb.last_chunk().unwrap()),
    }
}

/// the file can hold function libraries too, and they go with it
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_dataset_with_another_marker_is_flushed() {
    let (source, target) = (backend(), backend());
    let mut from = admin(&source.addr).await;
    library(&mut from, LIBRARY).await;
    ok(&mut from, "SET k v").await;
    let mut writer = applier(&source.addr).await;
    let mut applier = rebuilt(&target.addr).await;
    ok(&mut from, "SELECT 16").await;
    for (saved, expected, found) in [
        (["6 1000", "6 1000"], Some((7, 1000)), ["6 1000", "6 1000"]),
        (["7 1000", "6 1000"], Some((7, 1000)), ["7 1000", "6 1000"]),
        (
            ["pending", "7 1000"],
            Some((7, 1000)),
            ["pending", "7 1000"],
        ),
        (["7 1000", "7 1000"], None, ["7 1000", "7 1000"]),
    ] {
        for (key, value) in [(MARKER_KEY, saved[0]), (VERIFIED_KEY, saved[1])] {
            assert_eq!(command(&mut from, &["SET", key, value]).await, "+OK\r\n");
        }
        let (rdb, end) = rdb_of(&mut writer).await;
        match load(&mut applier, &rdb[..], end, Expected::Marker(expected)).await {
            Err(LoadError::Marker {
                expected: wanted,
                found: got,
            }) => {
                assert_eq!((wanted, got), (expected, found.map(String::from)));
            }
            other => panic!("{other:?}"),
        }
        let left = applier.contents().await.unwrap();
        assert!(left.is_empty(), "{left}");
    }
    // a key of another type is not an absent one
    ok(&mut from, "FLUSHDB").await;
    assert_eq!(
        command(&mut from, &["RPUSH", MARKER_KEY, "x"]).await,
        ":1\r\n"
    );
    let (rdb, end) = rdb_of(&mut writer).await;
    let error = load(&mut applier, &rdb[..], end, Expected::Marker(None)).await;
    assert!(matches!(error, Err(LoadError::Marker { .. })), "{error:?}");
    assert!(applier.contents().await.unwrap().is_empty());
}

fn logs(container: &str) -> String {
    let logs = Command::new("docker")
        .args(["logs", container])
        .output()
        .unwrap();
    String::from_utf8_lossy(&[logs.stdout, logs.stderr].concat()).into_owned()
}

/// a process of its own that reaches the host
fn private(change: impl FnOnce(&mut Vec<String>)) -> Private {
    let mut flags = profile().unwrap().flags;
    change(&mut flags);
    let host = "--add-host=host.docker.internal:host-gateway";
    let docker = ["-p", "127.0.0.1::6379", host, "--env-file", ENV_FILE];
    Private::create(&container_name(), &docker, &flags)
        .and_then(Private::start_created)
        .unwrap()
}

/// the applier can be slow to end the replica role: the backend drops a primary that is silent for
/// `repl-timeout` and would load once more
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_backend_that_is_released_late_loads_once() {
    let c = private(|_| {});
    let mut control = admin(c.addr()).await;
    let mut source = applier(c.addr()).await;
    let (rdb, end) = rdb_of(&mut source).await;
    set(&mut control, "repl-timeout", "2").await;
    let watcher: Watcher = Box::new(|argv| {
        if argv[0] == "REPLICAOF" && argv[1] == "NO" {
            Meet::Hold
        } else {
            Meet::Pass
        }
    });
    let (addr, relay, _task) = Relay::start(c.addr(), Some(watcher)).await;
    let mut applier = applier(&addr).await;
    let loads = |logs: &str| logs.matches("Full resync from primary").count();
    let before = loads(&logs(c.id()));
    let load = tokio::spawn(async move {
        load(&mut applier, &rdb[..], end, Expected::Empty)
            .await
            .map(|loaded| (applier, loaded))
    });
    relay.held.notified().await;
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert_eq!(info(&mut control, "master_link_status").await, "up");
    relay.go.notify_one();
    load.await.unwrap().unwrap();
    assert_eq!(loads(&logs(c.id())) - before, 1);
    released(&mut control).await;
}

/// the backend signs in although strangers hold the feed
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_load_passes_a_hundred_silent_connections() {
    let c = backend();
    let mut applier = applier(&c.addr).await;
    let (rdb, end) = rdb_of(&mut applier).await;
    let reserved = TcpListener::bind(LISTEN).await.unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let listen = LISTEN.replace(":0", &format!(":{port}"));
    let feed = Feed::bind(&listen, ADVERTISE).await.unwrap();
    let mut strangers = Vec::new();
    for n in 0..100 {
        let mut stranger = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        if n % 2 == 0 {
            stranger
                .write_all(b"*2\r\n$4\r\nAUTH\r\n$64\r\n")
                .await
                .unwrap();
        }
        strangers.push(stranger);
    }
    let loaded = feed.load(&mut applier, &rdb[..], end, Expected::Empty);
    tokio::time::timeout(GUARD, loaded).await.unwrap().unwrap();
    for mut stranger in strangers {
        let mut got = Vec::new();
        // closed with unread bytes, it is reset
        let _ = stranger.read_to_end(&mut got).await;
        assert_eq!(got, b"");
    }
    let error = TcpStream::connect(("127.0.0.1", port)).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
}

/// each of these backends is in use, although some have no key
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn the_reading_of_an_empty_backend_sees_every_use() {
    let c = private(|flags| {
        let at = flags.iter().position(|flag| flag == "--databases").unwrap();
        flags[at + 1] = "32".into();
    });
    let mut control = admin(c.addr()).await;
    let empty = Contents {
        loading: false,
        primary: true,
        libraries: 0,
        databases: Vec::new(),
    };
    assert_eq!(backend_contents(c.addr()).await.unwrap(), empty);
    assert!(empty.is_empty());
    ok(&mut control, "CLIENT IMPORT-SOURCE ON").await;
    for (db, line) in [
        (0, "SET k v"),
        (16, "SET k v"),
        (0, "SET k v PXAT 1000"),
        (20, "SET k v"),
    ] {
        ok(&mut control, &format!("SELECT {db}")).await;
        ok(&mut control, line).await;
        let found = backend_contents(c.addr()).await.unwrap();
        assert_eq!(found.databases, [(db, 1)], "{line}");
        assert!(!found.is_empty(), "{line}");
        ok(&mut control, "FLUSHALL").await;
    }
    library(&mut control, LIBRARY).await;
    let found = backend_contents(c.addr()).await.unwrap();
    assert_eq!(
        found,
        Contents {
            libraries: 1,
            ..empty.clone()
        }
    );
    assert!(!found.is_empty());
    ok(&mut control, "FUNCTION FLUSH").await;
    ok(&mut control, "REPLICAOF 127.0.0.1 1").await;
    let found = backend_contents(c.addr()).await.unwrap();
    assert_eq!(
        found,
        Contents {
            primary: false,
            ..empty.clone()
        }
    );
    assert!(!found.is_empty());
    ok(&mut control, "REPLICAOF NO ONE").await;
    assert_eq!(backend_contents(c.addr()).await.unwrap(), empty);

    // a load: first one key of 32 MiB, then 500 of 64 KiB. valkey answers now and then only, here each
    // 16 KiB, so the source goes on slowly until each of the two was seen
    const LARGE: usize = 32 << 20;
    let mut source = applier(c.addr()).await;
    set(&mut control, "rdbcompression", "no").await;
    ok(&mut control, "SELECT 0").await;
    populate(&mut control, "1", "large", &LARGE.to_string()).await;
    ok(&mut control, "SELECT 1").await;
    populate(&mut control, "500", "k", "65536").await;
    let (rdb, end) = rdb_of(&mut source).await;
    source.clear(Clear::All).await.unwrap();
    set(
        &mut control,
        "loading-process-events-interval-bytes",
        "16384",
    )
    .await;
    let seen = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
    let (mut slow, reader) = tokio::io::duplex(1 << 16);
    let wanted = seen.clone();
    tokio::spawn(async move {
        for (n, piece) in rdb.chunks(1 << 16).enumerate() {
            slow.write_all(piece).await.unwrap();
            let phase = usize::from(n << 16 > LARGE);
            if !wanted[phase].load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
    });
    let load =
        tokio::spawn(async move { load(&mut source, reader, end, Expected::Marker(None)).await });
    while !load.is_finished() {
        let found = backend_contents(c.addr()).await.unwrap();
        if found.loading {
            assert!(!found.is_empty());
            seen[usize::from(!found.databases.is_empty())].store(true, Ordering::Relaxed);
        }
    }
    load.await.unwrap().unwrap();
    assert!(
        seen[0].load(Ordering::Relaxed),
        "not read before the first key"
    );
    assert!(
        seen[1].load(Ordering::Relaxed),
        "not read after the first key"
    );
}

/// `cjson` as a script and as a function see it
async fn numbers(admin: &mut TcpStream) -> [String; 2] {
    let script = text(admin, &["EVAL", "return cjson.encode(3.14159265)", "0"]).await;
    let code = "#!lua name=probe
redis.register_function('number', function() return cjson.encode(3.14159265) end)";
    library(admin, code).await;
    let function = text(admin, &["FCALL", "number", "0"]).await;
    ok(admin, "FUNCTION DELETE probe").await;
    [script, function]
}

const LOGS: [&[&str]; 4] = [
    &["SLOWLOG", "GET", "-1"],
    &["COMMANDLOG", "GET", "-1", "slow"],
    &["COMMANDLOG", "GET", "-1", "large-request"],
    &["COMMANDLOG", "GET", "-1", "large-reply"],
];

/// how often the logs name the key of the earlier owner
async fn named(admin: &mut TcpStream) -> [usize; 4] {
    let mut found = [0; 4];
    for (log, found) in LOGS.into_iter().zip(&mut found) {
        *found = text(admin, log).await.matches("owner:card").count();
    }
    found
}

/// a process that somebody used: keys, a marker, two libraries, a cached script, settings of both
/// interpreters, and logs with the names of keys. the digest of the script
async fn used(admin: &mut TcpStream) -> String {
    let thresholds = [
        ("commandlog-execution-slower-than", "10000"),
        ("commandlog-request-larger-than", "1048576"),
        ("commandlog-reply-larger-than", "1048576"),
    ];
    for (name, _) in thresholds {
        set(admin, name, "0").await;
    }
    ok(admin, "SET owner:card 4111").await;
    text(admin, &["GET", "owner:card"]).await;
    for (name, usual) in thresholds {
        set(admin, name, usual).await;
    }
    ok(admin, "SELECT 16").await;
    let marker = ["MSET", MARKER_KEY, "7 1000", VERIFIED_KEY, "7 1000"];
    assert_eq!(command(admin, &marker).await, "+OK\r\n");
    ok(admin, "SELECT 0").await;
    let imprecise = "cjson.encode_number_precision(3) return 1";
    assert_eq!(text(admin, &["EVAL", imprecise, "0"]).await, ":1\r\n");
    library(admin, LIBRARY).await;
    let code = format!(
        "#!lua name=other
redis.register_function('blur', function() {imprecise} end)"
    );
    library(admin, &code).await;
    assert_eq!(text(admin, &["FCALL", "blur", "0"]).await, ":1\r\n");
    let digest = text(admin, &["SCRIPT", "LOAD", "return 'cached'"]).await;
    digest.lines().nth(1).unwrap().to_owned()
}

const STEP_4: [&str; 7] = [
    "FLUSHALL SYNC",
    "FUNCTION FLUSH SYNC",
    "SCRIPT FLUSH SYNC",
    "SLOWLOG RESET",
    "COMMANDLOG RESET large-request",
    "COMMANDLOG RESET large-reply",
    "HOTKEYS RESET",
];

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_used_process_forgets_its_owner() {
    let fresh = backend();
    let new = numbers(&mut admin(&fresh.addr).await).await;
    for what in [Clear::All, Clear::BesideKeys] {
        let c = backend();
        let mut control = admin(&c.addr).await;
        let digest = used(&mut control).await;
        let blurred = numbers(&mut control).await;
        assert!(blurred[0] != new[0] && blurred[1] != new[1], "{blurred:?}");
        assert!(named(&mut control).await.iter().all(|&n| n > 0));
        if what == Clear::BesideKeys {
            // by hand, and not by the commands that this is about
            for line in ["FUNCTION DELETE someone", "FUNCTION DELETE other"] {
                ok(&mut control, line).await;
            }
            for (db, line) in [
                (16, "DEL __vr:applied __vr:verified"),
                (0, "DEL owner:card"),
            ] {
                ok(&mut control, &format!("SELECT {db}")).await;
                let words: Vec<_> = line.split(' ').collect();
                command(&mut control, &words).await;
            }
            assert!(backend_contents(&c.addr).await.unwrap().is_empty());
        }
        let (watcher, sent) = record();
        let (addr, _relay, _task) = Relay::start(&c.addr, Some(watcher)).await;
        let mut applier = applier(&addr).await;
        sent.lock().unwrap().clear();
        applier.clear(what).await.unwrap();
        let from = usize::from(what == Clear::BesideKeys);
        assert_eq!(*sent.lock().unwrap(), STEP_4[from..], "{what:?}");
        assert_eq!(applier.marker(), None);

        assert!(applier.contents().await.unwrap().is_empty(), "{what:?}");
        assert_eq!(named(&mut control).await, [0; 4], "{what:?}");
        let cached = text(&mut control, &["EVALSHA", &digest, "0"]).await;
        assert!(cached.starts_with("-NOSCRIPT"), "{cached}");
        assert_eq!(numbers(&mut control).await, new, "{what:?}");
    }
}

/// a library that is left is data without a marker. in the other order the marker would stand beside a
/// dataset without its libraries, and an open would resume there
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_stop_behind_the_first_flush_leaves_no_marker() {
    let c = backend();
    let mut control = admin(&c.addr).await;
    used(&mut control).await;
    assert_eq!(published_marker(&c.addr).await.unwrap(), Some((7, 1000)));
    // whatever the first command of step 4 is
    let watcher: Watcher = Box::new(|argv| {
        if argv
            .get(1)
            .is_some_and(|word| word == "SYNC" || word == "FLUSH")
        {
            Meet::Cut { after: true }
        } else {
            Meet::Pass
        }
    });
    let (addr, _relay, _task) = Relay::start(&c.addr, Some(watcher)).await;
    let mut applier = applier(&addr).await;
    assert!(applier.clear(Clear::All).await.is_err());
    assert!(matches!(applier.contents().await, Err(Error::Poisoned)));
    assert_eq!(published_marker(&c.addr).await.unwrap(), None);
    let found = backend_contents(&c.addr).await.unwrap();
    assert_eq!((found.libraries, found.databases.len()), (2, 0));
    assert!(!found.is_empty());
}

/// the address of a container for another one
fn inside(backend: &Backend) -> String {
    let format = "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}";
    let container = match &backend._lease {
        Ok(kept) => kept.container(),
        Err(private) => private.id(),
    };
    let inspect = Command::new("docker")
        .args(["inspect", "-f", format, container])
        .output();
    String::from_utf8(inspect.unwrap().stdout)
        .unwrap()
        .trim()
        .to_owned()
}

/// an open by the node whose record names this process
async fn open_as(addr: &str, recorded: Option<&str>) -> Result<(Applier, Option<String>), Error> {
    let checked = Checked::connect(addr, true)
        .await?
        .judge_role(recorded)
        .await?;
    Applier::inspect_checked(checked).await
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_replica_is_taken_back_only_by_the_node_that_made_it_one() {
    let (primary, replica) = (backend(), backend());
    let mut other = admin(&primary.addr).await;
    ok(&mut other, "SET k v").await;
    let mut control = admin(&replica.addr).await;
    let run_id = info(&mut control, "run_id").await;
    let host = inside(&primary);
    ok(&mut control, &format!("REPLICAOF {host} 6379")).await;
    let started = Instant::now();
    while info(&mut control, "role").await != "slave"
        || info(&mut control, "master_link_status").await != "up"
    {
        assert!(started.elapsed() < GUARD, "no link");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // a cut load leaves its password too
    set(&mut control, "primaryauth", "left-by-a-load").await;
    ok(&mut control, "CLIENT SETNAME valkeyraft-applier").await;
    ok(&mut control, "CLIENT IMPORT-SOURCE ON").await;
    let before = sweep(&mut control).await;

    let (watcher, sent) = record();
    let (addr, _relay, _task) = Relay::start(&replica.addr, Some(watcher)).await;
    let wrong = "0".repeat(40);
    let refused = open_as(&addr, None).await.map(drop);
    match refused {
        Err(Error::ForeignReplica {
            addr: named,
            primary,
        }) => {
            assert_eq!((named, primary), (addr, format!("{host}:6379")));
        }
        other => panic!("{other:?}"),
    }
    let reads = [
        "CONFIG GET",
        "EVAL_RO",
        "MODULE LIST",
        "INFO",
        "ACL GETUSER default",
    ];
    for line in sent.lock().unwrap().iter() {
        assert!(reads.iter().any(|read| line.starts_with(read)), "{line}");
    }
    let refused = open_as(&replica.addr, Some(&wrong)).await.map(drop);
    assert!(
        matches!(refused, Err(Error::ForeignReplica { .. })),
        "{refused:?}"
    );
    // this connection has the name of an applier, and is still there
    assert_eq!(info(&mut control, "role").await, "slave");
    assert_eq!(info(&mut control, "master_link_status").await, "up");
    assert_eq!(sweep(&mut control).await, before);

    let (mut applier, reason) = open_as(&replica.addr, Some(&run_id)).await.unwrap();
    assert!(reason.is_some(), "it has data without a marker");
    assert_eq!(applier.run_id().await.unwrap(), run_id);
    let mut control = admin(&replica.addr).await;
    released(&mut control).await;
    assert_eq!(text(&mut control, &["GET", "k"]).await, bulk("v"));

    // a primary needs no record
    open_as(&primary.addr, None).await.unwrap();
}
