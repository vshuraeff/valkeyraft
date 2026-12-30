//! a snapshot of a real backend with one marker in it (docs/decisions.md C8), and the settings that it
//! needs (C2).

use std::{io::Write, time::Instant};

use valkeyraft_backend::{Clear, Deadlines, Expected, Snapshot, Take, TakeError};

use super::*;

/// `take_hold_ms` of the contract
pub(super) const HOLD: Duration = Duration::from_millis(250);

/// an applier that counts its batches in the dataset: with the marker at slot s the counter is s + 1
struct Writer {
    applier: Applier,
    next: Slot,
    t0: u64,
}

impl Writer {
    async fn new(addr: &str) -> Writer {
        Writer {
            applier: rebuilt(addr).await,
            next: 0,
            t0: now_ms(),
        }
    }

    /// two entries in one window
    async fn batch(&mut self) {
        let incr = |seq| {
            entry(
                EntryKind::Cmd,
                seq,
                self.t0 + seq,
                0,
                &["n"],
                &[&["INCR", "n"]],
            )
        };
        let batch = [
            (self.next, incr(self.next), false),
            (self.next + 1, incr(self.next + 1), false),
        ];
        self.next += 2;
        self.applier.apply_batch(&items(&batch)).await.unwrap();
        let last = self.next - 1;
        assert_eq!(self.applier.marker(), Some((last, self.t0 + last)));
    }
}

async fn begin(applier: &mut Applier, deadlines: Deadlines) -> Result<Snapshot, TakeError> {
    let take = Take::prepare(applier, deadlines).await?;
    take.connect().await?.begin(applier).await
}

/// a take as the store tries it, again after one that the state of the backend or a busy host refused
pub(super) async fn take(applier: &mut Applier, deadlines: Deadlines) -> Snapshot {
    let started = Instant::now();
    loop {
        match begin(applier, deadlines).await {
            Ok(snapshot) => return snapshot,
            // the last child process ends a moment after its stream. a replica gets a PING each 10 s
            Err(
                error @ (TakeError::ChildRuns
                | TakeError::HasReplicas(_)
                | TakeError::NoLine(_)
                | TakeError::Offset { .. }),
            ) => assert!(started.elapsed() < Duration::from_secs(60), "{error}"),
            Err(error) => panic!("{error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(super) async fn set(admin: &mut TcpStream, name: &str, value: &str) {
    let reply = command(admin, &["CONFIG", "SET", name, value]).await;
    assert_eq!(reply, "+OK\r\n", "{name} {value}");
}

pub(super) async fn populate(admin: &mut TcpStream, keys: &str, prefix: &str, size: &str) {
    let reply = command(admin, &["DEBUG", "POPULATE", keys, prefix, size]).await;
    assert_eq!(reply, "+OK\r\n");
}

pub(super) async fn info(admin: &mut TcpStream, name: &str) -> String {
    let info = command(admin, &["INFO"]).await;
    let info = String::from_utf8_lossy(&info);
    let value = info
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'));
    value.unwrap_or_else(|| panic!("no {name}")).to_owned()
}

/// waits until the backend has neither a child process nor a replica
async fn idle(admin: &mut TcpStream) -> Duration {
    let started = Instant::now();
    while info(admin, "rdb_bgsave_in_progress").await != "0"
        || info(admin, "connected_slaves").await != "0"
    {
        assert!(started.elapsed() < Duration::from_secs(60), "never idle");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    started.elapsed()
}

/// the proof that the fork lies in the hold: the writer goes on at once after it, and each RDB holds the
/// marker of its hold and the data of that marker
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn each_rdb_holds_the_marker_of_its_hold() {
    const TAKES: usize = 100;
    let (source, target) = (backend(), backend());
    let mut writer = Writer::new(&source.addr).await;
    let mut admin = dial(&source.addr).await.unwrap();
    let mut loaded = rebuilt(&target.addr).await;
    let mut reader = dial(&target.addr).await.unwrap();
    populate(&mut admin, "1000", "fixture", "100").await;
    // us for each key: the child writes for 100 ms at least, and so beside the batches
    set(&mut admin, "rdb-key-save-delay", "100").await;
    let mut beside = 0;
    for _ in 0..TAKES {
        writer.batch().await;
        let snapshot = take(&mut writer.applier, Deadlines::new(HOLD)).await;
        let held = writer.applier.marker();
        let stream = tokio::spawn(async move {
            let mut rdb = Vec::new();
            let end = snapshot.read(|bytes| {
                rdb.extend(bytes);
                Ok(())
            });
            (end.await.unwrap(), rdb)
        });
        writer.batch().await;
        beside += usize::from(!stream.is_finished());
        while !stream.is_finished() {
            writer.batch().await;
        }
        let (end, rdb) = stream.await.unwrap();
        assert_eq!(end.len, rdb.len() as u64);
        assert_eq!(rdb.last_chunk(), Some(&end.crc64.to_le_bytes()));

        loaded.clear(Clear::All).await.unwrap();
        let load = feed::load(&mut loaded, &rdb[..], end, Expected::Marker(held));
        load.await.unwrap();
        assert_eq!(published_marker(&target.addr).await.unwrap(), held);
        let counted = command(&mut reader, &["GET", "n"]).await;
        assert_eq!(counted, bulk(&(held.unwrap().0 + 1).to_string()));
    }
    println!(
        "{beside} of {TAKES} streams were still under way after the first batch behind the hold"
    );
    assert!(beside >= TAKES * 9 / 10, "the takes ran beside no batch");
}

/// 1 GiB, which takes a fork of more than the 10 ms that the line has here
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_gibibyte_comes_with_a_line_deadline_of_ten_milliseconds() {
    let c = backend();
    let mut writer = Writer::new(&c.addr).await;
    let mut admin = dial(&c.addr).await.unwrap();
    set(&mut admin, "rdbcompression", "no").await;
    for block in 0..8 {
        populate(&mut admin, "8192", &format!("block{block}"), "16384").await;
    }
    writer.batch().await;
    let snapshot = take(
        &mut writer.applier,
        Deadlines::new(Duration::from_millis(10)),
    )
    .await;
    let fork = info(&mut admin, "latest_fork_usec").await;
    // the longest question of a take; its answer has room for four times as much
    let sections = [
        "INFO",
        "server",
        "persistence",
        "replication",
        "stats",
        "memory",
    ];
    let facts = command(&mut admin, &sections).await.len();
    println!("INFO of a take: {facts} bytes");
    assert!((1000..16 * 1024).contains(&facts), "{facts}");
    let held = writer.applier.marker();
    let kept = feed::Kept::new();
    let mut file = std::fs::File::create(&kept.0).unwrap();
    let started = Instant::now();
    let stream = tokio::spawn(async move {
        let (mut len, mut largest) = (0, 0);
        let end = snapshot.read(|bytes| {
            file.write_all(bytes)?;
            len += bytes.len() as u64;
            largest = largest.max(bytes.len());
            Ok(())
        });
        (end.await.unwrap(), len, largest)
    });
    writer.batch().await;
    let (end, len, largest) = stream.await.unwrap();
    println!(
        "fork {fork} us, {len} bytes in {:?}, pieces up to {largest}",
        started.elapsed()
    );
    assert_eq!(end.len, len);
    assert!(len > 1 << 30, "{len}");
    assert!(largest <= 1 << 20, "a piece of {largest}");
    writer.batch().await;
    // the host has room for one such dataset, and then for the next one
    drop((writer, admin, c));
    feed::a_large_file_loads_in_pieces(&kept, end, held).await;
}

/// the real causes; the ones that a test cannot bring about in a backend have a scripted one in
/// `snapshot.rs`
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_backend_that_cannot_fork_at_once_costs_the_deadline_and_no_more() {
    let c = backend();
    let mut writer = Writer::new(&c.addr).await;
    let mut admin = dial(&c.addr).await.unwrap();
    populate(&mut admin, "100", "fixture", "100").await;
    writer.batch().await;
    let deadlines = Deadlines::new(HOLD);

    // a child of 3 s begins before the take, then between its two halves
    set(&mut admin, "rdb-key-save-delay", "30000").await;
    let prepared = Take::prepare(&mut writer.applier, deadlines).await.unwrap();
    let ready = prepared.connect().await.unwrap();
    let forks: u64 = info(&mut admin, "total_forks").await.parse().unwrap();
    let saves = command(&mut admin, &["BGSAVE"]).await;
    assert_eq!(saves, "+Background saving started\r\n");
    let error = begin(&mut writer.applier, deadlines).await.map(drop);
    assert!(matches!(error, Err(TakeError::ChildRuns)), "{error:?}");
    let started = Instant::now();
    let error = ready.begin(&mut writer.applier).await.map(drop);
    assert!(matches!(error, Err(TakeError::ChildRuns)), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
    writer.batch().await;
    assert_eq!(
        info(&mut admin, "rdb_bgsave_in_progress").await,
        "1",
        "the child is still there"
    );
    // the connection is closed, so nothing begins for it when the child is gone
    idle(&mut admin).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        info(&mut admin, "total_forks").await,
        (forks + 1).to_string()
    );
    set(&mut admin, "rdb-key-save-delay", "0").await;

    set(&mut admin, "repl-diskless-sync-delay", "5").await;
    let error = begin(&mut writer.applier, deadlines).await.map(drop);
    assert!(matches!(error, Err(TakeError::NoLine(HOLD))), "{error:?}");
    writer.batch().await;
    set(&mut admin, "repl-diskless-sync-delay", "0").await;
    idle(&mut admin).await;

    // a replica without its primary
    let follow = ["REPLICAOF", "127.0.0.1", "1"];
    assert_eq!(command(&mut admin, &follow).await, "+OK\r\n");
    let error = begin(&mut writer.applier, deadlines).await.map(drop);
    let Err(TakeError::NotFullResync(answer)) = error else {
        panic!("{error:?}");
    };
    assert!(answer.starts_with("-NOMASTERLINK"), "{answer}");
    assert_eq!(
        command(&mut admin, &["REPLICAOF", "NO", "ONE"]).await,
        "+OK\r\n"
    );

    writer.batch().await;
    let snapshot = take(&mut writer.applier, deadlines).await;
    snapshot.read(|_| Ok(())).await.unwrap();
    writer.batch().await;
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_dropped_snapshot_ends_its_child_and_harms_no_batch() {
    let c = backend();
    let mut writer = Writer::new(&c.addr).await;
    let mut admin = dial(&c.addr).await.unwrap();
    // with save points a failed dump would make valkey refuse writes
    set(&mut admin, "save", "3600 1").await;
    populate(&mut admin, "1000", "fixture", "100").await;
    writer.batch().await;
    // 30 s for the whole RDB
    set(&mut admin, "rdb-key-save-delay", "30000").await;
    let snapshot = take(&mut writer.applier, Deadlines::new(HOLD)).await;
    assert_eq!(info(&mut admin, "rdb_bgsave_in_progress").await, "1");
    writer.batch().await;
    drop(snapshot);
    writer.batch().await;
    let gone = idle(&mut admin).await;
    assert!(gone < Duration::from_secs(10), "{gone:?}");
    assert_eq!(info(&mut admin, "rdb_last_bgsave_status").await, "ok");
    writer.batch().await;
    set(&mut admin, "rdb-key-save-delay", "0").await;
    let snapshot = take(&mut writer.applier, Deadlines::new(HOLD)).await;
    snapshot.read(|_| Ok(())).await.unwrap();
}

/// a backend with these flags behind those of deploy/valkey.conf, or in the place of some of them
fn started(change: impl FnOnce(&mut Vec<String>)) -> Private {
    let mut flags = profile().unwrap().flags;
    change(&mut flags);
    let docker = ["-p", "127.0.0.1::6379", "--env-file", ENV_FILE];
    Private::create(&container_name(), &docker, &flags)
        .and_then(Private::start_created)
        .unwrap()
}

/// the settings that valkey does not change while it runs
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_process_that_was_started_with_a_wrong_setting_is_refused_by_name() {
    for (name, wrong, right) in [
        ("cluster-enabled", "yes", "no"),
        ("rdbchecksum", "no", "yes"),
        ("forkless-infrastructure-enabled", "yes", "no"),
    ] {
        let c = started(|flags| flags.extend([format!("--{name}"), wrong.into()]));
        let refused = Applier::inspect(c.addr(), true).await.map(drop);
        let Err(Error::Config(said)) = refused else {
            panic!("{name}: {refused:?}");
        };
        assert_eq!(said, format!("{name} is {wrong:?}, required {right}"));
    }
}

/// four of the settings are the defaults of valkey: a backend that was started before
/// deploy/valkey.conf named them needs no change
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_backend_without_the_lines_of_the_defaults_is_accepted() {
    let defaults = [
        "--acl-pubsub-default",
        "--hll-sparse-max-bytes",
        "--notify-keyspace-events",
        "--cluster-enabled",
    ];
    let c = started(|flags| {
        let all = flags.len();
        let pairs = std::mem::take(flags);
        let kept = pairs
            .chunks(2)
            .filter(|pair| !defaults.contains(&&*pair[0]));
        flags.extend(kept.flatten().cloned());
        assert_eq!(flags.len(), all - 2 * defaults.len());
    });
    Applier::connect(c.addr(), true).await.unwrap();
}
