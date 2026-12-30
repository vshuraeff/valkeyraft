//! a store that takes a base file of its own backend while it runs (decisions C8). the file is judged by what the
//! probe held at the hold, and by the log alone

use std::io::Read;
use std::path::PathBuf;

use super::{files::config_at, *};
use crate::basefile::BaseMeta;

pub(super) struct Taker {
    pub(super) node: Node,
    pub(super) core: Core,
    pub(super) probe: Arc<Probe>,
    pub(super) config: Config,
    pub(super) server: JoinHandle<()>,
    gates: Arc<[Semaphore; 2]>,
}

/// INCR b at this slot, by a transaction that names a key of its own and watches the key of the next slot. so a
/// recovery that folds the log on from a later table finds that key touched, and aborts it
fn write(slot: Slot) -> Delivery {
    let mut delivery = increment(slot, 100 + slot, b"b");
    let Value::Entry(entry) = &mut delivery.value else {
        unreachable!()
    };
    entry.kind = EntryKind::Txn;
    entry.keys = vec![format!("k{slot}").into()];
    entry.watch.push(Watch {
        db: 0,
        key: format!("k{}", slot + 1).into(),
        from: slot,
        seen_ms: 0,
        deadline: -1,
    });
    delivery
}

/// the table below this slot, from the log alone
pub(super) fn touched_below(next: Slot) -> TouchTable {
    let mut touches = TouchTable::default();
    (0..next).for_each(|slot| touches.record(&write(slot).value, slot));
    touches
}

impl Taker {
    /// a node whose three slots are applied. each take waits at both gates of the probe
    async fn new() -> Self {
        Self::with(|_| {}).await
    }

    pub(super) async fn with(settings: impl FnOnce(&mut Config)) -> Self {
        Self::with_timing(TEST_TIMING, settings).await
    }

    pub(super) async fn with_timing(timing: Timing, settings: impl FnOnce(&mut Config)) -> Self {
        let probe = Arc::new(Probe::default());
        let (mut config, server) = start_probe(probe.clone()).await;
        // the test opens the gates, and a busy host can need longer for that than the hold of the product is
        config.lifecycle.take_hold_ms = 20_000;
        settings(&mut config);
        std::fs::create_dir(config.base_dir()).unwrap();
        let (core, points) = (log_of(0, []), Arc::new(Failpoints::new(false)));
        let mut node = Node::start_at(&config, points, core.clone(), timing);
        assert_eq!(node.online().await, None);
        let gates = Arc::new([const { Semaphore::const_new(0) }; 2]);
        *probe.gates.lock().unwrap() = Some(gates.clone());
        let mut taker = Self {
            node,
            core,
            probe,
            config,
            server,
            gates,
        };
        taker.deliver(0..3);
        taker.node.applied(0..3).await;
        taker.probe.commands.lock().unwrap().clear();
        taker
    }

    pub(super) fn deliver(&self, slots: Range<Slot>) {
        let entries = slots.map(write).collect();
        self.node.send.send(StoreRequest::Apply(entries)).unwrap();
    }

    /// INCR b at this slot, if nobody has written the key of slot `of` since `from`
    pub(super) fn deliver_watching(&self, slot: Slot, of: Slot, from: Slot) {
        let mut delivery = write(slot);
        let Value::Entry(entry) = &mut delivery.value else {
            unreachable!()
        };
        (entry.watch[0].key, entry.watch[0].from) = (format!("k{of}").into(), from);
        let entries = vec![delivery];
        self.node.send.send(StoreRequest::Apply(entries)).unwrap();
    }

    fn ask(&self) -> oneshot::Receiver<Bytes> {
        self.ask_for(TakeTo::Keep)
    }

    pub(super) fn ask_for(&self, to: TakeTo) -> oneshot::Receiver<Bytes> {
        let (reply, answer) = oneshot::channel();
        let take = StoreRequest::Take(to, reply);
        self.node.send.send(take).unwrap();
        answer
    }

    /// the hold stands from the arrival of PSYNC until the first gate opens
    async fn hold(&self) -> oneshot::Receiver<Bytes> {
        let answer = self.ask();
        self.reaches("PSYNC").await;
        answer
    }

    pub(super) async fn reaches(&self, step: &str) {
        let reached = timeout(WAIT, probe_reaches(&self.probe, step)).await;
        reached.expect(step);
    }

    pub(super) fn open(&self, gate: usize) {
        self.gates[gate].add_permits(1);
    }

    pub(super) fn names(&self) -> Vec<String> {
        let files = std::fs::read_dir(self.config.base_dir()).unwrap();
        let name = |file: std::io::Result<std::fs::DirEntry>| file.unwrap().file_name();
        files.map(|f| name(f).into_string().unwrap()).collect()
    }

    fn part(&self) -> PathBuf {
        self.config.base_dir().join("take.part")
    }

    pub(super) fn ended(&self) -> [u64; 3] {
        self.node.status.takes.ended.each_ref().map(|end| end.get())
    }

    /// every byte of the kept file of this slot is checked
    fn file(&self, next: Slot) -> (BaseMeta, basefile::TouchTable, Vec<u8>) {
        let (dir, lineage) = self.core.look(&[]).bases.unwrap();
        let expected = expected(&self.config, lineage);
        let files = dir.candidates(&expected).unwrap();
        let file = files.into_iter().find(|file| file.meta().next == next);
        let file = dir.verify(file.expect("a kept file"), &expected).unwrap();
        let mut rdb = Vec::new();
        file.rdb().read_to_end(&mut rdb).unwrap();
        (file.file().meta().clone(), file.table, rdb)
    }
}

/// what /status shows of the last backup
fn last_backup(taker: &Taker) -> serde_json::Value {
    let status: serde_json::Value = serde_json::from_str(&taker.node.status.json()).unwrap();
    status["last_backup"].clone()
}

async fn answer(take: oneshot::Receiver<Bytes>) -> String {
    let answer = timeout(WAIT, take).await.expect("an answer").unwrap();
    String::from_utf8(answer.to_vec()).unwrap()
}

/// slots and requests come during the hold. the pool reads on, no batch runs, and the file knows nothing of
/// them. behind the hold everything goes on in its order while the RDB is still on its way
#[tokio::test]
async fn a_file_holds_what_the_log_has_below_the_hold() {
    let mut taker = Taker::new().await;
    let entries = taker.node.status.acl_log_entries.get();
    let take = taker.hold().await;
    taker.deliver(3..5);
    // it came behind those slots, and it sees the ones below the hold
    let counts = read_counts(&taker.node.send);
    let counts = timeout(WAIT, counts).await.expect("a read in the hold");
    assert_eq!(counts.unwrap(), "*2\r\n$1\r\n0\r\n$1\r\n3\r\n");
    let (reply, watch) = oneshot::channel();
    let keys = vec![Bytes::from_static(b"w")];
    let request = StoreRequest::Watch { db: 0, keys, reply };
    taker.node.send.send(request).unwrap();
    taker.deliver(5..6);
    let behind = read_counts(&taker.node.send);
    sleep(Duration::from_millis(50)).await;
    assert_eq!(increments(&taker.probe), 0, "a batch in the hold");

    taker.open(0);
    taker.node.applied(3..6).await;
    assert_eq!(watch.await.unwrap().unwrap()[0].from, 5);
    assert_eq!(behind.await.unwrap(), "*2\r\n$1\r\n0\r\n$1\r\n6\r\n");
    assert_eq!(taker.names(), ["take.part"]);

    taker.open(1);
    // the file is complete. it has no name before the log is synced
    let done = timeout(WAIT, taker.node.sync_request()).await.unwrap();
    sleep(Duration::from_millis(50)).await;
    assert_eq!(taker.names(), ["take.part"]);
    done.send(()).unwrap();
    assert_eq!(answer(take).await, ":3\r\n");
    assert_eq!(taker.names(), ["00000000000000000003.vrbase"]);

    let (meta, table, rdb) = taker.file(3);
    assert_eq!(
        (meta.next, meta.marker, meta.t_eff),
        (3, Some((2, 102)), 102)
    );
    assert_eq!((meta.config, meta.needed_from), (config_at(3), None));
    assert_eq!(table, touched_below(3));
    let body = String::from_utf8_lossy(&rdb[9..rdb.len() - 9]).into_owned();
    let marker = format!("{MARKER_KEY},2 102");
    assert!(
        body.starts_with("\n0 3\n") && body.contains(&marker),
        "{body}"
    );

    let status = taker.node.status.clone();
    assert_eq!(
        (taker.ended(), status.acl_log_entries.get()),
        ([1, 0, 0], entries)
    );
    let last = status.takes.last().unwrap().bytes;
    let path = taker.config.base_dir().join(&taker.names()[0]);
    assert_eq!(last, std::fs::metadata(path).unwrap().len());

    // an empty process gets the file, and of the log only what lies above it
    taker.probe.commands.lock().unwrap().clear();
    *taker.probe.gates.lock().unwrap() = None;
    taker.probe.replace(1, None);
    taker.node.reopen(&taker.probe).await;
    taker.node.recovered().await;
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 6]);
    assert_eq!(increments(&taker.probe), 3);
    taker.server.abort();
}

/// slots come all the time, one at a time, and each is an INCR: every file has as many of them as it says
#[tokio::test]
async fn a_file_fits_its_slot_while_batches_go_on() {
    let mut taker = Taker::new().await;
    *taker.probe.gates.lock().unwrap() = None;
    let (send, probe) = (taker.node.send.clone(), taker.probe.clone());
    let writer = tokio::spawn(async move {
        for slot in 3..=Slot::MAX {
            // some wait at any time, so also when a hold begins
            while slot > probe.counts.lock().unwrap()[1] as Slot + 20 {
                tokio::task::yield_now().await;
            }
            let _ = send.send(StoreRequest::Apply(vec![write(slot)]));
        }
    });
    let mut files = Vec::new();
    for _ in 0..8 {
        let mut take = taker.ask();
        let answer = loop {
            tokio::select! {
                answer = &mut take => break answer.unwrap(),
                event = taker.node.events.recv() => if let Some(StoreEvent::SyncLog(done)) = event {
                    done.send(()).unwrap();
                },
            }
        };
        let answer = std::str::from_utf8(&answer).unwrap().trim_end();
        let next = answer.strip_prefix(':').expect(answer).parse().unwrap();
        files.push(next);
        let (meta, table, rdb) = taker.file(next);
        let held = [
            format!("\n0 {next}\n"),
            format!("{MARKER_KEY},{} ", next - 1),
        ];
        let rdb = String::from_utf8_lossy(&rdb);
        assert!(held.iter().all(|text| rdb.contains(text)), "{next}: {rdb}");
        assert_eq!(meta.marker, Some((next - 1, 99 + next)));
        assert_eq!(table, touched_below(next));
    }
    writer.abort();
    assert!(
        files.is_sorted() && files.last() > files.first(),
        "{files:?}"
    );
    taker.server.abort();
}

/// the backend never answers PSYNC: the batches go on after `take_hold_ms`
#[tokio::test]
async fn a_hold_ends_at_its_deadline() {
    let mut taker = Taker::with(|config| config.lifecycle.take_hold_ms = 250).await;
    let take = taker.hold().await;
    taker.deliver(3..5);
    let batches = timeout(WAIT, taker.node.applied(3..5)).await;
    batches.expect("the hold has no deadline");
    let why = "-ERR no base file: no +FULLRESYNC within 250ms\r\n";
    assert_eq!(answer(take).await, why);
    assert_eq!((taker.names(), taker.ended()), (vec![], [0, 1, 0]));
    taker.server.abort();
}

/// a read of the pool gets no reply in the hold, and the hold ends without it: at the deadline, or behind the
/// fork. the slots go on, the take too, and the read is served again behind the slots that came before it
#[tokio::test]
async fn a_read_without_a_reply_does_not_keep_the_hold() {
    for forks in [false, true] {
        let mut taker = Taker::with(|config| {
            if !forks {
                config.lifecycle.take_hold_ms = 250;
            }
        })
        .await;
        let take = taker.hold().await;
        taker.deliver(3..5);
        *taker.probe.mute.lock().unwrap() = Some("MGET a b");
        let read = read_counts(&taker.node.send);
        taker.reaches("MGET").await;
        *taker.probe.mute.lock().unwrap() = None;
        if forks {
            taker.open(0);
        }
        let batches = timeout(WAIT, taker.node.applied(3..5)).await;
        batches.expect("the read keeps the hold");
        assert_eq!(read.await.unwrap(), "*2\r\n$1\r\n0\r\n$1\r\n5\r\n");
        let told = if forks {
            taker.open(1);
            let done = timeout(WAIT, taker.node.sync_request()).await;
            done.unwrap().send(()).unwrap();
            ":3\r\n"
        } else {
            "-ERR no base file: no +FULLRESYNC within 250ms\r\n"
        };
        assert_eq!(answer(take).await, told);
        taker.server.abort();
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    Hold,
    Stream,
    /// the RDB has come, and the rest of the file follows
    Rest,
    /// the file is complete and waits for the log
    Sync,
}

/// a stop and a recovery end a take wherever it is. its file goes in the same step, and nothing gives it a name
/// later. after a recovery the next take has its turn
#[tokio::test]
async fn a_stop_and_a_recovery_end_a_take() {
    for (stops, at) in [
        (true, At::Hold),
        (true, At::Stream),
        (true, At::Sync),
        (false, At::Hold),
        (false, At::Stream),
        (false, At::Sync),
    ] {
        let case = format!("stops {stops}, {at:?}");
        let mut taker = Taker::new().await;
        let take = taker.hold().await;
        if at != At::Hold {
            taker.open(0);
            taker.deliver(3..4);
            taker.node.applied(3..4).await;
        }
        let mut done = None;
        if at == At::Sync {
            taker.open(1);
            done = Some(taker.node.sync_request().await);
        }
        assert!(taker.part().exists(), "{case}");
        if stops {
            taker.node.status.drain.set(State::StoreStop);
            let worker = timeout(WAIT, &mut taker.node.worker).await.expect(&case);
            assert_eq!(worker.unwrap().unwrap(), End::Done, "{case}");
        } else if at == At::Hold {
            // the read breaks during the hold
            taker.probe.drop_read.store(true, Ordering::Relaxed);
            let read = read_counts(&taker.node.send);
            taker.reaches("MGET").await;
            taker.open(0);
            assert_eq!(read.await.unwrap(), LOADING, "{case}");
            assert!(matches!(taker.node.event().await, StoreEvent::Recovering));
            taker.node.recovered().await;
        } else {
            taker.node.reopen(&taker.probe).await;
            taker.node.recovered().await;
        }
        assert!(!taker.part().exists(), "{case}");
        assert!(answer(take).await.contains("given up"), "{case}");
        if let Some(done) = done {
            let _ = done.send(());
        }
        (0..2).for_each(|gate| taker.open(gate));
        sleep(Duration::from_millis(30)).await;
        assert!(taker.names().is_empty(), "{case}: {:?}", taker.names());
        if !stops {
            assert_eq!(taker.ended(), [0, 0, 1], "{case}");
            *taker.probe.gates.lock().unwrap() = None;
            let taken = async {
                loop {
                    let mut take = taker.ask();
                    let taken = loop {
                        tokio::select! {
                            answer = &mut take => break answer.unwrap(),
                            done = taker.node.sync_request() => done.send(()).unwrap(),
                        }
                    };
                    // the works of the first one can still be on their way out
                    if taken != "-ERR a take runs\r\n" {
                        break taken;
                    }
                    sleep(Duration::from_millis(5)).await;
                }
            };
            let taken = timeout(WAIT, taken).await.expect(&case);
            assert!(taken.starts_with(b":"), "{case}: {taken:?}");
        }
        taker.server.abort();
    }
}

/// C14: what a stop left of an earlier backup goes at the start, and nothing else. the answer of a backup is what
/// its file says, and a second backup is refused while one runs
#[tokio::test]
async fn a_backup_answers_with_what_its_file_says() {
    let mut taker = Taker::with(|config| {
        let dir = config.wal_dir.join("backups");
        std::fs::create_dir_all(&dir).unwrap();
        for name in ["test-n0-1-2.vrbackup.part", "test-n1-1-2.vrbackup.part"] {
            std::fs::write(dir.join(name), "cut").unwrap();
        }
        config.lifecycle.backup_dir = Some(dir);
    })
    .await;
    let dir = taker.config.wal_dir.join("backups");
    let names = || {
        let files = std::fs::read_dir(&dir).unwrap().flatten();
        let mut names: Vec<_> = files.map(|file| file.file_name()).collect();
        names.sort();
        names
    };
    assert_eq!(names(), ["test-n1-1-2.vrbackup.part"]);
    let to = to_backup(&dir, "a");
    let logs = Logs::default();
    let _guard = logs.capture();
    let take = taker.ask_for(to.clone());
    taker.reaches("PSYNC").await;
    taker.open(0);
    assert_eq!(answer(taker.ask_for(to)).await, "-ERR a take runs\r\n");
    taker.open(1);
    taker.node.sync_request().await.send(()).unwrap();
    let told = answer(take).await;
    // the refused one leaves no line, and the name of a user makes none
    let accepted = logs.lines("backup_accepted");
    assert_eq!(accepted.len(), 1, "{accepted:?}");
    for part in [r#"user="al\nice""#, "addr=192.0.2.7:5", r#"label="a""#] {
        assert!(accepted[0].contains(part), "{accepted:?}");
    }
    let file = crate::basefile::BaseFile::open(&dir.join("test-3-a.vrbackup")).unwrap();
    let sha256: String = file.sha256().iter().map(|b| format!("{b:02x}")).collect();
    let body = format!(
        "name:test-3-a.vrbackup\r\nslot:3\r\nt_eff:{}\r\nsize:{}\r\nsha256:{sha256}\r\n",
        file.meta().t_eff,
        file.file_len()
    );
    assert_eq!(told, format!("${}\r\n{body}\r\n", body.len()));
    assert_eq!(names(), ["test-3-a.vrbackup", "test-n1-1-2.vrbackup.part"]);
    let last = taker.node.status.takes.last_backup().unwrap();
    assert_eq!(last.file, Some((3, file.file_len())));
    let (text, ok) = crate::backup::verify(&dir.join("test-3-a.vrbackup"), None);
    for line in [
        "slot: 3",
        "needed_from: none",
        "checksum: ok",
        "yes, this build",
    ] {
        assert!(ok && text.contains(line), "{line}: {text}");
    }
    let shown = last_backup(&taker);
    assert_eq!(shown["result"], "ok", "{shown}");
    assert_eq!(
        (&shown["slot"], &shown["bytes"]),
        (&3.into(), &file.file_len().into())
    );
    let cut = dir.join("cut.vrbackup");
    let bytes = std::fs::read(dir.join("test-3-a.vrbackup")).unwrap();
    std::fs::write(&cut, &bytes[..bytes.len() - 1]).unwrap();
    assert!(!crate::backup::verify(&cut, None).1);
    taker.server.abort();
}

/// C14: what backup_reserve_mb names stays free, to the byte
#[tokio::test]
async fn the_reserve_of_a_backup_stays_free() {
    let taker = Taker::with(|config| config.lifecycle.backup_reserve_mb = 1).await;
    let dir = taker.config.wal_dir.join("backups");
    std::fs::create_dir(&dir).unwrap();
    let status = &taker.node.status;
    status
        .bases
        .change(|known| known.volume = Some((1 << 20) + 10));
    let room = |more| crate::backup::room(status, &taker.config, &dir, more);
    assert!(room(10).is_ok());
    let refused = room(11).unwrap_err().to_string();
    assert!(refused.contains("keeps 1048576"), "{refused}");
    taker.server.abort();
}

/// without a base file a backup is estimated by used_memory, and a take keeps its fifth (C8)
#[tokio::test]
async fn without_a_base_file_a_backup_is_estimated_by_used_memory() {
    const USED: u64 = 1 << 20;
    for (volume, refusal) in [
        (USED - 1, "can need 1048576 more, and backup_reserve_mb"),
        (USED, "the file can need 1258291"),
    ] {
        let taker = Taker::new().await;
        let dir = taker.config.wal_dir.join("backups");
        std::fs::create_dir(&dir).unwrap();
        taker
            .probe
            .used_memory
            .store(USED as usize, Ordering::Relaxed);
        taker
            .node
            .status
            .bases
            .change(|known| known.volume = Some(volume));
        let told = answer(taker.ask_for(to_backup(&dir, "a"))).await;
        assert!(told.contains(refusal), "{told}");
        taker.server.abort();
    }
}

/// C14: the data grew since the newest base file. a backup is judged by them, and a take of the schedule by the
/// file (C8)
#[tokio::test]
async fn a_backup_is_estimated_by_the_larger_of_the_file_and_used_memory() {
    const USED: u64 = 1 << 30;
    let mut taker = Taker::new().await;
    *taker.probe.gates.lock().unwrap() = None;
    let take = taker.ask();
    taker.node.sync_request().await.send(()).unwrap();
    assert_eq!(answer(take).await, ":3\r\n");
    let dir = taker.config.wal_dir.join("backups");
    std::fs::create_dir(&dir).unwrap();
    let probe = taker.probe.clone();
    probe.used_memory.store(USED as usize, Ordering::Relaxed);
    let bases = &taker.node.status.clone().bases;
    let room = |bytes| bases.change(|known| known.volume = Some(bytes));
    room(USED - 1);
    let told = answer(taker.ask_for(to_backup(&dir, "a"))).await;
    assert!(told.contains("backup can need 1073741824"), "{told}");
    // backup_dir has room for it and base_dir has not
    room(USED);
    let told = answer(taker.ask_for(to_backup(&dir, "a"))).await;
    assert!(told.contains("the file can need 1288490188"), "{told}");
    taker.deliver(3..4);
    taker.node.applied(3..4).await;
    let take = taker.ask();
    taker.node.sync_request().await.send(()).unwrap();
    assert_eq!(answer(take).await, ":4\r\n");
    taker.server.abort();
}

/// C8: a take leaves a fifth of its file free in base_dir, whatever its begin has seen
#[tokio::test]
async fn a_take_that_meets_the_reserve_of_base_dir_leaves_nothing() {
    // the first one shows how long the file is, and the last one is refused before the RDB is written
    let mut size = 0;
    for (fifths, free) in [(0, ""), (6, ""), (5, ""), (0, "no room: 12 bytes")] {
        let mut taker = Taker::new().await;
        let take = taker.hold().await;
        taker.open(0);
        let volume = if fifths == 0 { 20 } else { size * fifths / 5 };
        let bases = &taker.node.status.clone().bases;
        bases.change(|known| known.volume = (size > 0).then_some(volume));
        taker.open(1);
        if size == 0 || fifths == 6 {
            taker.node.sync_request().await.send(()).unwrap();
            assert_eq!(answer(take).await, ":3\r\n");
            size = bases.read().newest.unwrap().bytes;
        } else {
            let told = answer(take).await;
            assert!(told.contains("are free in base_dir, "), "{told}");
            assert!(told.contains(free), "{told}");
            assert!(taker.names().is_empty());
        }
        taker.server.abort();
    }
}

/// a take whose work hangs is told of once while it hangs, and one that ends in time is not
#[tokio::test]
async fn a_late_take_is_told_of_once() {
    let timing = Timing {
        take_late: Duration::from_millis(100),
        ..TEST_TIMING
    };
    let logs = Logs::default();
    let _guard = logs.capture();
    let short = |config: &mut Config| config.lifecycle.take_hold_ms = 250;
    let mut taker = Taker::with_timing(timing, short).await;
    let status = taker.node.status.clone();
    let late = || (status.takes.late.get(), logs.lines("take_late").len());
    // the fork is over at once
    taker.open(0);
    let take = taker.hold().await;
    // the RDB does not come. the four holds of the setting are a part of the time
    let begun = Instant::now();
    while late() == (0, 0) {
        assert!(begun.elapsed() < WAIT);
        sleep(Duration::from_millis(5)).await;
    }
    assert!(begun.elapsed() > Duration::from_millis(500));
    taker.open(1);
    taker.node.sync_request().await.send(()).unwrap();
    assert_eq!(answer(take).await, ":3\r\n");
    *taker.probe.gates.lock().unwrap() = None;
    let take = taker.ask();
    taker.node.sync_request().await.send(()).unwrap();
    assert_eq!(answer(take).await, ":3\r\n");
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(late(), (1, 1));
    taker.server.abort();
}

/// C14: the reserve is looked at while the RDB comes, again before the rest of the take's file is written, and
/// again while the file is copied
#[tokio::test]
async fn a_backup_that_meets_the_reserve_while_it_writes_leaves_nothing() {
    for at in [At::Stream, At::Rest, At::Sync] {
        let mut taker = Taker::new().await;
        let dir = taker.config.wal_dir.join("backups");
        std::fs::create_dir(&dir).unwrap();
        let take = taker.ask_for(to_backup(&dir, "a"));
        taker.reaches("PSYNC").await;
        taker.open(0);
        taker.deliver(3..4);
        taker.node.applied(3..4).await;
        let status = taker.node.status.clone();
        let leave = |bytes| status.bases.change(|known| known.volume = Some(bytes));
        if at == At::Sync {
            taker.open(1);
            let done = taker.node.sync_request().await;
            leave(0);
            done.send(()).unwrap();
        } else {
            // the RDB of the probe has room in 128 bytes, the rest of the file has not
            leave(if at == At::Rest { 128 } else { 0 });
            // nobody answers a sync of the log from here on: the take does not come that far
            taker.open(1);
        }
        let told = answer(take).await;
        assert!(told.starts_with("-ERR no backup: "), "{at:?}: {told}");
        assert!(told.contains("no room: "), "{at:?}: {told}");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "{at:?}");
        assert!(taker.names().is_empty(), "{at:?}");
        let shown = last_backup(&taker);
        assert_eq!(shown["result"], "failed", "{at:?}: {shown}");
        assert!(
            shown["slot"].is_null() && shown["time"].is_number(),
            "{shown}"
        );
        taker.server.abort();
    }
}

/// what a take cannot do without is missing: the reason is told, and nothing stays
#[tokio::test]
async fn a_take_that_may_not_be_is_refused_with_the_reason() {
    type Change = fn(&Taker);
    let rolled_back: Change = |taker| {
        let record = valkeyraft_core::peers::PeerRecord::Lost { peer: 1, named: 2 };
        taker.node.status.ended.set(record).unwrap();
    };
    let cases: [(Change, &str); 3] = [
        (rolled_back, "-ERR the log of this node has ended"),
        (
            |taker| std::fs::remove_file(taker.config.wal_dir.join("feed.proof")).unwrap(),
            "-ERR no base file: no load has proved the feed",
        ),
        (
            |taker| taker.probe.used_memory.store(1 << 60, Ordering::Relaxed),
            "-ERR no base file: no room: ",
        ),
    ];
    for (change, why) in &cases {
        let taker = Taker::new().await;
        change(&taker);
        let told = answer(taker.ask()).await;
        assert!(told.starts_with(why), "{told}");
        assert!(taker.names().is_empty(), "{why}");
        taker.server.abort();
    }

    // a second one beside the first, and a rollback that is found when the file waits for its name
    let mut taker = Taker::new().await;
    let take = taker.hold().await;
    taker.open(0);
    assert_eq!(answer(taker.ask()).await, "-ERR a take runs\r\n");
    taker.open(1);
    let done = taker.node.sync_request().await;
    {
        // the record of the rollback is on its way to the disk when the log has answered. the file is checked
        // meanwhile, and gets no name
        let status = taker.node.status.clone();
        let _naming = status.naming();
        done.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(taker.names(), ["take.part"]);
        rolled_back(&taker);
    }
    assert!(answer(take).await.contains("has ended"));
    assert!(taker.names().is_empty());
    taker.server.abort();

    // no lineage, so no directory, and a store that waits for its log
    let probe = Arc::new(Probe::default());
    let (config, server) = start_probe(probe.clone()).await;
    for (marker, why) in [
        (None, "the log has no lineage"),
        (Some("9 9"), "no confirmed"),
    ] {
        probe.replace(1, marker);
        let mut node = Node::start(&config);
        if marker.is_none() {
            node.online().await;
        }
        let (reply, take) = oneshot::channel();
        let asked = StoreRequest::Take(TakeTo::Keep, reply);
        node.send.send(asked).unwrap();
        let told = answer(take).await;
        assert!(told.contains(why), "{told}");
        node.crash().await;
    }
    server.abort();
}

/// a PING of the backend moved the offset between the line and the look at it: the take begins again, and not
/// for ever
#[tokio::test]
async fn a_moved_offset_begins_the_take_again() {
    for (pings, psyncs, told) in [
        (2, 3, ":3\r\n"),
        (9, 4, "-ERR no base file: the RDB begins at offset 1, "),
    ] {
        let mut taker = Taker::new().await;
        *taker.probe.gates.lock().unwrap() = None;
        taker.probe.pings.store(pings, Ordering::Relaxed);
        let take = taker.ask();
        if pings == 2 {
            let done = timeout(WAIT, taker.node.sync_request()).await;
            done.unwrap().send(()).unwrap();
        }
        let answer = answer(take).await;
        assert!(answer.starts_with(told), "{answer}");
        let commands = taker.probe.commands.lock().unwrap().clone();
        let asked = commands.iter().filter(|c| c.starts_with("PSYNC")).count();
        assert_eq!(asked, psyncs);
        assert!(!taker.part().exists());
        taker.server.abort();
    }
}
