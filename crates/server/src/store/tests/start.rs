//! a store whose log begins above slot 0: what it says about a marker, and that no verdict depends on
//! where the log begins

use valkeyraft_proto::{ChangeId, ConfigChange, Op, Touch};

use super::{files::TestFile, touches::PAIR, *};
use crate::proposal;

/// of the members. it has no command for a backend
fn change(slot: Slot) -> Value {
    Value::Config(ConfigChange {
        id: ChangeId {
            origin: 1,
            incarnation: 1,
            seq: slot,
        },
        expects: 0,
        op: Op::Remove { id: 2 },
    })
}

/// slot 9 left the t_eff 100
fn from_ten() -> History {
    let mut log = History::new(10, 100);
    let noop = Delivery {
        value: Value::Noop,
        ..increment(11, 0, b"b")
    };
    for delivery in [increment(10, 90, b"b"), noop, increment(12, 120, b"b")] {
        log.push(delivery).unwrap();
    }
    log
}

#[test]
fn the_log_answers_for_a_marker_from_its_start_on() {
    use Answer::*;
    let log = from_ten();
    for (marker, answer) in [
        ((0, 100), BelowStart),
        // the start alone does not tell whether slot 9 was an entry
        ((9, 100), BelowStart),
        ((9, 99), BelowStart),
        // its own ts_ms is lower: the fold goes on from what lies below the start
        ((10, 100), Agrees),
        ((10, 90), Contradicts),
        ((11, 100), Contradicts),
        ((12, 120), Agrees),
        ((12, 100), Contradicts),
        ((13, 120), NotReached),
        ((Slot::MAX, 120), NotReached),
    ] {
        assert_eq!(log.answer(marker), answer, "{marker:?}");
    }
}

#[test]
fn a_cut_moves_the_start_and_keeps_the_time() {
    let mut log = from_ten();
    assert!(log.push(increment(12, 120, b"b")).is_err());
    assert_eq!(log.cut(9).unwrap().len() + log.cut(10).unwrap().len(), 0);
    assert!(log.cut(14).is_err());
    assert_eq!((log.start(), log.next(), log.t_eff()), (10, 13, 120));

    let dropped: Vec<_> = log
        .cut(12)
        .unwrap()
        .iter()
        .map(|item| item.delivery.slot)
        .collect();
    assert_eq!(dropped, [10, 11]);
    assert_eq!((log.start(), log.next()), (12, 13));
    assert!(log.get(11).is_none());
    assert_eq!(log.get(12).unwrap().delivery.slot, 12);
    assert_eq!(log.range(12..13)[0].delivery.slot, 12);

    assert_eq!(log.cut(13).unwrap().len(), 1);
    assert_eq!((log.start(), log.next(), log.t_eff()), (13, 13, 120));
    log.push(increment(13, 7, b"b")).unwrap();
    assert_eq!(log.get(13).unwrap().t_eff, 120);
}

/// a marker below the start, right below it, at the start, at the end and above it, in the process that
/// the record names and in another one: only a marker that the log holds permits a flush
#[tokio::test]
async fn only_a_marker_that_the_log_holds_lets_a_backend_be_flushed() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Case {
        /// kept, whatever process answers
        Unproved,
        /// resumed in the own process, else flushed
        Held,
        /// resumed in the own process, else kept
        Ahead,
    }
    use Case::*;
    for (marker, case) in [
        ("3 3", Unproved),
        ("9 9", Unproved),
        ("9 8", Unproved),
        ("10 10", Held),
        ("14 14", Held),
        ("12 11", Unproved),
        ("20 20", Ahead),
    ] {
        for (ours, rebuild) in [(true, false), (true, true), (false, false)] {
            let name = format!("{marker}, ours {ours}, rebuild {rebuild}");
            let probe = Arc::new(Probe::default());
            probe.finish_rebuild.notify_one();
            probe.set_marker(marker);
            let (config, server) = start_probe(probe.clone()).await;
            identity::record(&config.wal_dir, &run_id(usize::from(!ours))).unwrap();
            let before = recorded(&config);
            TestFile::empty(10).publish(&config);
            let log = log_of(10, (10..15).map(|slot| increment(slot, slot, b"b")));
            let opened = open_beside(&config, &log, rebuild).await.expect(&name);
            let resumes = ours && !rebuild && case != Unproved;
            let flushes = !resumes && case == Held;
            assert_eq!(probe.flushes(), usize::from(flushes), "{name}");
            match opened {
                Local::Online(backend) => {
                    assert!(resumes || flushes, "{name}");
                    assert_eq!(backend.applier.marker().is_some(), resumes, "{name}");
                }
                Local::Waiting(_) => {
                    assert!(!resumes && !flushes, "{name}");
                    assert_eq!(*probe.state.lock().unwrap(), verified(marker), "{name}");
                    assert_eq!(probe.acl_log_reads.load(Ordering::Relaxed), 0, "{name}");
                    assert_eq!(recorded(&config), before, "{name}");
                }
                Local::Foreign(_) | Local::Loading(_) => panic!("{name}"),
            }
            server.abort();
        }
    }
}

/// the slots that follow change nothing: the node answers LOADING, and the log says why
#[tokio::test]
async fn a_store_waits_beside_a_marker_below_its_start() {
    let logs = Logs::default();
    let _guard = logs.capture();
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("9 9");
        let (config, server) = start_probe(probe.clone()).await;
        identity::record(&config.wal_dir, &run_id(0)).unwrap();
        let mut node = Node::start_from(&config, 10);
        node.assert_waiting().await;
        node.deliver(10..14);
        node.assert_waiting().await;
        probe.checked().await;
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("9 9"));
        assert_eq!(probe.flushes(), 0);
        assert_eq!(logs.lines("begins above it, at slot 10").len(), 1);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// xorshift
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

const LEN: Slot = 2400;
/// where the other stores begin. the log has no entry in the two slots below and none there. right before
/// that it touches a key, and right after it a transaction watches the other key of the bucket
const AROUND: [Slot; 3] = [500, 1111, 2000];

pub(super) fn words(line: &str) -> Vec<Bytes> {
    let words = line.split(' ');
    words
        .map(|word| Bytes::copy_from_slice(word.as_bytes()))
        .collect()
}

/// a decided log with writes, deadlines, watches, touches outside of the declared keys, reaps, Noops and
/// controls, and with clocks that go back
pub(super) fn generated(seed: u64) -> Vec<Value> {
    let mut rng = Rng::new(seed);
    let mut clock = 1_700_000_000_000;
    let key = |rng: &mut Rng| format!("k{}", rng.below(150));
    let mut log = Vec::new();
    for slot in 0..LEN {
        clock += rng.below(8);
        // the clock of another origin can be behind
        let ts_ms = clock - rng.below(3) * 10;
        let near = |slots: Range<u64>| {
            AROUND.iter().any(|at| {
                (slot + 3)
                    .checked_sub(*at)
                    .is_some_and(|n| slots.contains(&n))
            })
        };
        let (touches, quiet, watches) = (near(0..1), near(1..4), near(5..6));
        let kind = match (touches, quiet, watches) {
            (true, ..) => 0,
            (_, true, _) => 90 + rng.below(10),
            (.., true) => 57,
            _ => rng.below(100),
        };
        if kind >= 98 {
            log.push(change(slot));
            continue;
        }
        if kind >= 95 {
            log.push(Value::Noop);
            continue;
        }
        if kind >= 90 {
            log.push(Value::Control {
                kind: 7,
                body: Bytes::from_static(b"control"),
            });
            continue;
        }
        let (name, db) = if touches {
            (PAIR[0].into(), 0)
        } else {
            (key(&mut rng), rng.below(2) as u8)
        };
        let mut value = increment(slot, ts_ms, b"").value;
        let Value::Entry(entry) = &mut value else {
            unreachable!()
        };
        entry.db = db;
        entry.keys = words(&name);
        entry.cmds = vec![words(&format!("INCR {name}"))];
        match kind {
            0..40 => {}
            40..50 => {
                let deadline = ts_ms + rng.below(60);
                entry.cmds = vec![words(&format!("SET {name} {slot} PXAT {deadline}"))];
            }
            50..53 => {
                entry.cmds = vec![words(&format!("COPY {name} {name} DB 2 REPLACE"))];
                entry.touches = vec![Touch::Key {
                    db: 2,
                    key: name.into(),
                }];
            }
            53 if rng.below(4) == 0 => {
                let flush = vec![Command::new(words("FLUSHALL"), ts_ms)];
                let made =
                    proposal::prepare(entry.id, ts_ms, db, Mode::Quorum, EntryKind::Cmd, flush);
                **entry = made.unwrap().0;
                assert_eq!(entry.touches, [Touch::All]);
            }
            53 => {
                entry.keys.clear();
                entry.cmds = vec![words("FLUSHDB")];
                entry.touches = vec![Touch::Db(db)];
            }
            54..57 => {
                entry.kind = EntryKind::Reap;
                entry.cmds.clear();
            }
            _ => {
                entry.kind = EntryKind::Txn;
                let other = key(&mut rng);
                entry.keys.push(other.clone().into());
                entry.cmds.push(words(&format!("RPUSH l{other} {slot}")));
                entry.keys.push(format!("l{other}").into());
                if watches {
                    entry.watch.push(Watch {
                        db: 0,
                        key: PAIR[1].into(),
                        from: slot - 5,
                        seen_ms: ts_ms,
                        deadline: -1,
                    });
                }
                for _ in 0..1 + rng.below(2) {
                    let back = if rng.below(4) == 0 { 400 } else { 60 };
                    let from = slot.saturating_sub(rng.below(back));
                    let seen_ms = ts_ms.saturating_sub(rng.below(40));
                    entry.watch.push(Watch {
                        db: rng.below(3) as u8,
                        key: key(&mut rng).into(),
                        from,
                        seen_ms,
                        deadline: match rng.below(4) {
                            0 => (seen_ms + rng.below(80)) as i64 - 10,
                            1 => -2,
                            _ => -1,
                        },
                    });
                }
            }
        }
        log.push(value);
    }
    log
}

/// the slot, its t_eff and whether its transaction aborted
type Verdicts = Vec<(Slot, u64, bool)>;

/// no entry registers this script, so every backend refuses a call by it, and its entry touches nothing
pub(super) const UNKNOWN: [u8; 64] = [b'f'; 64];

pub(super) fn refused(value: &Value) -> bool {
    matches!(value, Value::Entry(entry) if entry.cmds.iter().flatten().any(|word| **word == UNKNOWN))
}

/// t_eff and the table below a slot, as a base file would bring them. made from the log alone
fn below(log: &[Value], start: Slot) -> (u64, TouchTable) {
    let (mut t_eff, mut touches) = (0, TouchTable::default());
    for (slot, value) in log[..start as usize].iter().enumerate() {
        if let Value::Entry(entry) = value {
            t_eff = t_eff.max(entry.ts_ms);
        }
        if !touches.aborted(value, t_eff) && !refused(value) {
            touches.record(value, slot as Slot);
        }
    }
    (t_eff, touches)
}

/// the file of this slot, without its dataset
fn file_below(log: &[Value], next: Slot) -> TestFile {
    let (t_eff, touches) = below(log, next);
    let entry = |value: &Value| matches!(value, Value::Entry(_));
    let last = log[..next as usize].iter().rposition(entry);
    TestFile {
        marker: last.map(|slot| (slot as Slot, t_eff)),
        touches,
        ..TestFile::empty(next)
    }
}

/// a store that nothing serves, over the backend at this address. its log is synced for this open, and
/// later by `syncs` alone
pub(super) async fn store_at(
    config: &Config,
    core: &Core,
) -> (Store, mpsc::UnboundedReceiver<StoreEvent>) {
    let (events, mut seen) = mpsc::unbounded_channel();
    let store = Store::open(
        config.clone(),
        core.answers(config, events),
        Arc::new(Failpoints::new(false)),
        Arc::new(Acl::open()),
        Arc::new(Hints::new(&config.backend_addr)),
        Arc::new(Status::new(config)),
        TIMING,
    );
    let mut store = std::pin::pin!(store);
    loop {
        tokio::select! {
            store = &mut store => return (store.unwrap(), seen),
            Some(event) = seen.recv() => sync(event),
        }
    }
}

fn sync(event: StoreEvent) {
    if let StoreEvent::SyncLog(done) = event {
        let _ = done.send(());
    }
}

fn syncs(mut events: mpsc::UnboundedReceiver<StoreEvent>) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            sync(event);
        }
    });
}

/// a store that waits has no log. what was delivered to it is in the log of the core alone
#[tokio::test]
async fn a_store_that_waits_takes_no_slot() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("9 9");
    let (config, server) = start_probe(probe).await;
    let (mut store, events) = store_at(&config, &log_of(0, [])).await;
    syncs(events);
    let slots = (0..5).map(|slot| increment(slot, slot, b"b"));
    store.deliver(slots.collect()).await.unwrap();
    assert!(matches!(store.backend, Local::Waiting(kept) if kept.marker == Some((9, 9))));
    assert!(store.cut(1, TouchTable::default()).is_err());
    assert_eq!(
        (store.started, store.log.next(), store.reported),
        (false, 0, 0)
    );
    server.abort();
}

/// batches of one entry from now on, so a replay fails at one slot
fn single_entries(store: &mut Store) {
    for at in [0, 2, 4] {
        store.batching.confirmed(at..at + 2);
    }
    assert!(store.batching.active());
}

/// the slots go through the core, as the node delivers them
async fn deliver(store: &mut Store, core: &Core, slots: impl Iterator<Item = Delivery>) {
    let slots = core.takes(slots.collect());
    store.deliver(slots).await.unwrap();
}

/// /metrics has the length of the ACL log in the backend: that of the file, that of an own backend, whose slot 4
/// is not applied again, and each write above
#[tokio::test]
async fn every_open_counts_the_acl_log_of_the_backend() {
    let write = |slot| {
        let mut write = acl_write(slot, ["ACL", "SETUSER", "vr:u", "on"]);
        let Value::Entry(entry) = &mut write.value else {
            unreachable!()
        };
        let state = format!("SELECT {}", valkeyraft_proto::STATE_DB);
        let log = format!("RPUSH {ACL_LOG_KEY} call");
        entry.cmds.extend([&*state, &log, "SELECT 0"].map(words));
        write
    };
    for ours in [false, true] {
        let probe = Arc::new(Probe::default());
        if ours {
            probe.set_marker("4 4");
            probe.set(&[ACL_LOG_KEY, "8"].map(Bytes::from));
        }
        let (config, server) = start_probe(probe.clone()).await;
        identity::record(&config.wal_dir, &run_id(0)).unwrap();
        let state = format!("{MARKER_KEY},3 3,{VERIFIED_KEY},3 3,{ACL_LOG_KEY},2");
        let file = TestFile {
            rdb: rdb_of("", [0, 4], &state),
            ..TestFile::counted(4, (3, 3), 4)
        };
        file.publish(&config);
        let core = log_of(4, [write(4), write(5)]);
        core.cut(4, Some(3));
        let (mut store, events) = store_at(&config, &core).await;
        syncs(events);
        let counted = |store: &Store, calls: usize| {
            assert_eq!(probe.acl_calls(), calls);
            assert_eq!(store.status.acl_log_entries.get(), Some(calls as u64));
        };
        let at_open = if ours { 8 } else { 2 };
        counted(&store, at_open);
        let given = std::mem::take(&mut store.given);
        store.deliver(given).await.unwrap();
        let applied = if ours { 9 } else { 4 };
        counted(&store, applied);
        deliver(&mut store, &core, std::iter::once(write(6))).await;
        counted(&store, applied + 1);

        // an empty process is built from the file
        probe.replace(1, None);
        store.recover_read(BackendError::Closed).await.unwrap();
        counted(&store, 2 + 3);
        assert_eq!(probe.flushes(), 0);
        server.abort();
    }
}

/// a recovery that is set aside for a load can end in a store that begins at another slot: what it verified
/// before and after that still compares (A9)
#[tokio::test]
async fn another_start_in_a_suspended_recovery_keeps_its_progress() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let core = log_of(0, []);
        let (mut store, events) = store_at(&config, &core).await;
        syncs(events);
        single_entries(&mut store);
        let key = |slot| -> &'static [u8] {
            match slot {
                81 => b"81",
                82 => b"82",
                84 => b"84",
                86 => b"86",
                _ => b"b",
            }
        };
        let entries = (0..100).map(|slot| increment(slot, slot, key(slot)));
        deliver(&mut store, &core, entries).await;
        assert_eq!(store.reported, 100);

        // an empty process takes the place of the backend, and the replay ends it at slot 81. the
        // next one loads its dataset
        probe.replace(1, None);
        *probe.fatal.lock().unwrap() = Some(b"81");
        store.recover_read(BackendError::Closed).await.unwrap();
        assert!(matches!(store.backend, Local::Loading(_)));

        *probe.fatal.lock().unwrap() = None;
        probe.loading.store(false, Ordering::Relaxed);
        TestFile::counted(50, (49, 49), 50).publish(&config);
        core.cut(50, Some(49));
        let refused = [82, 84, 86].map(|slot| (Bytes::from_static(key(slot)), 1));
        probe.queue_refusals.lock().unwrap().extend(refused);
        let replayed = store.check_waiting().await;
        replayed.expect("each replay got further than the one before");
        assert!(matches!(store.backend, Local::Online(_)));
        assert_eq!((store.log.start(), store.reported), (50, 100));
        let refusals = probe.queue_refusals.lock().unwrap();
        assert!(refusals.values().all(|left| *left == 0), "{refusals:?}");
        server.abort();
    })
    .await
    .unwrap();
}

/// the log can begin anew while slots are on their way: in the batch that met the change, and in one that
/// the node sent before it. the node gives them again, so none of them is applied twice
#[tokio::test]
async fn a_slot_that_was_on_its_way_at_a_start_is_applied_once() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let core = log_of(0, []);
        let (mut store, events) = store_at(&config, &core).await;
        syncs(events);
        let slots = |slots: Range<Slot>| slots.map(|slot| increment(slot, slot, b"b"));
        deliver(&mut store, &core, slots(0..3)).await;
        single_entries(&mut store);
        TestFile::counted(3, (2, 2), 3).publish(&config);
        core.cut(3, Some(2));
        probe.replace(1, None);
        deliver(&mut store, &core, slots(3..6)).await;
        assert_eq!((store.log.start(), store.reported), (3, 6));
        deliver(&mut store, &core, slots(4..7)).await;
        assert_eq!((store.log.next(), store.reported), (7, 7));
        assert_eq!(*probe.counts.lock().unwrap(), [0, 7]);
        server.abort();
    })
    .await
    .unwrap();
}

/// above slot 0 too, a replay that verifies nothing is no progress from the first time on, and the
/// third in a row stops the node
#[tokio::test]
async fn the_third_replay_without_progress_stops_a_store_that_begins_above_slot_0() {
    for lost in [2, 3] {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            let (config, server) = start_probe(probe.clone()).await;
            TestFile::empty(100).publish(&config);
            let core = log_of(100, []);
            let (mut store, events) = store_at(&config, &core).await;
            syncs(events);
            single_entries(&mut store);
            let entries = (100..104).map(|slot| increment(slot, slot, b"b"));
            deliver(&mut store, &core, entries).await;

            probe.replace(1, None);
            probe.lost_pending.store(lost, Ordering::Relaxed);
            let recovered = store.recover_read(BackendError::Closed).await;
            assert_eq!(probe.lost_pending.load(Ordering::Relaxed), 0, "{lost}");
            if lost < 3 {
                recovered.unwrap();
                assert!(matches!(store.backend, Local::Online(_)));
            } else {
                let error = recovered.unwrap_err().to_string();
                let told = "replay made no progress after 3 attempts: last slot 100, furthest \
                            verified prefix length 0";
                assert!(error.contains(told), "{error}");
            }
            server.abort();
        })
        .await
        .unwrap();
    }
}

#[test]
fn a_cut_past_the_verified_prefix_is_no_progress() {
    let mut recovery = Recovery::new(false, 0);
    let lost = BackendError::Closed;
    recovery.replay_failed(0..81, false, &lost).unwrap();
    // the log begins at slot 90 now, and nothing from there on is verified
    for _ in 0..2 {
        recovery.replay_failed(90..90, false, &lost).unwrap();
    }
    let error = recovery.replay_failed(90..90, false, &lost).unwrap_err();
    let error = error.to_string();
    assert!(error.contains("no progress after 3 attempts"), "{error}");
}

/// slots next to the highest one: nothing adds to a slot before it has capped what it adds
#[tokio::test]
async fn a_log_that_ends_next_to_the_highest_slot_overflows_nowhere() {
    const START: Slot = Slot::MAX - 10;
    for next in [START + 1, Slot::MAX] {
        let end = replay_end(START, next, false, &Batching::default(), &BTreeMap::new());
        assert_eq!(end, next);
    }
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let key = Bytes::from_static(b"last");
        probe.queue_refusals.lock().unwrap().insert(key, 1);
        let (config, server) = start_probe(probe.clone()).await;
        TestFile::empty(START).publish(&config);
        let core = log_of(START, []);
        let (mut store, events) = store_at(&config, &core).await;
        syncs(events);
        // the batch fails once, and its recovery replays it
        let entry = increment(START, 100, b"last");
        deliver(&mut store, &core, [entry].into_iter()).await;
        assert_eq!((store.log.next(), store.reported), (START + 1, START + 1));
        // an empty backend gets the log from its start
        probe.replace(1, None);
        store.recover_read(BackendError::Closed).await.unwrap();
        assert_eq!(*probe.counts.lock().unwrap(), [1, 0]);

        store.cut(START + 1, store.touches.clone()).unwrap();
        TestFile::counted(START + 1, (START, 100), 0).publish(&config);
        core.cut(START + 1, Some(100));
        assert_eq!(
            (store.log.start(), store.log.next()),
            (START + 1, START + 1)
        );
        let entry = increment(START + 1, 101, b"b");
        deliver(&mut store, &core, [entry].into_iter()).await;
        probe.replace(2, None);
        store.reopen().await.unwrap();
        assert!(matches!(store.backend, Local::Online(_)));
        assert_eq!(store.reported, START + 2);
        assert_eq!(*probe.counts.lock().unwrap(), [0, 1]);
        server.abort();
    })
    .await
    .unwrap();
}

/// the bytes that a base file holds of it
fn encoded(table: &TouchTable) -> Vec<u8> {
    postcard::to_allocvec(table).unwrap()
}

struct Played {
    store: Store,
    core: Core,
    events: mpsc::UnboundedReceiver<StoreEvent>,
    seen: Verdicts,
    next: Slot,
}

impl Played {
    async fn open(config: &Config, core: Core) -> Self {
        let (store, events) = store_at(config, &core).await;
        assert!(matches!(store.backend, Local::Online(_)));
        Played {
            next: store.reported,
            store,
            core,
            events,
            seen: Vec::new(),
        }
    }

    /// the slots up to `end`, in pieces of any size
    async fn play(&mut self, log: &[Value], end: Slot, rng: &mut Rng) {
        let next = self.store.log.next();
        let to = end.min(next + 1 + rng.below(120));
        let deliveries = (next..to).map(|slot| Delivery {
            value: log[slot as usize].clone(),
            ..increment(slot, 0, b"")
        });
        deliver(&mut self.store, &self.core, deliveries).await;
        self.look().await;
    }

    /// a file of what the backend holds now, with the table of the store
    async fn take(&mut self, log: &[Value]) -> TestFile {
        let Local::Online(backend) = &mut self.store.backend else {
            panic!("the backend is gone");
        };
        let taken = rdb_of_nothing(&mut backend.applier, TIMING).await;
        TestFile {
            rdb: taken.unwrap().0,
            touches: self.store.touches.clone(),
            ..file_below(log, self.store.log.next())
        }
    }

    /// the backend is opened again in the same process, as after a connection that broke
    async fn reopen(&mut self) {
        // any flush would wait for the sync of the log, which nobody answers here
        let reopened = self.store.recover_read(BackendError::Closed);
        timeout(WAIT, reopened).await.expect("a flush").unwrap();
        assert!(matches!(self.store.backend, Local::Online(_)));
        self.look().await;
    }

    /// until the last slot that the store has reported
    async fn look(&mut self) {
        while self.next < self.store.reported {
            match self.events.recv().await.unwrap() {
                StoreEvent::Applied {
                    slot,
                    t_eff,
                    replies,
                    ..
                } => {
                    let aborted = matches!(replies, Some(AppliedReplies::WatchAborted));
                    self.seen.push((slot, t_eff, aborted));
                    assert_eq!(slot, self.next);
                    self.next += 1;
                }
                StoreEvent::Online { .. } | StoreEvent::Recovered => {}
                _ => panic!("a recovery with a flush, or a wait"),
            }
        }
    }
}

/// one log in a store from slot 0, in one that is cut at random places, and in stores from three files, each
/// opened again now and then: the same verdicts, times, data and bytes of the table. the first file is of a
/// store from slot 0, and each other one of a store that began at the file before it. `empty` gives a new
/// backend, `data` tells what it holds
pub(super) async fn the_start_changes_nothing<B>(
    seed: u64,
    log: &[Value],
    empty: impl AsyncFn() -> (Config, B),
    data: impl AsyncFn(&B) -> String,
) {
    let end = log.len() as Slot;
    let rng = &mut Rng::new(seed + 1);

    let (config, backend) = empty().await;
    let mut whole = Played::open(&config, log_of(0, [])).await;
    while whole.store.log.next() < end {
        whole.play(log, end, rng).await;
    }
    let (want, want_data) = (whole.seen, data(&backend).await);
    let want_table = encoded(&whole.store.touches);
    assert!(want_table == encoded(&below(log, end).1));
    assert_eq!(want.len() as Slot, end);
    let aborted = want.iter().filter(|(.., aborted)| *aborted).count();
    println!("seed {seed}: {end} slots, {aborted} aborted, {want_data}");
    assert!(aborted > 100, "{aborted} transactions aborted");

    let (config, backend) = empty().await;
    let mut cut = Played::open(&config, log_of(0, [])).await;
    let (mut cuts, mut reopened) = (0, 0);
    while cut.store.log.next() < end {
        cut.play(log, end, rng).await;
        let (start, next) = (cut.store.log.start(), cut.store.log.next());
        if rng.below(2) == 0 {
            // now and then nothing is left, and the marker lies below the start
            let left = if rng.below(4) == 0 { 0 } else { rng.below(200) };
            let to = next.saturating_sub(left).max(start);
            cut.store.cut(to, below(log, to).1).unwrap();
            assert_eq!(cut.store.log.start(), to);
            // a base moves only to a file
            if to > start {
                file_below(log, to).publish(&config);
                cut.core.cut(to, Some(below(log, to).0));
            }
            cuts += 1;
        }
        assert!(cut.store.cut(next + 1, TouchTable::default()).is_err());
        if rng.below(2) == 0 {
            let start = cut.store.log.start();
            cut.reopen().await;
            assert_eq!(cut.store.log.start(), start);
            reopened += 1;
        }
    }
    println!("{cuts} cuts, opened again {reopened} times");
    assert!(cuts > 5 && reopened > 5);
    assert_eq!(cut.seen, want, "cut");
    assert_eq!(data(&backend).await, want_data, "cut");
    assert!(encoded(&cut.store.touches) == want_table, "cut");

    let mut before: Option<TestFile> = None;
    for start in AROUND {
        let (config, backend) = empty().await;
        // the backend has to hold what lies below the start, and its marker may not lie there
        let entry = |slot: &Slot| matches!(log[*slot as usize], Value::Entry(_));
        let through = (start..end).find(entry).unwrap();
        assert!(!entry(&(start - 1)) && through > start, "start {start}");
        let begins = before.as_ref().map_or(0, |file| file.next);
        let core = log_of(begins, []);
        core.cut(begins, Some(below(log, begins).0));
        if let Some(file) = before {
            file.publish(&config);
        }
        let mut first = Played::open(&config, core).await;
        assert_eq!(first.store.log.start(), begins);
        while first.store.log.next() < start {
            first.play(log, start, rng).await;
        }
        let file = first.take(log).await;
        while first.store.log.next() <= through {
            first.play(log, through + 1, rng).await;
        }
        drop(first);

        let t_eff = below(log, start).0;
        // that backend goes on, and a new one is built from the file
        for (how, (config, backend)) in [("on", (config, backend)), ("new", empty().await)] {
            let name = format!("start {start}, {how}");
            file.clone().publish(&config);
            let core = log_of(start, []);
            core.cut(start, Some(t_eff));
            let mut played = Played::open(&config, core).await;
            while played.store.log.next() < end {
                played.play(log, end, rng).await;
                if rng.below(3) == 0 {
                    played.reopen().await;
                }
            }
            assert_eq!(played.store.log.start(), start, "{name}");
            assert_eq!(played.seen, want[start as usize..], "{name}");
            assert_eq!(data(&backend).await, want_data, "{name}");
            assert!(encoded(&played.store.touches) == want_table, "{name}");
        }
        before = Some(file);

        // the log is one that would show it: without the touches below the start verdicts differ
        let (mut t_eff, mut forgetful) = (t_eff, TouchTable::default());
        let wrong = (start..end).filter(|&slot| {
            let value = &log[slot as usize];
            if let Value::Entry(entry) = value {
                t_eff = t_eff.max(entry.ts_ms);
            }
            forgetful.certify(value, slot, t_eff) != want[slot as usize].2
        });
        assert!(wrong.count() > 0, "start {start}");
    }
}

#[tokio::test]
async fn no_verdict_depends_on_where_the_log_begins() {
    for seed in 1..=4 {
        let empty = async || {
            let probe = Arc::new(Probe::default());
            let (config, _) = start_probe(probe.clone()).await;
            (config, probe)
        };
        let data = async |probe: &Arc<Probe>| {
            assert_eq!(probe.flushes(), 0);
            let marker = probe.stored(&Bytes::from_static(MARKER_KEY.as_bytes()));
            format!("{:?} {marker:?}", probe.counts.lock().unwrap())
        };
        let log = generated(seed);
        timeout(WAIT, the_start_changes_nothing(seed, &log, empty, data))
            .await
            .unwrap();
    }
}

/// a script that the backend refused touched nothing, and one that ran did. the log alone does not say
/// which of them it was, so the store has to know it when it drops the slot
#[tokio::test]
async fn a_cut_remembers_which_script_ran() {
    use valkeyraft_proto::script::{Call, REJECTED, Source};
    for rejected in [false, true] {
        let probe = Arc::new(Probe::default());
        probe.set_marker("1 101");
        if rejected {
            probe.set(&[REJECTED, "0"].map(Bytes::from));
        }
        let (config, server) = start_probe(probe.clone()).await;
        identity::record(&config.wal_dir, &run_id(0)).unwrap();
        let mut played = Played::open(&config, log_of(0, [])).await;
        let key = Bytes::from_static(b"a");
        let mut script = increment(0, 100, b"a");
        let mut watched = increment(2, 102, b"b");
        let (Value::Entry(entry), Value::Entry(txn)) = (&mut script.value, &mut watched.value)
        else {
            unreachable!()
        };
        entry.keys.push(key.clone());
        entry.cmds = vec![
            Call {
                id: &Bytes::from(vec![b'a'; 64]),
                source: Source::Eval,
                read_only: false,
                seed: 1,
                numkeys: 1,
                input: std::slice::from_ref(&key),
            }
            .operation(),
        ];
        txn.kind = EntryKind::Txn;
        txn.watch.push(Watch {
            db: 0,
            key,
            from: 0,
            seen_ms: 100,
            deadline: -1,
        });
        let Played { store, core, .. } = &mut played;
        deliver(store, core, [script].into_iter()).await;
        let touches = store.touches.clone();
        deliver(store, core, [increment(1, 101, b"b")].into_iter()).await;
        store.cut(1, touches).unwrap();
        TestFile::counted(1, (0, 100), 0).publish(&config);
        core.cut(1, Some(100));
        played.reopen().await;
        deliver(&mut played.store, &played.core, [watched].into_iter()).await;
        played.look().await;
        assert_eq!(played.seen.last(), Some(&(2, 102, !rejected)));
        server.abort();
    }
}
