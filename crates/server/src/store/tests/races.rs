//! what happens between two steps of the store: a connection that ends after an apply, and a log that grows
//! while the backend is opened

use super::*;

/// what answers at the address after the connection has ended
#[derive(Clone, Copy, Debug, PartialEq)]
enum After {
    Same,
    /// the same data, once they are loaded
    Loads,
    /// an empty process
    Replaced,
    /// one with a function library of somebody else, until that is gone
    Foreign,
}

impl After {
    fn takes_place(self, probe: &Arc<Probe>) {
        match self {
            After::Same => return,
            After::Loads => probe.loading.store(true, Ordering::Relaxed),
            After::Replaced => probe.replace(1, None),
            After::Foreign => {
                probe.replace(1, None);
                probe.hold_library("other");
            }
        }
        let probe = probe.clone();
        tokio::spawn(async move {
            sleep(TEST_TIMING.waiting_check * 2).await;
            probe.loading.store(false, Ordering::Relaxed);
            probe.libraries.lock().unwrap().clear();
        });
    }
}

/// the entry between two INCR b
#[derive(Clone, Copy, Debug, PartialEq)]
enum Middle {
    /// takes the channels of a subscriber away. a monitor is asked about too
    Acl,
    /// acknowledged when it was proposed: nobody waits for its reply
    Blind,
    /// refused when it is queued. so its apply fails, and has verified the one before it
    Refused,
}

impl Middle {
    fn delivery(self) -> Delivery {
        match self {
            Middle::Acl => acl_entry(1, &["SETUSER", "vr:own", "&d*"]),
            Middle::Blind => Delivery {
                reply_resp3: None,
                ..increment(1, 101, b"b")
            },
            Middle::Refused => increment(1, 101, b"a"),
        }
    }

    fn probe(self) -> Arc<Probe> {
        Arc::new(Probe {
            replay_faults: Some(ReplayFaults::default()),
            refused: AtomicBool::new(self != Middle::Refused),
            ..Default::default()
        })
    }

    /// INCR a and INCR b, each applied once
    fn counts(self) -> [usize; 2] {
        match self {
            Middle::Acl => [0, 2],
            Middle::Blind => [0, 3],
            Middle::Refused => [1, 2],
        }
    }

    /// the only right replies
    fn replies(self) -> [Option<&'static str>; 3] {
        match self {
            Middle::Acl => [Some(":1\r\n"), Some("+OK\r\n"), Some(":2\r\n")],
            Middle::Blind => [Some(":1\r\n"), None, Some(":3\r\n")],
            Middle::Refused => [Some(":1\r\n"), Some(":1\r\n"), Some(":2\r\n")],
        }
    }
}

fn reply_of(replies: Option<AppliedReplies>) -> Option<String> {
    replies.map(|replies| match replies {
        AppliedReplies::Backend(frames) => String::from_utf8(frames.concat()).unwrap(),
        _ => panic!("another reply than that of the backend"),
    })
}

/// the slot of the marker, if it is verified
fn verified_slot(probe: &Probe) -> Option<Slot> {
    let state = probe.state.lock().unwrap();
    let applied = state.get(MARKER_KEY.as_bytes())?;
    let verified = state.get(VERIFIED_KEY.as_bytes()) == Some(applied);
    verified.then(|| Slot::from(applied[0] - b'0'))
}

/// as many of the commands as an apply sends, and the first one of the open that follows a refusal
fn up_to_the_open(commands: &[String]) -> usize {
    let open = commands.iter().position(|c| c == "INFO persistence server");
    open.map_or(commands.len(), |open| open + 1)
}

/// applies the three slots while the connection of this command ends. gives the commands of the backend and the
/// replies that the node was told
async fn apply_with_a_cut(
    middle: Middle,
    after: After,
    cut: Option<usize>,
) -> (Vec<String>, Vec<Option<String>>) {
    let name = format!("{middle:?}, {after:?}, command {cut:?}");
    let probe = middle.probe();
    let (config, server) = start_probe(probe.clone()).await;
    let points = Arc::new(Failpoints::new(false));
    let mut node = Node::start_at(&config, points, log_of(0, []), TEST_TIMING);
    assert_eq!(node.online().await, None);
    let (_fake, pin) = holder(&node.acl, "own", &["c".into()]).await;
    let _monitor = node.acl.subscribers.monitor(None, &"viewer".into());

    probe.commands.lock().unwrap().clear();
    // the last slot that the backend had verified before the connection ended
    let verified = Arc::new(Mutex::new(None));
    let (last, mut left) = (verified.clone(), cut);
    *probe.ends.lock().unwrap() = Some(Box::new(move |probe, _| {
        let Some(now) = left else {
            return false;
        };
        if let Some(slot) = verified_slot(probe) {
            *last.lock().unwrap() = Some(slot);
        }
        left = now.checked_sub(1);
        if now == 0 {
            after.takes_place(probe);
        }
        now == 0
    }));
    let send = node.send.clone();
    let apply = |batch| send.send(StoreRequest::Apply(batch)).unwrap();
    apply(vec![increment(0, 100, b"b"), middle.delivery()]);
    let mut told = Vec::new();
    while told.len() < 3 {
        let event = timeout(WAIT, node.event()).await.expect(&name);
        let StoreEvent::Applied { slot, replies, .. } = event else {
            continue;
        };
        assert_eq!(slot, told.len() as Slot, "{name}");
        if (middle, slot) == (Middle::Acl, 1) {
            assert!(pin.subscription().output.is_closed(), "{name}");
        }
        told.push(reply_of(replies));
        if slot == 1 {
            apply(vec![increment(2, 102, b"b")]);
        }
    }
    let commands = probe.commands.lock().unwrap().clone();
    let verified = *verified.lock().unwrap();
    for (slot, (reply, right)) in (0..).zip(told.iter().zip(middle.replies())) {
        match reply {
            Some(reply) => assert_eq!(Some(&reply[..]), right, "{name}: slot {slot}"),
            None => assert!(
                right.is_none() || verified < Some(slot),
                "{name}: slot {slot}"
            ),
        }
    }
    assert_eq!(*probe.counts.lock().unwrap(), middle.counts(), "{name}");
    node.deliver(3..4);
    loop {
        match node.event().await {
            StoreEvent::Applied { slot, .. } => break assert_eq!(slot, 3, "{name}"),
            _ => assert!(!node.worker.is_finished(), "{name}"),
        }
    }
    server.abort();
    (commands, told)
}

/// decisions A8, A14 and B6, at each await of an apply: wherever the connection ends, the node is told each slot
/// once and in order. a slot that the backend had verified by then comes with its reply, whatever answers after
/// that, and no other slot with a wrong one. the store goes on
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_is_told_once_with_its_reply_wherever_the_connection_ends() {
    use After::*;
    for (middle, afters) in [
        (Middle::Acl, &[Same, Loads, Replaced, Foreign][..]),
        (Middle::Blind, &[Same, Loads]),
        (Middle::Refused, &[Same, Loads]),
    ] {
        let (commands, told) = apply_with_a_cut(middle, After::Same, None).await;
        let lost = |slot| (middle, slot) == (Middle::Refused, 1);
        for (slot, (told, right)) in told.iter().zip(middle.replies()).enumerate() {
            assert_eq!(
                told.as_deref(),
                right.filter(|_| !lost(slot)),
                "{middle:?}: {slot}"
            );
        }
        let cuts: Vec<_> = (0..up_to_the_open(&commands)).collect();
        for cuts in cuts.chunks(4) {
            let mut runs = tokio::task::JoinSet::new();
            for &cut in cuts {
                for &after in afters {
                    runs.spawn(apply_with_a_cut(middle, after, Some(cut)));
                }
            }
            runs.join_all().await;
        }
    }
}

/// a stop comes to S5 at this command. then the next life of the node begins with the same log
async fn apply_with_a_stop(middle: Middle, stop: usize) {
    let name = format!("{middle:?}, a stop at command {stop}");
    let probe = middle.probe();
    let (config, server) = start_probe(probe.clone()).await;
    let points = || Arc::new(Failpoints::new(false));
    let mut node = Node::start_at(&config, points(), log_of(0, []), TEST_TIMING);
    assert_eq!(node.online().await, None);
    let (_fake, _pin) = holder(&node.acl, "own", &["c".into()]).await;
    let _monitor = node.acl.subscribers.monitor(None, &"viewer".into());

    let (status, mut seen) = (node.status.clone(), 0);
    *probe.ends.lock().unwrap() = Some(Box::new(move |_, _| {
        if seen == stop {
            status.drain.set(State::StoreStop);
        }
        seen += 1;
        false
    }));
    let slots = [
        increment(0, 100, b"b"),
        middle.delivery(),
        increment(2, 102, b"b"),
    ];
    let apply = |slots: &[Delivery]| {
        let again = |delivery: &Delivery| Delivery {
            value: delivery.value.clone(),
            boundary: None,
            registration: None,
            ..*delivery
        };
        let slots = slots.iter().map(again).collect();
        node.send.send(StoreRequest::Apply(slots)).unwrap();
    };
    apply(&slots[..2]);
    let mut told = 0;
    while let Some(event) = timeout(WAIT, node.events.recv()).await.expect(&name) {
        match event {
            StoreEvent::SyncLog(done) => done.send(()).unwrap(),
            StoreEvent::Applied { slot, replies, .. } => {
                assert_eq!(slot, told, "{name}");
                let right = middle.replies()[slot as usize];
                if let Some(reply) = reply_of(replies) {
                    assert_eq!(Some(&reply[..]), right, "{name}: slot {slot}");
                }
                told += 1;
                if slot == 1 {
                    apply(&slots[2..]);
                }
            }
            _ => {}
        }
    }
    assert_eq!(node.worker.await.unwrap().unwrap(), End::Done, "{name}");
    let verified = verified_slot(&probe).map_or(0, |slot| slot + 1);
    assert!(told <= verified, "{name}: {told} told, {verified} verified");

    *probe.ends.lock().unwrap() = None;
    let mut node = Node::start_at(&config, points(), log_of(0, slots), TEST_TIMING);
    let mut next = 0;
    while next < 3 {
        let event = timeout(WAIT, node.event()).await.expect(&name);
        if let StoreEvent::Applied { slot, replies, .. } = event {
            assert_eq!(slot, next, "{name}");
            // the backend has it from the life before, whose clients are gone
            assert!(slot >= verified || replies.is_none(), "{name}: slot {slot}");
            next += 1;
        }
    }
    assert_eq!(*probe.counts.lock().unwrap(), middle.counts(), "{name}");
    server.abort();
}

/// decisions 6 of the stop, at each await of an apply: the store drops what stands behind the batch in hand, and a
/// slot that it has not told by then is told by nobody in this life. the next one finds it at the marker and does
/// not apply it again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_is_told_at_most_once_wherever_a_stop_comes() {
    for middle in [Middle::Acl, Middle::Blind, Middle::Refused] {
        let (commands, _) = apply_with_a_cut(middle, After::Same, None).await;
        let stops: Vec<_> = (0..up_to_the_open(&commands)).collect();
        for stops in stops.chunks(8) {
            let mut runs = tokio::task::JoinSet::new();
            for &stop in stops {
                runs.spawn(apply_with_a_stop(middle, stop));
            }
            runs.join_all().await;
        }
    }
}

/// what the log turns out to hold at the marker of the backend, the sixth slot from the start on
#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    /// the entry of the marker, and a slot above it
    Same,
    Noop,
    Another,
    /// the log ends below it
    Nothing,
}

/// decisions C9: an open finds the marker above the log, and the log reaches it before the store has its start. an
/// agreement confirms the backend without another delivery. a contradiction keeps the backend and the node, with
/// LOADING, until an operator empties it
#[tokio::test]
async fn a_log_that_grows_during_an_open_is_asked_again_about_the_marker() {
    async fn test(start: Slot, first: bool, at: At) {
        let name = format!("from slot {start}, first open {first}: {at:?}");
        let marker = start + 5;
        let probe = Arc::new(Probe {
            loading: AtomicBool::new(!first),
            ..Default::default()
        });
        *probe.counts.lock().unwrap() = [0, 9];
        let text = format!("{marker} {marker}");
        probe.set(&[MARKER_KEY, &text, VERIFIED_KEY, &text].map(|word| word.to_owned().into()));
        let (config, server) = start_probe(probe.clone()).await;
        record(0, false).write(&config.wal_dir).unwrap();
        let slot = |slot| increment(slot, slot, b"b");
        let core = log_of(start, (start..start + 2).map(slot));
        if start > 0 {
            let below = (start - 1, start - 1);
            files::TestFile::counted(start, below, 7).publish(&config);
            core.cut(start, Some(start - 1));
        }
        core.decides_late((start + 2..marker).map(slot));
        core.decides_late(match at {
            At::Same => vec![slot(marker), slot(marker + 1)],
            At::Noop => vec![Delivery {
                value: Value::Noop,
                ..slot(marker)
            }],
            At::Another => vec![increment(marker, marker + 1, b"b")],
            At::Nothing => Vec::new(),
        });
        let points = Arc::new(Failpoints::new(false));
        let mut node = Node::start_at(&config, points, core, TEST_TIMING);
        if !first {
            assert!(node.loading().await, "{name}");
            probe.loading.store(false, Ordering::Relaxed);
            assert!(!node.loading().await, "{name}");
        }
        let kept = || {
            (
                probe.flushes(),
                probe.has_marker(),
                probe.counts.lock().unwrap()[1],
            )
        };
        match at {
            At::Same => node.built(start..marker + 2).await,
            At::Nothing => {
                while kept() == (0, Some(text.clone()), 9) && node.events.is_empty() {
                    sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(read_counts(&node.send).await.unwrap(), LOADING, "{name}");
                assert_eq!(kept(), (0, Some(text), 9), "{name}");
                node.deliver(marker..marker + 2);
                node.built(start..marker + 2).await;
            }
            At::Noop | At::Another => {
                while node.status.held().backend != status::Backend::KeptOther {
                    assert!(!node.worker.is_finished(), "{name}");
                    sleep(Duration::from_millis(1)).await;
                }
                while !matches!(node.event().await, StoreEvent::Waiting) {}
                node.assert_waiting().await;
                assert_eq!(kept(), (0, Some(text), 9), "{name}");
                let noted = std::fs::read_to_string(config.wal_dir.join("backend.verdict"));
                let held = match at {
                    At::Noop => "noop\n".to_owned(),
                    _ => format!("entry {}\n", marker + 1),
                };
                assert!(noted.unwrap().ends_with(&held), "{name}");
                probe.empty();
                probe.finish_rebuild.notify_one();
                node.built(start..marker + 1).await;
            }
        }
        // the entries of the log above the marker, or above the file of seven
        let count = match at {
            At::Same | At::Nothing => 10,
            At::Noop | At::Another => {
                let below = if start > 0 { 7 } else { 0 };
                below + 5 + usize::from(at == At::Another)
            }
        };
        assert_eq!(
            read_counts(&node.send).await.unwrap(),
            format!(
                "*2\r\n$1\r\n0\r\n${}\r\n{count}\r\n",
                count.to_string().len()
            ),
            "{name}"
        );
        assert!(!node.worker.is_finished(), "{name}");
        server.abort();
    }
    for start in [0, 100] {
        for first in [true, false] {
            for at in [At::Same, At::Noop, At::Another, At::Nothing] {
                let test = test(start, first, at);
                let name = format!("from slot {start}, first open {first}: {at:?}");
                timeout(WAIT, test).await.expect(&name);
            }
        }
    }
}

/// decisions C9: INFO also answers during a load, with what is there so far. a load that begins behind the marker,
/// in an open or in a look, is a load and no other foreign data. the operator reads of those once
#[tokio::test]
async fn a_load_that_begins_behind_the_marker_is_no_other_foreign_data() {
    let readings = [
        "INFO persistence replication memory keyspace",
        "FUNCTION LIST",
    ];
    // those of the open, which has judged the marker by the first INFO, and those of the first look. a backend
    // without a library is asked for no names
    let cases = [("oldlib", 1..=4), ("", 1..=2)];
    let cases = cases.map(|(library, readings)| readings.map(move |reading| (library, reading)));
    for (library, reading) in cases.into_iter().flatten() {
        let test = async {
            let logs = Logs::default();
            let _guard = logs.capture();
            let probe = Arc::new(Probe::default());
            match library {
                "" => probe.set(&["key", "value"].map(Bytes::from)),
                _ => probe.hold_library(library),
            }
            let mut left = Some(reading);
            *probe.ends.lock().unwrap() = Some(Box::new(move |probe, command| {
                if readings.contains(&command) {
                    if left == Some(0) {
                        probe.loading.store(true, Ordering::Relaxed);
                    }
                    left = left.and_then(|left: usize| left.checked_sub(1));
                }
                false
            }));
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            assert!(node.loading().await);
            probe.loading.store(false, Ordering::Relaxed);
            while node.status.foreign(node.status.held()).is_none() {
                sleep(Duration::from_millis(5)).await;
            }
            probe.checked().await;
            assert_eq!(logs.lines("foreign_data").len(), 1);
            assert_eq!(probe.changes(), [""; 0]);
            server.abort();
        };
        let name = format!("library {library:?}, reading {reading}");
        timeout(WAIT, test).await.expect(&name);
    }
}

/// decisions A9: a node waits for the load of its backend, and the next load begins while the log is applied to
/// it. the slots that come meanwhile are for the start after that one
#[tokio::test]
async fn a_backend_that_loads_again_in_a_replay_is_waited_for_again() {
    let test = async {
        let probe = Arc::new(Probe {
            loading: AtomicBool::new(true),
            replay_faults: Some(ReplayFaults::default()),
            refused: AtomicBool::new(true),
            fatal: Mutex::new(Some(b"a")),
            ..Default::default()
        });
        let (config, server) = start_probe(probe.clone()).await;
        let core = log_of(0, [increment(0, 0, b"b"), increment(1, 1, b"a")]);
        let points = Arc::new(Failpoints::new(false));
        let mut node = Node::start_at(&config, points, core, TEST_TIMING);
        assert!(node.loading().await);
        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        assert!(node.loading().await);
        *probe.fatal.lock().unwrap() = None;
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.deliver(2..3);
        node.assert_waiting().await;
        assert!(!node.loading().await);
        node.built(0..3).await;
        assert_eq!(*probe.counts.lock().unwrap(), [1, 2]);
        server.abort();
    };
    timeout(WAIT, test).await.unwrap();
}
