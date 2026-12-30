//! the store in S5 of a stop (crate::drain)

use super::*;

const HOUR: Duration = Duration::from_secs(3600);

/// one look at what the store does. it gets no time besides these
async fn once<T>(work: &mut (impl Future<Output = T> + Unpin)) -> Option<T> {
    tokio::select! {
        biased;
        ended = work => Some(ended),
        () = std::future::ready(()) => None,
    }
}

/// lets the store run until the test has what it waits for
async fn runs_until<T>(
    store: &mut (impl Future<Output = Result<End>> + Unpin),
    what: impl Future<Output = T>,
) -> T {
    tokio::select! {
        biased;
        ended = store => panic!("the store ended: {ended:?}"),
        got = timeout(WAIT, what) => got.expect("the store does not get there"),
    }
}

/// all connections so far, also one that is on its way
async fn connections(probe: &Probe, config: &Config) -> usize {
    let mut last = TcpStream::connect(&config.backend_addr).await.unwrap();
    last.write_all(b"*1\r\n$5\r\nRESET\r\n").await.unwrap();
    last.read_exact(&mut [0; 8]).await.unwrap();
    probe.connections.load(Ordering::Relaxed)
}

/// the actor lets the store build the backend that it has found empty
async fn lets_build(node: &mut mpsc::UnboundedReceiver<StoreEvent>) {
    match timeout(WAIT, node.recv()).await.expect("a build") {
        Some(StoreEvent::SyncLog(done)) => done.send(()).unwrap(),
        _ => panic!("the store did not ask for a sync"),
    }
}

/// a store with its backend and what a stop reads of it
struct Stopping {
    probe: Arc<Probe>,
    status: Arc<Status>,
    acl: Arc<Acl>,
    send: mpsc::UnboundedSender<StoreRequest>,
    events: mpsc::UnboundedSender<StoreEvent>,
    node: mpsc::UnboundedReceiver<StoreEvent>,
    worker: JoinHandle<Result<End>>,
}

/// the backend holds each INCR until the test lets it go
async fn stopping(probe: Probe) -> Stopping {
    stopping_with(probe, TIMING).await
}

async fn stopping_with(probe: Probe, timing: Timing) -> Stopping {
    let probe = Arc::new(Probe {
        increments: Some(Semaphore::new(0)),
        ..probe
    });
    // no queue refusal of key a
    probe.refused.store(true, Ordering::Relaxed);
    // the server ends with the runtime of the test
    let (config, _server) = start_probe(probe.clone()).await;
    let answers = !probe.silent.load(Ordering::Relaxed) && !probe.loading.load(Ordering::Relaxed);
    let builds = answers && probe.state.lock().unwrap().is_empty();
    let status = Arc::new(Status::new(&config));
    let acl = Arc::new(Acl::open());
    let (send, recv) = mpsc::unbounded_channel();
    let (events, mut node) = mpsc::unbounded_channel();
    let worker = tokio::spawn(life(
        config.clone(),
        log_of(0, []),
        recv,
        events.clone(),
        Arc::new(Failpoints::new(false)),
        acl.clone(),
        Arc::new(Hints::new(&config.backend_addr)),
        status.clone(),
        timing,
    ));
    if builds {
        lets_build(&mut node).await;
    }
    Stopping {
        probe,
        status,
        acl,
        send,
        events,
        node,
        worker,
    }
}

impl Stopping {
    fn deliver(&self, entries: Vec<Delivery>) {
        self.send.send(StoreRequest::Apply(entries)).unwrap();
    }

    /// waits until the backend has got this many of them
    async fn holds(&self, count: usize) {
        let arrived = async {
            while increments(&self.probe) < count {
                sleep(Duration::from_millis(1)).await;
            }
        };
        timeout(WAIT, arrived).await.expect("an INCR");
    }

    /// S5 comes, and the store ends without an error of its own
    async fn ends(self, state: State, end: End, case: &str) {
        self.status.drain.set(state);
        let ended = timeout(WAIT, self.worker).await.expect(case);
        assert_eq!(ended.unwrap().unwrap(), end, "{case}");
    }

    async fn applied(&mut self, slot: Slot) {
        loop {
            if let StoreEvent::Applied { slot: at, .. } = next_event(&mut self.node).await
                && at == slot
            {
                return;
            }
        }
    }
}

/// the connection breaks after the second exchange of a batch went out and before its replies, and S5 comes
/// before the next open: the store reads the marker, without a flush
#[tokio::test]
async fn a_stop_reads_the_marker_that_a_broken_batch_left() {
    for (left, silent, replayed) in [
        (Some("0 0"), false, false),
        (None, false, false),
        (None, true, false),
        // the batch that breaks is one of a replay
        (None, false, true),
    ] {
        let case = format!("{left:?}, silent {silent}, replayed {replayed}");
        let mut store = stopping(Probe::default()).await;
        store.deliver(vec![increment(0, 0, b"a")]);
        store.holds(1).await;
        release_increments(&store.probe, 1);
        store.applied(0).await;
        store.deliver(vec![increment(1, 1, b"a")]);
        store.holds(2).await;
        if replayed {
            // the next open resumes at slot 0 and applies the slot again
            *store.probe.cut.lock().unwrap() = Some(Some("0 0"));
            release_increments(&store.probe, 1);
            store.holds(3).await;
        }
        store.status.drain.set(State::StoreStop);
        store.probe.silent.store(silent, Ordering::Relaxed);
        *store.probe.cut.lock().unwrap() = Some(left);
        release_increments(&store.probe, 1);
        if silent {
            timeout(WAIT, store.probe.unanswered.notified())
                .await
                .expect("an open");
            assert!(!store.worker.is_finished(), "{case}");
            assert!(!store.status.drain.batch_in_hand(), "{case}");
            store.worker.abort();
        } else {
            timeout(WAIT, store.worker).await.unwrap().unwrap().unwrap();
            let opens = 2 + usize::from(replayed);
            assert_eq!(store.probe.opens(), opens, "{case}");
        }
        assert_eq!(
            store.status.drain.marker_in_doubt(),
            left.is_none(),
            "{case}"
        );
        assert_eq!(store.probe.flushes(), 0, "{case}");
    }
}

/// another process comes back with the `pending` of a batch of this life. the node keeps it, and does not take
/// it for one whose marker is known
#[tokio::test]
async fn a_foreign_backend_with_the_marker_of_a_broken_batch_leaves_the_doubt() {
    let mut store = stopping(Probe::default()).await;
    store.deliver(vec![increment(0, 0, b"a")]);
    store.holds(1).await;
    *store.probe.cut.lock().unwrap() = Some(None);
    store.probe.run.store(1, Ordering::Relaxed);
    release_increments(&store.probe, 1);
    while !matches!(next_event(&mut store.node).await, StoreEvent::Waiting) {}
    assert!(store.status.drain.marker_in_doubt());
    let (status, probe) = (store.status.clone(), store.probe.clone());
    store.ends(State::StoreStop, End::Done, "foreign").await;
    assert!(status.drain.marker_in_doubt());
    assert_eq!(probe.flushes(), 0);
}

/// without a batch in doubt the stop opens nothing: after a batch that ended, without any, and while the
/// backend loads
#[tokio::test]
async fn a_stop_without_a_batch_in_doubt_opens_no_backend() {
    for (loading, applies) in [(false, true), (false, false), (true, false)] {
        let probe = Probe {
            loading: loading.into(),
            ..Probe::default()
        };
        let mut store = stopping(probe).await;
        if applies {
            store.deliver(vec![increment(0, 0, b"a")]);
            store.holds(1).await;
            release_increments(&store.probe, 1);
            store.applied(0).await;
        } else {
            next_event(&mut store.node).await;
        }
        store.status.drain.set(State::StoreStop);
        timeout(WAIT, store.worker).await.unwrap().unwrap().unwrap();
        assert!(!store.status.drain.marker_in_doubt());
        assert_eq!(store.probe.opens(), usize::from(!loading), "{loading}");
    }
}

/// the second batch of one `Apply` is a batch in hand like the first
#[tokio::test]
async fn each_batch_of_one_apply_is_in_hand() {
    let store = stopping(Probe::default()).await;
    let window = MAX_BATCH_DELIVERIES as Slot;
    let entries = (0..=window).map(|slot| match slot % window {
        0 => increment(slot, slot, b"b"),
        _ => Delivery {
            value: Value::Noop,
            ..increment(slot, slot, b"b")
        },
    });
    store.deliver(entries.collect());
    store.holds(1).await;
    release_increments(&store.probe, 1);
    store.holds(2).await;
    store.status.drain.set(State::StoreStop);
    assert!(store.status.drain.batch_in_hand());
    release_increments(&store.probe, 1);
    timeout(WAIT, store.worker).await.unwrap().unwrap().unwrap();
}

/// what is ready when the stop comes
#[derive(Clone, Copy, Debug, PartialEq)]
enum Beside {
    /// the check of a backend that waits for the log
    WaitingCheck,
    /// that of one that loads its dataset
    LoadingCheck,
    Read,
    /// a read behind the batch in hand
    ReadAfterBatch,
    /// the open after the pause of a recovery
    PauseEnd,
}

/// everything that is ready beside the stop stays where it is. ready before the stop comes or after it, the
/// store sees both at once
#[tokio::test]
async fn the_stop_comes_before_all_that_is_ready() {
    let timing = Timing {
        step_timeout: HOUR,
        retry_delay: Duration::from_millis(1),
        waiting_check: Duration::from_millis(5),
        ..TEST_TIMING
    };
    for beside in [
        Beside::WaitingCheck,
        Beside::LoadingCheck,
        Beside::Read,
        Beside::ReadAfterBatch,
        Beside::PauseEnd,
    ] {
        let checks = matches!(beside, Beside::WaitingCheck | Beside::LoadingCheck);
        let batch = matches!(beside, Beside::ReadAfterBatch | Beside::PauseEnd);
        let probe = Arc::new(Probe {
            increments: Some(Semaphore::new(0)),
            loading: (beside == Beside::LoadingCheck).into(),
            ..Probe::default()
        });
        probe.refused.store(true, Ordering::Relaxed);
        if beside == Beside::WaitingCheck {
            probe.run.store(1, Ordering::Relaxed);
            probe.set_marker("4 4");
        }
        let (config, _server) = start_probe(probe.clone()).await;
        if !checks {
            // a build takes too long for each run. they resume in what this one leaves
            let built = Node::start(&config);
            let mut node = built.events;
            lets_build(&mut node).await;
            let online = next_event(&mut node).await;
            assert!(matches!(online, StoreEvent::Online { marker: None }));
            built.worker.abort();
        }
        for run in 0..200 {
            let case = format!("{beside:?}, run {run}");
            if !checks {
                probe.replace(0, Some("0 0"));
            }
            let status = Arc::new(Status::new(&config));
            let (send, mut queue) = mpsc::unbounded_channel();
            let (events, mut node) = mpsc::unbounded_channel();
            let core = log_of(0, []);
            let mut store = Box::pin(super::super::serve(
                config.clone(),
                &mut queue,
                core.answers(&config, events),
                Arc::new(Failpoints::new(false)),
                Arc::new(Acl::open()),
                Arc::new(Hints::new(&config.backend_addr)),
                status.clone(),
                timing,
            ));
            if checks {
                let answer = runs_until(&mut store, read_counts(&send)).await;
                assert_eq!(answer.unwrap(), LOADING);
            } else {
                let online = runs_until(&mut store, next_event(&mut node)).await;
                assert!(matches!(online, StoreEvent::Online { marker: Some(0) }));
                send.send(StoreRequest::Apply(core.takes(vec![increment(0, 0, b"a")])))
                    .unwrap();
                let applied = runs_until(&mut store, next_event(&mut node)).await;
                assert!(matches!(applied, StoreEvent::Applied { slot: 0, .. }));
            }
            if batch {
                let held = increments(&probe) + 1;
                send.send(StoreRequest::Apply(core.takes(vec![increment(1, 1, b"a")])))
                    .unwrap();
                let arrives = async {
                    while increments(&probe) < held {
                        sleep(Duration::from_millis(1)).await;
                    }
                };
                runs_until(&mut store, arrives).await;
            }
            if beside == Beside::PauseEnd {
                *probe.cut.lock().unwrap() = Some(Some("0 0"));
                release_increments(&probe, 1);
                let event = runs_until(&mut store, next_event(&mut node)).await;
                assert!(matches!(event, StoreEvent::Recovering), "{case}");
            }
            let before = connections(&probe, &config).await;
            let stop = || status.drain.set(State::StoreStop);
            if run % 2 == 0 {
                stop();
            }
            // and nothing that the backend is asked for has an answer
            if checks {
                probe.silent.store(true, Ordering::Relaxed);
                sleep(2 * timing.waiting_check).await;
            } else if beside == Beside::PauseEnd {
                sleep(5 * timing.retry_delay).await;
            } else {
                *probe.mute.lock().unwrap() = Some("MGET a");
                let _reply = read_counts(&send);
            }
            stop();
            let mut ended = once(&mut store).await;
            if batch {
                // the batch in hand, or the one look at the marker that the cut one left
                assert!(ended.is_none(), "{case}");
                if beside == Beside::ReadAfterBatch {
                    release_increments(&probe, 1);
                }
                ended = Some(timeout(WAIT, &mut store).await.expect(&case));
            }
            assert_eq!(ended.expect(&case).unwrap(), End::Done, "{case}");
            drop(store);
            if matches!(beside, Beside::Read | Beside::ReadAfterBatch) {
                let read = queue.try_recv();
                assert!(matches!(read, Ok(StoreRequest::Read { .. })), "{case}");
            }
            probe.silent.store(false, Ordering::Relaxed);
            *probe.mute.lock().unwrap() = None;
            let after = connections(&probe, &config).await;
            let looks = usize::from(beside == Beside::PauseEnd);
            assert_eq!(after, before + 1 + looks, "{case}");
        }
    }
}

/// what is under way without a batch is dropped by the stop, and also when the actor leaves. nothing of
/// it has a time limit here, so only that ends it
#[tokio::test]
async fn a_look_and_a_pause_end_with_the_stop() {
    #[derive(Clone, Copy, Debug)]
    enum Under {
        FirstOpen,
        WaitingCheck,
        LoadingCheck,
        Read,
        Pause,
        SyncBeforeFlush,
    }
    for under in [
        Under::FirstOpen,
        Under::WaitingCheck,
        Under::LoadingCheck,
        Under::Read,
        Under::Pause,
        Under::SyncBeforeFlush,
    ] {
        for actor_leaves in [false, true] {
            let case = format!("{under:?}, actor leaves {actor_leaves}");
            // for a log that it does not have
            let waits = matches!(under, Under::WaitingCheck | Under::SyncBeforeFlush);
            let probe = Probe {
                silent: matches!(under, Under::FirstOpen).into(),
                loading: matches!(under, Under::LoadingCheck).into(),
                mute: Mutex::new(matches!(under, Under::Read).then_some("MGET a")),
                run: usize::from(waits).into(),
                ..Probe::default()
            };
            if waits {
                probe.set_marker("4 4");
            }
            let timing = Timing {
                step_timeout: HOUR,
                retry_delay: match under {
                    Under::Pause => HOUR,
                    _ => TEST_TIMING.retry_delay,
                },
                ..TEST_TIMING
            };
            let mut store = stopping_with(probe, timing).await;
            let (mut held, mut unanswered) = (None, None);
            match under {
                Under::FirstOpen => {}
                Under::WaitingCheck => {
                    let answer = read_counts(&store.send).await.unwrap();
                    assert_eq!(answer, LOADING, "{case}");
                    store.probe.silent.store(true, Ordering::Relaxed);
                }
                Under::LoadingCheck => {
                    let event = next_event(&mut store.node).await;
                    assert!(matches!(event, StoreEvent::Loading(true)), "{case}");
                    store.probe.silent.store(true, Ordering::Relaxed);
                }
                Under::Read => {
                    held = Some(read_counts(&store.send));
                    let arrives = async {
                        let sent = |word: &String| word.starts_with("MGET a");
                        while !store.probe.commands.lock().unwrap().iter().any(sent) {
                            sleep(Duration::from_millis(1)).await;
                        }
                    };
                    timeout(WAIT, arrives).await.expect(&case);
                }
                Under::Pause => {
                    store.deliver(vec![increment(0, 0, b"a")]);
                    store.holds(1).await;
                    *store.probe.cut.lock().unwrap() = Some(Some("0 0"));
                    release_increments(&store.probe, 1);
                    while !matches!(next_event(&mut store.node).await, StoreEvent::Recovering) {}
                }
                Under::SyncBeforeFlush => {
                    store.deliver((0..5).map(|slot| increment(slot, slot, b"b")).collect());
                    let asks = async {
                        loop {
                            // the actor does not answer
                            if let Some(StoreEvent::SyncLog(done)) = store.node.recv().await {
                                return done;
                            }
                        }
                    };
                    unanswered = Some(timeout(WAIT, asks).await.expect(&case));
                }
            }
            if store.probe.silent.load(Ordering::Relaxed) {
                let asked = store.probe.unanswered.notified();
                timeout(WAIT, asked).await.expect(&case);
            }
            assert!(!store.worker.is_finished(), "{case}");
            assert!(!store.status.drain.batch_in_hand(), "{case}");
            let probe = store.probe.clone();
            if actor_leaves {
                store.node.close();
                store.ends(State::Serving, End::NodeGone, &case).await;
            } else {
                store.ends(State::StoreStop, End::Done, &case).await;
            }
            assert_eq!(probe.flushes(), 0, "{case}");
            drop((held, unanswered));
        }
    }
}

/// a flush is a step like a batch, and what the open does after it does not begin any more
#[tokio::test]
async fn a_flush_in_hand_ends_before_the_store() {
    let probe = Probe::default();
    probe.set_marker("4 4");
    probe.run.store(1, Ordering::Relaxed);
    let mut store = stopping(probe).await;
    let entries = (0..5).map(|slot| increment(slot, slot, b"b"));
    store.deliver(entries.collect());
    let flushes = async {
        tokio::select! {
            () = store.probe.rebuild_started.notified() => {}
            // it answers SyncLog
            _ = next_event(&mut store.node) => panic!("an event before the flush"),
        }
    };
    timeout(WAIT, flushes).await.expect("a flush");
    let probe = store.probe.clone();
    let commands = probe.commands.lock().unwrap().len();
    store.status.drain.set(State::StoreStop);
    tokio::task::yield_now().await;
    assert!(!store.worker.is_finished() && store.status.drain.batch_in_hand());
    probe.finish_rebuild.notify_one();
    store.ends(State::StoreStop, End::Done, "a flush").await;
    assert_eq!(probe.flushes(), 1);
    // the rest of the flush, and nothing of the open that asked for it
    assert_eq!(
        probe.commands.lock().unwrap()[commands..],
        [
            "FUNCTION FLUSH SYNC",
            "SCRIPT FLUSH SYNC",
            "SLOWLOG RESET",
            "COMMANDLOG RESET large-request",
            "COMMANDLOG RESET large-reply",
            "HOTKEYS RESET"
        ]
    );
}

/// a tracking client outlives S2 with its pin open. its reads are registered behind the batch, and the backend
/// is silent after the reply that verified this one: nothing is in hand then, and a stop does not wait
#[tokio::test]
async fn the_registration_behind_a_batch_does_not_hold_the_stop() {
    for registers in [true, false] {
        let mut store = stopping(Probe::default()).await;
        // before that the core gives the store a slot without its registration
        let online = next_event(&mut store.node).await;
        assert!(matches!(online, StoreEvent::Online { .. }));
        let (fake, pin) = Fake::start(&store.acl.subscribers).await;
        // the one before the batch has its answer, and the one after it has none
        let answers = [b":1\r\n".as_slice(), b""].map(Bytes::from_static);
        fake.registrations.lock().unwrap().extend(answers);
        let keys = vec![Bytes::from_static(b"read-key")];
        let registration = Arc::new(pin.registration(0, keys, false));
        let mut tracked = increment(0, 100, b"a");
        tracked.registration = Some(registration.clone());
        store.deliver(vec![tracked]);
        store.holds(1).await;
        fake.mute.store(true, Ordering::Relaxed);
        let sent = || fake.registration_count.load(Ordering::Relaxed);
        if registers {
            release_increments(&store.probe, 1);
            let arrives = async {
                while sent() < 2 {
                    sleep(Duration::from_millis(1)).await;
                }
            };
            timeout(WAIT, arrives).await.expect("a registration");
            assert!(!store.status.drain.batch_in_hand());
        } else {
            store.status.drain.set(State::StoreStop);
            release_increments(&store.probe, 1);
        }
        let status = store.status.clone();
        let began = Instant::now();
        store
            .ends(State::StoreStop, End::Done, "a registration")
            .await;
        assert!(began.elapsed() < PIN_TIMEOUT, "{:?}", began.elapsed());
        assert!(!status.drain.marker_in_doubt());
        assert_eq!(sent(), 1 + usize::from(registers));
        drop(pin);
    }
}

/// the actor leaves while an open asks it for the log. that is no failed open: the store ends there with the
/// actor, whose own end says why
#[tokio::test]
async fn an_open_does_not_fail_when_the_actor_has_left() {
    let (events, mut node) = mpsc::unbounded_channel();
    let mut open = Box::pin(super::super::ask(&events, vec![0]));
    assert!(once(&mut open).await.is_none());
    assert!(matches!(node.try_recv(), Ok(StoreEvent::Look { .. })));
    drop(node);
    assert!(once(&mut open).await.is_none());
}

/// from the stop on no step begins, and what stands behind the end of one does not either
#[tokio::test]
async fn no_batch_begins_after_the_stop() {
    let status = crate::status::tests::status();
    let drain = &status.drain;
    let step = drain.step().await;
    assert!(drain.batch_in_hand());
    drain.set(State::StoreStop);
    assert!(once(&mut Box::pin(drain.step_ends(step))).await.is_none());
    assert!(!drain.batch_in_hand());
    assert!(once(&mut Box::pin(drain.step())).await.is_none());
    assert!(!drain.batch_in_hand());
}

/// when the actor of the test goes
#[derive(Clone, Copy, Debug, PartialEq)]
enum Actor {
    /// it answers the store to the end of the log
    Stays,
    /// before the store reports the slots that its batch applied
    LeavesBefore,
    /// between that report and the answer to SyncLog
    LeavesBetween,
}

/// the error of the batch in hand is the end of the node in each state, wherever the actor is. that it has
/// left is no error
#[tokio::test]
async fn an_error_of_the_batch_in_hand_ends_the_node_whatever_the_actor_does() {
    for state in [State::Leaving, State::StoreStop] {
        for actor in [Actor::Stays, Actor::LeavesBefore, Actor::LeavesBetween] {
            let case = format!("{state:?}, {actor:?}");
            let store = stopping(Probe::default()).await;
            let mut unknown = increment(1, 101, b"a");
            unknown.reply_resp3 = None;
            let Value::Entry(entry) = &mut unknown.value else {
                unreachable!();
            };
            entry.id.origin = 1;
            entry.cmds = vec![["EVAL", "return 0", "0"].map(Bytes::from).to_vec()];
            store.deliver(vec![increment(0, 100, b"a"), unknown]);
            store.holds(1).await;
            store.status.drain.set(state);

            let mut tasks = JoinSet::new();
            let worker = store.worker;
            tasks.spawn(async { worker.await.expect("store") });
            let mut node = store.node;
            let (leaves, left) = oneshot::channel();
            tasks.spawn(async move {
                if actor == Actor::LeavesBefore {
                    return Ok(End::Done);
                }
                loop {
                    let event = node.recv().await;
                    let reported = matches!(event, Some(StoreEvent::Applied { slot: 0, .. }));
                    if actor == Actor::LeavesBetween && reported {
                        leaves.send(()).unwrap();
                        break;
                    }
                    match event {
                        Some(StoreEvent::SyncLog(done)) => drop(done.send(())),
                        Some(_) => {}
                        // the end of the store is told by the store
                        None => std::future::pending().await,
                    }
                }
                Ok(End::Done)
            });
            if actor == Actor::LeavesBefore {
                store.events.closed().await;
            }
            drop(store.events);
            release_increments(&store.probe, 1);
            let outcome = crate::Outcome::new();
            let ended = timeout(WAIT, crate::supervise(tasks, &store.status, &outcome)).await;
            let error = ended.expect(&case);
            let unsupported = error.downcast_ref::<BackendError>();
            assert!(
                matches!(
                    unsupported,
                    Some(BackendError::UnsupportedApply { slot: 1, .. })
                ),
                "{case}: {error:?}"
            );
            // from S5 on the store does not wait for the answer, so there is no between
            if state == State::Leaving {
                assert_eq!(left.await.is_ok(), actor == Actor::LeavesBetween, "{case}");
            }
        }
    }
}

/// a batch without an error ends before its store does, also when the actor has left
#[tokio::test]
async fn a_batch_in_hand_ends_after_the_actor_has_left() {
    for (state, end) in [
        (State::Leaving, End::NodeGone),
        (State::StoreStop, End::Done),
    ] {
        let mut store = stopping(Probe::default()).await;
        store.deliver(vec![increment(0, 0, b"a")]);
        store.holds(1).await;
        store.status.drain.set(state);
        store.node.close();
        tokio::task::yield_now().await;
        assert!(!store.worker.is_finished() && store.status.drain.batch_in_hand());
        release_increments(&store.probe, 1);
        let probe = store.probe.clone();
        store.ends(state, end, state.word()).await;
        assert_eq!(probe.counts.lock().unwrap()[0], 1);
    }
}
