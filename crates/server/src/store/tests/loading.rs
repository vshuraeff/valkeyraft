//! a backend that loads its dataset, is away or dies meanwhile, and the limit in bytes of a batch
//! (decisions A9)

use super::*;

/// the node keeps three slots applied in process 0; the next batch finds another process
async fn running(probe: &Arc<Probe>) -> (Config, Node, JoinHandle<()>) {
    runs(probe, Node::start).await
}

async fn runs(probe: &Arc<Probe>, start: fn(&Config) -> Node) -> (Config, Node, JoinHandle<()>) {
    let (config, server) = start_probe(probe.clone()).await;
    let mut node = start(&config);
    assert_eq!(node.online().await, None);
    node.apply(0..3).await;
    (config, node, server)
}

/// the process ended and another one loads
fn restart(probe: &Probe, run: usize, marker: Option<&'static str>) {
    probe.loading.store(true, Ordering::Relaxed);
    probe.replace(run, marker);
}

fn asks(probe: &Probe) -> usize {
    let commands = probe.commands.lock().unwrap();
    commands
        .iter()
        .filter(|c| c.starts_with("INFO persistence"))
        .count()
}

/// the first question can have begun before. the last shows that the preceding check finished
async fn asked_again(probe: &Probe, completed: usize) {
    let enough = asks(probe) + completed + 2;
    while asks(probe) < enough {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

impl Node {
    /// the recovery of a running node meets a process that loads
    async fn enters_loading(&mut self) {
        assert!(matches!(self.event().await, StoreEvent::Recovering));
        assert!(self.loading().await);
        assert!(matches!(self.event().await, StoreEvent::Waiting));
        self.assert_waiting().await;
    }

    async fn stops(self) -> String {
        format!("{:#}", self.ended().await.unwrap_err())
    }
}

/// the end of a load decides like any open: a verified marker that the log holds is flushed, because
/// the process is not the one the node built, one with an unfinished marker is kept, an empty dataset is
/// taken as it is. slots delivered meanwhile are applied afterwards, each once
#[tokio::test]
async fn a_running_node_waits_for_a_load_and_judges_its_end() {
    let mut ends = tokio::task::JoinSet::new();
    for (marker, flushes) in [(Some("2 2"), 1), (Some("pending"), 0), (None, 0)] {
        ends.spawn(timeout(WAIT, async move {
            let probe = Arc::new(Probe::default());
            let (config, mut node, server) = running(&probe).await;
            let pin = node.pin().await;
            restart(&probe, 1, marker);
            node.deliver(3..5);
            node.enters_loading().await;
            assert!(pin.subscription().output.is_closed());
            node.deliver(5..7);
            asked_again(&probe, 10).await;
            node.assert_waiting().await;
            assert_eq!((probe.opens(), probe.flushes()), (1, 0), "left alone");
            assert_eq!(recorded(&config), Some(run_id(0)));

            probe.finish_rebuild.notify_one();
            probe.loading.store(false, Ordering::Relaxed);
            assert!(!node.loading().await);
            if marker == Some("pending") {
                assert!(matches!(node.event().await, StoreEvent::Waiting));
                probe.changes();
                probe.checked().await;
                node.assert_waiting().await;
                assert_eq!(probe.changes(), [""; 0]);
                assert_eq!(probe.has_marker().as_deref(), marker);
                assert_eq!((probe.flushes(), recorded(&config)), (0, Some(run_id(0))));
                node.crash().await;
                server.abort();
                return;
            }
            node.applied(3..7).await;
            assert_eq!(node.online().await, Some(6));
            assert_eq!(probe.flushes(), flushes, "{marker:?}");
            assert_eq!(probe.counts.lock().unwrap()[1], 7, "{marker:?}");
            assert_eq!(recorded(&config), Some(run_id(1)));
            node.crash().await;
            server.abort();
        }));
    }
    while let Some(end) = ends.join_next().await {
        end.unwrap().unwrap();
    }
}

/// the same at a start, where the log arrives while the backend loads; a marker above the log leads
/// from the load into the wait for the log
#[tokio::test]
async fn a_starting_node_waits_for_a_load_and_then_for_its_log() {
    timeout(WAIT, async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        restart(&probe, 1, Some("4 4"));
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert!(node.loading().await);
        node.deliver(0..3);
        asked_again(&probe, 10).await;
        node.assert_waiting().await;
        assert_eq!(logs.lines("the backend loads its dataset").len(), 1);

        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
        assert_eq!(logs.lines("has loaded its dataset").len(), 1);

        probe.finish_rebuild.notify_one();
        node.deliver(3..5);
        node.applied(0..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(probe.flushes(), 1);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// a refusal in the middle of an open is a load too, not a backend that fails or has the wrong profile:
/// the refusal to compute the profile, and the one to read the marker
#[tokio::test]
async fn a_load_that_begins_during_an_open_is_waited_for() {
    for at_profile in [true, false] {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            let begins = if at_profile {
                &probe.loads_at_profile
            } else {
                &probe.loads_once_asked
            };
            begins.store(true, Ordering::Relaxed);
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            assert!(node.loading().await);
            assert!(!begins.load(Ordering::Relaxed));
            node.assert_waiting().await;
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// a node whose first open was refused half way by a load, and the process is gone again
async fn start_refused_by_a_load() -> (Arc<Probe>, Config, Node) {
    let probe = Arc::new(Probe::default());
    probe.loads_once_asked.store(true, Ordering::Relaxed);
    let (config, server) = start_probe(probe.clone()).await;
    let node = Node::start_silent(&config);
    while probe.marker_reads.load(Ordering::Relaxed) == 0 {
        tokio::task::yield_now().await;
    }
    go_away(server, &probe).await;
    (probe, config, node)
}

/// a node that starts has seen a load then, so it outlives the end of that process as a running one
/// does, also when the next one comes back only after a whole open
#[tokio::test]
async fn a_start_that_was_refused_by_a_load_outlives_a_restart() {
    for whole_open in [false, true] {
        timeout(WAIT, async {
            let logs = Logs::default();
            let _guard = logs.capture();
            let (probe, config, mut node) = start_refused_by_a_load().await;
            tokio::time::sleep(TEST_TIMING.retry_delay * 4).await;
            while whole_open && logs.lines("backend recovery failed").is_empty() {
                assert!(!node.worker.is_finished(), "one failed open");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            restart(&probe, 1, None);
            let server = serve_again(&config, &probe).await;
            assert!(node.loading().await);
            node.assert_waiting().await;
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// and like a running one it stops when nothing comes back within two opens
#[tokio::test]
async fn a_start_that_was_refused_by_a_load_stops_after_two_opens() {
    timeout(WAIT, async {
        let begin = Instant::now();
        let (_, _, node) = start_refused_by_a_load().await;
        let error = node.stops().await;
        assert!(error.contains("open local backend"), "{error}");
        assert!(error.contains("refused"), "{error}");
        assert!(begin.elapsed() > 2 * SILENT.step_timeout, "{error}");
    })
    .await
    .unwrap();
}

/// a try that is under way at the deadline of an open does not hide what the one before it was told
#[tokio::test]
async fn a_failed_open_names_the_last_answer() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        go_away(server, &probe).await;
        let mut patient = true;
        let mut server = None;
        let accepts = async {
            tokio::time::sleep(TEST_TIMING.retry_delay * 4).await;
            probe.silent.store(true, Ordering::Relaxed);
            server = Some(serve_again(&config, &probe).await);
        };
        let (found, ()) = tokio::join!(Found::at(&config, &mut patient, SILENT), accepts);
        let error = found.err().unwrap();
        assert!(error.to_string().contains("refused"), "{error}");
        assert!(unanswered(&error), "{error}");
        server.unwrap().abort();
    })
    .await
    .unwrap();
}

/// a node that waits for its log can meet a load after the check, in the open itself. it waits on for
/// its marker, however many processes load
#[tokio::test]
async fn a_waiting_node_outlives_the_loads_that_its_open_meets() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        probe.loads_once_asked.store(true, Ordering::Relaxed);
        node.deliver(3..5);
        assert!(node.loading().await);
        node.assert_waiting().await;
        for run in 1..=4 {
            restart(&probe, run, Some("4 4"));
            // the check of a node that waits for a marker asks for nothing else
            probe.checked().await;
            node.assert_waiting().await;
        }

        probe.finish_rebuild.notify_one();
        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        node.applied(0..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(probe.flushes(), 1);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// the bound that Recovery::replay_failed states: two loads start the count of failed opens again, so
/// four flushes in a row can fail, and no more
#[tokio::test]
async fn loads_allow_four_failed_flushes_in_a_row() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe {
            replay_faults: Some(ReplayFaults::default()),
            dies_at_flush: Some(3),
            ..Probe::default()
        });
        let (_, node, server) = running(&probe).await;
        probe.replace(1, Some("2 2"));
        node.deliver(3..4);
        let Node {
            send: _send,
            mut events,
            worker,
            ..
        } = node;
        let answers = async {
            while let Some(event) = events.recv().await {
                if let StoreEvent::SyncLog(done) = event {
                    done.send(()).unwrap();
                }
            }
        };
        let loads = async {
            for run in [2, 3] {
                while probe.run.load(Ordering::Relaxed) < run {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                asked_again(&probe, 1).await;
                probe.loading.store(false, Ordering::Relaxed);
            }
            worker.await.unwrap().unwrap_err().to_string()
        };
        let (error, ()) = tokio::join!(loads, answers);
        assert!(error.contains("after 3 attempts"), "{error}");
        assert_eq!(probe.flushes(), 4);
        server.abort();
    })
    .await
    .unwrap();
}

/// a process that restarts is away for seconds before it says that it loads: a running node tries
/// again within one open, and stops when nothing came back within two. a node that starts does not
#[tokio::test]
async fn a_running_node_outlives_the_gap_of_a_restart() {
    let gap = async {
        let probe = Arc::new(Probe::default());
        let (config, mut node, server) = running(&probe).await;
        go_away(server, &probe).await;
        node.deliver(3..5);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        tokio::time::sleep(TEST_TIMING.retry_delay * 20).await;
        restart(&probe, 1, None);
        let server = serve_again(&config, &probe).await;
        assert!(node.loading().await);
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        node.applied(3..5).await;
        node.crash().await;
        server.abort();
    };
    let gone = async {
        let probe = Arc::new(Probe::default());
        let (config, node, server) = runs(&probe, Node::start_silent).await;
        go_away(server, &probe).await;
        node.deliver(3..5);
        let begin = Instant::now();
        let error = node.stops().await;
        assert!(error.contains("slot 3 after 3 attempts"), "{error}");
        assert!(error.contains("refused"), "{error}");
        assert!(begin.elapsed() > 2 * SILENT.step_timeout);
        config
    };
    let both = async { tokio::join!(gap, gone) };
    let ((), config) = timeout(WAIT, both).await.unwrap();
    let error = without_timers(Node::start(&config).stops()).await;
    assert!(error.contains("open local backend"), "{error}");
}

/// only a process that goes on answering that it loads waits without a limit: the third one in a row
/// that loads stops the node, and one that could be opened begins the count again
#[tokio::test]
async fn processes_that_die_while_they_load_stop_the_node() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (_, mut node, server) = running(&probe).await;
        let mut run = 0;
        for slot in 3..5 {
            run += 1;
            restart(&probe, run, None);
            node.deliver(slot..slot + 1);
            node.enters_loading().await;
            run += 1;
            restart(&probe, run, None);
            asked_again(&probe, 1).await;
            node.assert_waiting().await;
            probe.loading.store(false, Ordering::Relaxed);
            assert!(!node.loading().await);
            node.applied(slot..slot + 1).await;
            assert_eq!(node.online().await, Some(slot));
        }
        restart(&probe, run + 1, None);
        node.deliver(5..6);
        node.enters_loading().await;
        for next in [run + 2, run + 3] {
            asked_again(&probe, 1).await;
            assert!(!node.worker.is_finished());
            restart(&probe, next, None);
        }
        let error = node.stops().await;
        assert!(error.contains("dies while it loads"), "{error}");
        server.abort();
    })
    .await
    .unwrap();
}

/// the same for a node that starts. each open meets another process, the first one too, so the
/// process that the start itself met is one of the three
#[tokio::test]
async fn a_start_counts_the_processes_that_load() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.dies_once_asked.store(true, Ordering::Relaxed);
        restart(&probe, 1, None);
        let (config, server) = start_probe(probe.clone()).await;
        let error = Node::start(&config).stops().await;
        assert!(error.contains("dies while it loads"), "{error}");
        assert!(error.contains(&run_id(3)), "{error}");
        assert_eq!(asks(&probe), 3);
        server.abort();
    })
    .await
    .unwrap();
}

/// the load of another process does not make up for a silence: the one before it died
#[tokio::test]
async fn a_load_of_another_process_leaves_the_failed_opens() {
    timeout(WAIT, async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        let (_, mut node, server) = runs(&probe, Node::start_silent).await;
        restart(&probe, 1, None);
        node.deliver(3..4);
        node.enters_loading().await;
        probe.silent.store(true, Ordering::Relaxed);
        while logs.lines("backend recovery failed").is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // the one open that meets it ends at once, and the next gets no answer
        restart(&probe, 2, None);
        let before = asks(&probe);
        probe.silent.store(false, Ordering::Relaxed);
        while asks(&probe) == before {
            tokio::task::yield_now().await;
        }
        probe.silent.store(true, Ordering::Relaxed);
        let error = node.stops().await;
        assert!(error.contains("after 3 attempts"), "{error}");
        assert_eq!(logs.lines("backend recovery failed").len(), 1);
        server.abort();
    })
    .await
    .unwrap();
}

/// a tracked EXEC ends its client when its reads cannot be registered: at the end of the process that
/// was to run it, and at once when it is delivered while the next process loads. both entries are
/// applied after the load
#[tokio::test]
async fn a_registration_that_meets_a_load_fails_before_its_end() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let acl = Arc::new(Acl::open());
        let (send, mut events) = start_store(&probe, acl.clone()).await;
        restart(&probe, 1, None);
        for (slot, registered) in [(0, 1), (1, 0)] {
            let (fake, pin) = Fake::start(&acl.subscribers).await;
            let keys = vec![Bytes::from_static(b"read-key")];
            let registration = Arc::new(pin.registration(0, keys, false));
            let mut delivery = increment(slot, slot, b"b");
            delivery.registration = Some(registration.clone());
            send.send(StoreRequest::Apply(vec![delivery])).unwrap();
            assert_eq!(read_counts(&send).await.unwrap(), LOADING);
            assert!(registration.failed(), "slot {slot}");
            assert!(pin.subscription().output.is_closed(), "slot {slot}");
            assert_eq!(fake.registration_count.load(Ordering::Relaxed), registered);
        }
        let mut event = async || next_event(&mut events).await;
        assert!(matches!(event().await, StoreEvent::Recovering));
        assert!(matches!(event().await, StoreEvent::Loading(true)));
        assert!(matches!(event().await, StoreEvent::Waiting));
        probe.loading.store(false, Ordering::Relaxed);
        assert!(matches!(event().await, StoreEvent::Loading(false)));
        for want in 0..2 {
            assert!(matches!(event().await, StoreEvent::Applied { slot, .. } if slot == want));
        }
        assert_eq!(*probe.counts.lock().unwrap(), [0, 2]);
    })
    .await
    .unwrap();
}

/// SUBSCRIBE and MONITOR take a fence. asked while the backend is away, they are refused as soon as
/// the new process says that it loads, and served after the load
#[tokio::test]
async fn fences_asked_for_during_a_restart_are_refused_when_the_load_begins() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, mut node, server) = running(&probe).await;
        go_away(server, &probe).await;
        node.deliver(3..4);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        let mut server = None;
        let back = async {
            tokio::time::sleep(TEST_TIMING.waiting_check).await;
            restart(&probe, 1, None);
            server = Some(serve_again(&config, &probe).await);
        };
        let (subscribe, monitor, ()) = tokio::join!(node.fence(true), node.fence(false), back);
        assert_eq!(subscribe.err().unwrap(), LOADING);
        assert_eq!(monitor.err().unwrap(), LOADING);
        assert!(node.loading().await);
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;

        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        node.applied(3..4).await;
        assert_eq!(node.online().await, Some(3));
        for open in [true, false] {
            assert_eq!(node.fence(open).await.unwrap().pin.is_some(), open);
        }
        node.crash().await;
        server.unwrap().abort();
    })
    .await
    .unwrap();
}

/// B8: a load ends the lease of the background reap, and no other is given before it is over, so
/// nothing scans a dataset that is still loaded or judged
#[tokio::test]
async fn a_loading_backend_leases_no_scan_connection() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, mut node, server) = running(&probe).await;
        let given = lease(&node.send, &config).await.unwrap();
        restart(&probe, 1, None);
        node.deliver(3..4);
        node.enters_loading().await;
        let late = given.read(FlaggedReader::expiring_dbs).await;
        assert_eq!(
            late.unwrap_err().to_string(),
            "the backend is being reopened"
        );
        assert!(lease(&node.send, &config).await.is_err());

        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        node.applied(3..4).await;
        assert_eq!(node.online().await, Some(3));
        assert!(lease(&node.send, &config).await.is_ok());
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// a waiting node tells that the load was cut off, and waits on
#[tokio::test]
async fn a_load_that_is_cut_off_is_shown_no_longer() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start_silent(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        restart(&probe, 1, Some("4 4"));
        assert!(node.loading().await);
        go_away(server, &probe).await;
        assert!(!node.loading().await);
        node.assert_waiting().await;
        node.crash().await;
    })
    .await
    .unwrap();
}

/// a large key can hold a loading process for longer than an open lasts. the process is alive if it
/// says again that it loads; two silent opens in a row stop the node
#[tokio::test]
async fn a_silence_during_a_load_counts_only_in_a_row() {
    timeout(WAIT, async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        let (_, mut node, server) = runs(&probe, Node::start_silent).await;
        restart(&probe, 1, None);
        node.deliver(3..4);
        node.enters_loading().await;
        for silence in 1..=3 {
            probe.silent.store(true, Ordering::Relaxed);
            while logs.lines("backend recovery failed").len() < silence {
                assert!(
                    !node.worker.is_finished(),
                    "the previous silence still counted"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            probe.silent.store(false, Ordering::Relaxed);
            asked_again(&probe, 1).await;
            node.assert_waiting().await;
        }
        probe.silent.store(true, Ordering::Relaxed);
        let error = node.stops().await;
        assert!(error.contains("after 3 attempts"), "{error}");
        server.abort();
    })
    .await
    .unwrap();
}

/// an entry that ends the process at every replay stops the node, although each
/// new process loads for a while
#[tokio::test]
async fn a_load_does_not_renew_the_budget_of_a_replay() {
    timeout(WAIT, async {
        // a fixture that does not hold a flush
        let probe = Arc::new(Probe {
            replay_faults: Some(ReplayFaults::default()),
            ..Probe::default()
        });
        let (_, node, server) = running(&probe).await;
        *probe.fatal.lock().unwrap() = Some(b"x");
        let entries = vec![increment(3, 3, b"b"), increment(4, 4, b"x")];
        node.send.send(StoreRequest::Apply(entries)).unwrap();
        let error = node.stops().await;
        assert!(error.contains("slot 4 after 3 attempts"), "{error}");
        assert_eq!(probe.run.load(Ordering::Relaxed), 4);
        server.abort();
    })
    .await
    .unwrap();
}

/// SET of a value that brings the encoded entry to this size
fn sized(slot: Slot, bytes: usize) -> Delivery {
    let mut delivery = increment(slot, slot, b"b");
    let Value::Entry(entry) = &mut delivery.value else {
        unreachable!()
    };
    entry.cmds = vec![["SET", "k", ""].map(Bytes::from).to_vec()];
    // the header of a long value is longer than that of an empty one
    while let len = encoded_len(&delivery.value)
        && len != bytes
    {
        let Value::Entry(entry) = &mut delivery.value else {
            unreachable!()
        };
        let value = entry.cmds[0][2].len() + bytes - len;
        entry.cmds[0][2] = vec![b'v'; value].into();
    }
    delivery
}

/// the entries of each batch that reached the backend
fn batches(probe: &Probe) -> Vec<usize> {
    let mut batches = Vec::new();
    for command in probe.commands.lock().unwrap().drain(..) {
        if command == "SET __vr:applied pending" {
            batches.push(0);
        } else if command == "EXEC"
            && let Some(batch) = batches.last_mut()
        {
            *batch += 1;
        }
    }
    batches
}

#[tokio::test]
async fn a_batch_ends_at_its_limit_in_bytes() {
    const HALF: usize = MAX_BATCH_BYTES / 2;
    let cases: [(&[usize], &[usize]); 5] = [
        (&[HALF, HALF - 1, 200], &[2, 1]),
        (&[HALF, HALF, 200], &[2, 1]),
        (&[HALF, HALF + 1, 200], &[1, 2]),
        (&[200, MAX_BATCH_BYTES + 1, 200, 200], &[1, 1, 2]),
        (&[MAX_BATCH_BYTES + 1, MAX_BATCH_BYTES + 1], &[1, 1]),
    ];
    for (sizes, want) in cases {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            assert_eq!(node.online().await, None);
            let end = sizes.len() as Slot;
            let entries = (0..).zip(sizes).map(|(slot, &len)| sized(slot, len));
            node.send
                .send(StoreRequest::Apply(entries.collect()))
                .unwrap();
            node.applied(0..end).await;
            assert_eq!(batches(&probe), want, "applied {sizes:?}");

            probe.replace(1, None);
            node.reopen(&probe).await;
            assert!(matches!(node.event().await, StoreEvent::Recovered));
            assert_eq!(batches(&probe), want, "replayed {sizes:?}");
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}
