//! what a failed batch counts as, and for which slot

use super::*;

/// the store is not in single-entry mode: new entries from `start` on share a batch
pub(super) async fn batches_go_on(node: &mut Node, probe: &Probe, start: usize) {
    let before = probe.completed_batches.load(Ordering::Relaxed);
    node.apply(start as Slot..start as Slot + 6).await;
    assert_eq!(probe.completed_batches.load(Ordering::Relaxed), before + 1);
}

fn faults(faults: ReplayFaults) -> Arc<Probe> {
    Arc::new(Probe {
        replay_faults: Some(faults),
        ..Probe::default()
    })
}

/// the healthy windows in between keep the store from its single-entry mode, so only the count of
/// this recovery ends the batches
#[tokio::test]
async fn a_replay_gives_up_batches_after_three_failed_windows() {
    for start in STARTS {
        const WINDOWS: usize = 8;
        timeout(WAIT, async {
            let probe = faults(ReplayFaults {
                batches: &[(b"x", 0)],
                ..ReplayFaults::default()
            });
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start_from(&config, start);
            assert_eq!(node.online().await, None);
            let end = (WINDOWS * MAX_BATCH_DELIVERIES) as Slot;
            let fails = |at: Slot| at % (2 * MAX_BATCH_DELIVERIES as Slot) == 1;
            let entries = (0..end)
                .map(|at| increment(start + at, start + at, if fails(at) { b"x" } else { b"b" }));
            node.send
                .send(StoreRequest::Apply(entries.collect()))
                .unwrap();
            node.applied(start..start + end).await;
            probe.replace(1, None);
            node.reopen(&probe).await;
            assert!(node.recovered().await.is_empty(), "no single-entry mode");
            assert_eq!(probe.flushes(), 3);
            assert_eq!(
                probe.counts.lock().unwrap().iter().sum::<usize>(),
                end as usize
            );
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// the failure that led to the recovery is the first of the three
#[tokio::test]
async fn the_first_failure_of_a_known_slot_counts() {
    for start in STARTS {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            probe.repeat_refusal.store(true, Ordering::Relaxed);
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start_from(&config, start);
            assert_eq!(node.online().await, None);
            let entries = vec![
                increment(start, start, b"b"),
                increment(start + 1, start + 1, b"a"),
            ];
            node.send.send(StoreRequest::Apply(entries)).unwrap();
            let error = node.ended().await.unwrap_err().to_string();
            let told = format!("slot {} after 3 attempts", start + 1);
            assert!(error.contains(&told), "{error}");
            let commands = probe.commands.lock().unwrap();
            assert_eq!(commands.iter().filter(|cmd| *cmd == "INCR a").count(), 3);
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// an entry that fails alone too says nothing about batches
#[tokio::test]
async fn a_slot_that_fails_by_itself_is_no_evidence_against_batches() {
    for start in STARTS {
        timeout(WAIT, async {
            // each key once in its batch and once alone, and none after the sixth flush
            let probe = faults(ReplayFaults {
                cycle: &[b"x", b"x", b"y", b"y", b"z", b"z", b"-"],
                ..ReplayFaults::default()
            });
            let (mut node, server) = start_replay_with_faults(
                &probe,
                start,
                &[[b"b", b"x"], [b"b", b"y"], [b"b", b"z"]],
            )
            .await;
            assert!(node.recovered().await.is_empty(), "no single-entry mode");
            let seen = &probe.replay_faults.as_ref().unwrap().seen;
            assert_eq!(seen.lock().unwrap().concat(), b"xxyyzz");
            assert_eq!(probe.flushes(), 6);
            batches_go_on(
                &mut node,
                &probe,
                start as usize + 2 * MAX_BATCH_DELIVERIES + 2,
            )
            .await;
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// an increment beside so many bytes that a second one does not fit into its batch, and small ones do
fn large(slot: Slot, key: &'static [u8]) -> Delivery {
    const BYTES: usize = MAX_BATCH_BYTES / 4 * 3;
    let mut large = increment(slot, slot, key);
    let Value::Entry(entry) = &mut large.value else {
        unreachable!()
    };
    entry.kind = EntryKind::Txn;
    entry
        .cmds
        .push(vec!["SET".into(), "v".into(), vec![b'v'; BYTES].into()]);
    large
}

/// an entry that the limit in bytes leaves alone in its batch, or beside a slot that runs nothing, says
/// nothing about batches when that batch fails once: neither new nor in a replay
#[tokio::test]
async fn an_entry_that_the_limit_leaves_alone_is_no_evidence_against_batches() {
    for (replayed, beside) in [(false, 0), (false, 1), (true, 1)] {
        timeout(WAIT, async {
            let probe = faults(ReplayFaults {
                cycle: &[b"x", b"y", b"z", b"-"],
                during_start: !replayed,
                ..ReplayFaults::default()
            });
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            assert_eq!(node.online().await, None);
            let mut entries = Vec::new();
            for key in [b"x", b"y", b"z"] {
                let slot = entries.len() as Slot;
                entries.push(large(slot, key));
                entries.extend((1..=beside).map(|n| Delivery {
                    value: Value::Noop,
                    reply_resp3: None,
                    ..increment(slot + n, slot, key)
                }));
            }
            let end = entries.len() as Slot;
            node.send.send(StoreRequest::Apply(entries)).unwrap();
            let mut changes = node.applied_with_recovery(0..end).await;
            if replayed {
                probe.replace(1, None);
                node.reopen(&probe).await;
            }
            changes.extend(node.recovered().await);
            assert!(changes.is_empty(), "no single-entry mode");
            let seen = &probe.replay_faults.as_ref().unwrap().seen;
            assert_eq!(seen.lock().unwrap().concat(), b"xyz", "each failed once");
            assert_eq!(probe.flushes(), 3);
            batches_go_on(&mut node, &probe, end as usize).await;
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// a replay that fails takes only the entries that the limit in bytes left in its batch one at a time
#[tokio::test]
async fn a_failed_replay_isolates_no_entry_behind_the_limit() {
    timeout(WAIT, async {
        let probe = faults(ReplayFaults {
            cycle: &[b"x", b"-"],
            ..ReplayFaults::default()
        });
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        let mut entries: Vec<_> = (0..6).map(|slot| increment(slot, slot, b"b")).collect();
        entries[0] = large(0, b"x");
        entries[2] = large(2, b"b");
        node.send.send(StoreRequest::Apply(entries)).unwrap();
        node.applied(0..6).await;
        let before = probe.completed_batches.load(Ordering::Relaxed);
        probe.replace(1, None);
        node.reopen(&probe).await;
        assert!(node.recovered().await.is_empty(), "no single-entry mode");
        assert_eq!(probe.flushes(), 1);
        let batches = probe.completed_batches.load(Ordering::Relaxed) - before;
        assert_eq!(batches, 3, "slots 0 and 1 alone, the others together");
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// a batch that lost its connection names no slot, so its first one keeps its three attempts
#[tokio::test]
async fn an_uncertain_batch_is_charged_to_no_slot() {
    for start in STARTS {
        timeout(WAIT, async {
            let probe = faults(ReplayFaults {
                cycle: &[b"x"],
                during_start: true,
                ..ReplayFaults::default()
            });
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start_from(&config, start);
            assert_eq!(node.online().await, None);
            let entries = vec![
                increment(start, start, b"x"),
                increment(start + 1, start + 1, b"b"),
            ];
            node.send.send(StoreRequest::Apply(entries)).unwrap();
            let error = node.ended().await.unwrap_err().to_string();
            let told = format!("slot {start} after 3 attempts");
            assert!(error.contains(&told), "{error}");
            let seen = &probe.replay_faults.as_ref().unwrap().seen;
            assert_eq!(
                seen.lock().unwrap().concat(),
                b"xxxx",
                "the batch and three alone"
            );
            server.abort();
        })
        .await
        .unwrap();
    }
}
