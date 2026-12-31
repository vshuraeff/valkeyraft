use valkeyraft_backend::ReapMode::{Always, Audit, Needed};

use super::*;

#[tokio::test]
async fn each_reopen_uses_the_configured_reap_mode() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("0 0");
    let (mut config, server) = start_probe(probe.clone()).await;
    let core = five();
    identity::record(&config.wal_dir, &run_id(0)).unwrap();
    let path = config.wal_dir.join("backend.run_id");
    let inode = |file: &std::fs::File| file.metadata().unwrap().ino();
    let open = || std::fs::File::open(&path).unwrap();
    for (offset, (mode, counts, needed_from)) in [
        (Always, (2, 0, 0), None),
        (Needed, (1, 1, 0), Some(2)),
        (Audit, (1, 0, 1), Some(2)),
        (Always, (2, 0, 0), Some(2)),
    ]
    .into_iter()
    .enumerate()
    {
        let slot = offset as Slot + 1;
        config.apply_reaps = mode;
        // it stays open: ext4 gives the number of a file that is gone to the next one
        let previous = open();
        let (local, status) = opened(&config, &probe, false, &core).await;
        let Local::Online(backend) = local.unwrap() else {
            panic!("{mode:?}: did not resume");
        };
        let mut applier = backend.applier;
        assert_eq!(applier.marker(), Some((slot - 1, slot - 1)));
        assert_eq!(
            inode(&open()) != inode(&previous),
            mode == Needed,
            "{mode:?}"
        );
        assert_eq!(
            Record::load(&config.wal_dir).unwrap(),
            Some(Record {
                needed_from,
                ..record(0, false)
            }),
            "{mode:?}"
        );

        let mut write = increment(slot, slot, b"b");
        let Value::Entry(entry) = &mut write.value else {
            unreachable!();
        };
        entry.keys.push(Bytes::from_static(b"b"));
        let item = ApplyItem {
            slot,
            value: &write.value,
            reply_resp3: write.reply_resp3,
            watch_aborted: false,
            mark: None,
        };
        timeout(WAIT, applier.apply_batch(&[item]))
            .await
            .unwrap()
            .unwrap();
        let reaps = applier.reap_counts();
        assert_eq!(
            (reaps.run, reaps.left_out, reaps.audited),
            counts,
            "{mode:?}"
        );
        assert_eq!(reaps.findings, 0, "{mode:?}");
        let json: serde_json::Value = serde_json::from_str(&status.json()).unwrap();
        assert_eq!(json["apply_reaps"], mode.as_str());
        assert_eq!(json["apply_reaps_run_total"], counts.0 + counts.2);
        assert_eq!(json["apply_reaps_left_out_total"], counts.1);
        assert_eq!(applier.marker(), Some((slot, slot)));
    }
    assert_eq!(probe.flushes(), 0);
    server.abort();
}

#[tokio::test]
async fn a_needed_resume_syncs_even_the_record_left_by_a_failed_sync() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("1 1");
    *probe.counts.lock().unwrap() = [0, 2];
    let (mut config, server) = start_probe(probe.clone()).await;
    config.apply_reaps = Needed;
    config.fsync = Fsync::Never;
    let core = five();
    let points = Arc::new(Failpoints::new(false));
    let start = || Node::start_at(&config, points.clone(), core.clone(), OPEN_TIMING);
    record(0, false).write(&config.wal_dir).unwrap();
    let saved = Record {
        needed_from: Some(2),
        ..record(0, false)
    };
    // the first failure leaves the new record visible. the next open must sync the equal record too.
    for attempt in 1..=2 {
        identity::tests::fail_after_rename(&config.wal_dir, "needed_from 2\n");
        let mut node = start();
        let ended = async {
            tokio::select! {
                biased;
                ended = &mut node.worker => ended.unwrap().unwrap_err(),
                event = node.events.recv() => {
                    panic!("open {attempt} left the store running: {}", event.is_some())
                }
            }
        };
        let error = timeout(WAIT, ended).await.unwrap();
        assert!(
            format!("{error:#}").contains("scripted: the directory is not synced"),
            "open {attempt}: {error:#}"
        );
        assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(saved.clone()));
        let changes = probe.changes();
        assert!(
            changes
                .iter()
                .all(|command| RESTORE.contains(&command.as_str())),
            "open {attempt}: {changes:?}"
        );
        assert_eq!(probe.has_marker().as_deref(), Some("1 1"));
        assert_eq!(*probe.counts.lock().unwrap(), [0, 2]);
    }

    let mut node = start();
    node.built(0..5).await;
    assert_eq!(probe.has_marker().as_deref(), Some("4 4"));
    assert_eq!(*probe.counts.lock().unwrap(), [0, 5]);
    assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(saved));
    node.crash().await;
    server.abort();
}

#[tokio::test]
async fn a_needed_build_from_slot_zero_records_zero_before_and_after_loading() {
    let probe = Arc::new(Probe::default());
    let (mut config, server) = start_probe(probe.clone()).await;
    config.apply_reaps = Needed;
    let core = five();

    identity::tests::fail_after_rename(&config.wal_dir, "rebuild true\n");
    let (local, _) = opened(&config, &probe, false, &core).await;
    let error = local.err().unwrap();
    assert!(
        error
            .to_string()
            .contains("scripted: the directory is not synced"),
        "{error}"
    );
    let begun = Record {
        needed_from: Some(0),
        ..record(0, true)
    };
    assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(begun.clone()));
    assert!(probe.changes().is_empty());

    let (local, _) = opened(&config, &probe, false, &core).await;
    assert!(matches!(local, Ok(Local::Online(_))));
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(Record {
            rebuild: false,
            ..begun
        })
    );
    server.abort();
}

async fn take_at(node: &mut Node, core: &Core, config: &Config, next: Slot) -> Option<Slot> {
    let (reply, mut answer) = oneshot::channel();
    node.send
        .send(StoreRequest::Take(TakeTo::Keep, reply))
        .unwrap();
    let done = tokio::select! {
        done = timeout(WAIT, node.sync_request()) => done.unwrap(),
        early = &mut answer => panic!("take at {next} ended before sync: {early:?}"),
    };
    done.send(()).unwrap();
    let answer = timeout(WAIT, answer).await.unwrap().unwrap();
    assert_eq!(answer.as_ref(), format!(":{next}\r\n").as_bytes());
    let (dir, lineage) = core.look(&[]).bases.unwrap();
    let config = expected(config, lineage);
    let candidate = dir
        .candidates(&config)
        .unwrap()
        .into_iter()
        .find(|file| file.meta().next == next)
        .unwrap();
    let saved = dir.verify(candidate, &config).unwrap();
    saved.file().meta().needed_from
}

#[tokio::test]
async fn a_needed_build_from_a_file_records_its_first_possible_omission() {
    for (inherited, needed_from) in [(None, 3), (Some(1), 1)] {
        let probe = Arc::new(Probe::default());
        let (mut config, server) = start_probe(probe.clone()).await;
        config.apply_reaps = Needed;
        files::TestFile {
            needed_from: inherited,
            ..files::TestFile::counted(3, (2, 2), 3)
        }
        .publish(&config);
        let core = five();
        let points = Arc::new(Failpoints::new(false));
        let mut node = Node::start_at(&config, points, core.clone(), OPEN_TIMING);
        node.built(3..5).await;
        assert_eq!(*probe.counts.lock().unwrap(), [0, 5]);
        let needed_from = Some(needed_from);
        assert_eq!(
            Record::load(&config.wal_dir).unwrap(),
            Some(Record {
                needed_from,
                lineage: Some(files::LINEAGE),
                ..record(0, false)
            })
        );
        assert_eq!(take_at(&mut node, &core, &config, 5).await, needed_from);
        node.crash().await;
        server.abort();
    }
}

#[tokio::test]
async fn a_needed_take_records_only_omissions_below_its_next_slot() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("1 1");
    let (mut config, server) = start_probe(probe.clone()).await;
    config.apply_reaps = Needed;
    record(0, false).write(&config.wal_dir).unwrap();
    identity::prove_feed(&config).unwrap();
    std::fs::create_dir(config.base_dir()).unwrap();
    let core = log_of(0, (0..2).map(|slot| increment(slot, slot, b"b")));
    let points = Arc::new(Failpoints::new(false));
    let mut node = Node::start_at(&config, points, core.clone(), OPEN_TIMING);
    node.built(0..2).await;

    assert_eq!(take_at(&mut node, &core, &config, 2).await, None);
    assert_eq!(
        Record::load(&config.wal_dir).unwrap().unwrap().needed_from,
        Some(2)
    );
    node.apply(2..3).await;
    assert_eq!(take_at(&mut node, &core, &config, 3).await, Some(2));

    // so does the file of an operator, and a build from what a cut has left
    assert_eq!(core.look(&[]).base, 2);
    let dir = config.wal_dir.join("backups");
    std::fs::create_dir(&dir).unwrap();
    let to = to_backup(&dir, "a");
    let (reply, answer) = oneshot::channel();
    node.send.send(StoreRequest::Take(to, reply)).unwrap();
    let synced = timeout(WAIT, node.sync_request()).await.unwrap();
    synced.send(()).unwrap();
    let answer = timeout(WAIT, answer).await.unwrap().unwrap();
    assert!(answer.windows(10).any(|part| part == b"\r\nslot:3\r\n"));
    let file = crate::basefile::BaseFile::open(&dir.join("test-3-a.vrbackup")).unwrap();
    assert_eq!(file.meta().needed_from, Some(2));
    probe.replace(1, None);
    node.reopen(&probe).await;
    node.recovered().await;
    let built = Record::load(&config.wal_dir).unwrap().unwrap();
    assert_eq!((built.run_id, built.needed_from), (run_id(1), Some(2)));
    node.crash().await;
    server.abort();
}
