use super::*;
use crate::config::{Fsync, Peer};
use crate::node::tests::{change, entry};
use crate::wal::power::{Disk, stopped};
use valkeyraft_core::{
    config::{Birth, ConfigBase, First},
    read_group,
};
use valkeyraft_proto::{Kind, Op};

fn failure(config: &Config) -> String {
    until_free(&config.wal_dir);
    format!(
        "{:#}",
        open(config, &Status::new(config))
            .err()
            .expect("open should fail")
    )
}

pub(in crate::node::wal) fn closed_segments(c: &Config, count: u64) -> (Wal, Journal) {
    let (mut wal, _, mut journal) = open(c, &Status::new(c)).unwrap();
    let points = Failpoints::new(false);
    let mut records = vec![WalRecord::joined(0, 1)];
    let mut first = 0;
    for seq in 0..count {
        records.push(WalRecord::Decided {
            values: (seq * 3..(seq + 1) * 3).map(|s| (s, Value::Noop)).collect(),
        });
        let lineage = (seq == 0).then_some(Output::Lineage([1; 16]));
        let tail = records[first..].iter().cloned().map(Output::Persist);
        let tail: Vec<_> = lineage.into_iter().chain(tail).collect();
        journal.commit(&mut wal, c, &tail, &points).unwrap();
        first = records.len();
        let cfg = core_config(c, journal.header.uid);
        let core = Core::recover(cfg, None, records.clone());
        assert_eq!(core.cursor(), (seq + 1) * 3);
        journal
            .rotate(&mut wal, c, core.checkpoint(), &points)
            .unwrap();
    }
    (wal, journal)
}

/// `restore::tests` starts a restored one
#[test]
fn a_new_pair_does_not_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.peers.truncate(1);
    assert!(open(&c, &Status::new(&c)).is_err());
    // nothing is written, so it is as new at the next start
    for _ in 0..2 {
        assert!(failure(&c).ends_with(crate::config::PAIR));
        assert!(crate::wal::segments_of(&c.wal_dir).unwrap().is_empty());
    }
}

/// in both directions, and with the correct role the same directory starts
#[test]
fn a_file_with_another_role_than_the_table_does_not_start() {
    for arbiter in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.first_arbiter = Some(if arbiter { c.node_id } else { c.peers[0].id });
        c.arbiter = arbiter;
        drop(open(&c, &Status::new(&c)).unwrap());
        let mut wrong = c.clone();
        wrong.arbiter = !arbiter;
        let (table, file) = if arbiter {
            ("arbiter", "member")
        } else {
            ("member", "arbiter")
        };
        let named = format!(
            "role: the table of the cluster names node 0 \"{table}\", and its file says \"{file}\". Correct the file"
        );
        let read = || std::fs::read(c.wal_dir.join("log/0000000000000000.seg")).unwrap();
        let before = read();
        assert_eq!(failure(&wrong), named);
        assert_eq!(read(), before);
        drop(open(&c, &Status::new(&c)).unwrap());
    }
}

#[test]
fn missing_decisions_refuse_open_before_repairing_even_a_torn_tail() {
    for missing in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let c = config(&dir);
        drop(closed_segments(&c, missing));
        let path = |seq: u64| c.wal_dir.join(format!("log/{seq:016x}.seg"));
        for n in 0..missing {
            std::fs::remove_file(path(n)).unwrap();
        }
        let mut bytes = std::fs::read(path(missing)).unwrap();
        bytes.push(0);
        std::fs::write(path(missing), &bytes).unwrap();
        let error = failure(&c);
        assert!(
            error.contains(&format!(
                "missing slot 0 below checkpoint cursor {}",
                missing * 3
            )),
            "{error}"
        );
        assert_eq!(std::fs::read(path(missing)).unwrap(), bytes);
    }
}

#[test]
fn a_later_segment_must_repeat_the_header_of_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, core, mut journal) = open(&c, &Status::new(&c)).unwrap();
    journal.header.votes += 1;
    journal
        .rotate(&mut wal, &c, core.checkpoint(), &Failpoints::new(false))
        .unwrap();
    drop(wal);
    assert!(failure(&c).contains("segment header disagrees"));
}

#[test]
fn a_file_beside_a_log_without_lineage_prevents_the_next_open() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    drop(open(&c, &Status::new(&c)).unwrap());
    let path = c.base_dir().join("take.part");
    std::fs::write(&path, b"another node").unwrap();
    let error = failure(&c);
    assert!(error.contains("base directory"), "{error}");
    assert_eq!(std::fs::read(path).unwrap(), b"another node");
}

#[test]
fn a_base_covers_missing_decisions_and_retires_the_install() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, mut journal) = closed_segments(&c, 2);
    let points = Failpoints::new(false);
    journal.header.install = Some((6, [8; 32]));
    let base = WalRecord::Base {
        base: 6,
        t_eff: Some(0),
        config: None,
    };
    journal
        .commit(&mut wal, &c, &[Output::Persist(base)], &points)
        .unwrap();
    remove_all(&mut journal, &mut wal, &points);
    assert_eq!(journal.header.install, None);
    assert!(journal.closed.is_empty());
    drop(wal);
    until_free(&c.wal_dir);
    let (_, core, journal) = open(&c, &Status::new(&c)).unwrap();
    assert_eq!((core.base(), core.base_t_eff()), (6, Some(0)));
    assert_eq!((core.cursor(), journal.header.install), (6, None));
    let mut header = journal.header;
    header.install = Some((1, [2; 32]));
    let frames = header.encode(&c, 3, core.checkpoint()).unwrap();
    let mut decoder = Decoder::default();
    let cfg = core_config(&c, 0);
    for bytes in frames {
        if let Some(Record::SegmentEnd { configs, opens }) =
            decoder.frame(&c, &cfg, 3, &bytes).unwrap()
        {
            assert_eq!(decoder.group(configs, opens).unwrap().0.install, None);
            return;
        }
    }
    panic!("group did not end");
}

#[test]
fn incomplete_group_never_counts_as_a_torn_tail() {
    for only in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let c = config(&dir);
        let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
        let seq = u64::from(!only);
        if !only {
            journal
                .rotate(
                    &mut wal,
                    &c,
                    Core::new(core_config(&c, 0)).checkpoint(),
                    &Failpoints::new(false),
                )
                .unwrap();
        }
        drop(wal);
        let name = format!("{seq:016x}.seg");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(c.wal_dir.join("log").join(&name))
            .unwrap();
        let torn = file.metadata().unwrap().len() - 1;
        file.set_len(torn).unwrap();
        let message = failure(&c);
        assert!(
            message.contains(&name) && message.contains("incomplete checkpoint"),
            "{message}"
        );
        assert_eq!(file.metadata().unwrap().len(), torn);
    }
}

/// that of a node whose new log holds this record
fn config_of(dir: &tempfile::TempDir, record: WalRecord) -> Config {
    let c = config(dir);
    let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
    persist(&mut wal, &[Output::Persist(record)]).unwrap();
    drop(wal);
    until_free(&c.wal_dir);
    c
}

#[test]
fn the_node_serves_a_base_with_any_configuration_that_fits_it() {
    let at_one = ConfigBase {
        at: 1,
        ..ConfigBase::genesis(3)
    };
    let base = |config| WalRecord::Base {
        base: 1,
        t_eff: Some(8),
        config,
    };
    // that of an install begins a table, with a ring that is pending there
    let mut other = at_one.clone();
    (other.current.epoch, other.current.start) = (1, 1);
    let mut changing = at_one.clone();
    changing.pending = Some(ConfigState {
        epoch: 1,
        start: at_one.current.lead,
        ring: 1,
        ring_start: at_one.current.lead,
        ..ConfigState::genesis(3)
    });
    for config in [other, changing] {
        let dir = tempfile::tempdir().unwrap();
        let c = config_of(&dir, base(Some(config.clone())));
        let (_, core, _) = open(&c, &Status::new(&c)).unwrap();
        assert_eq!(core.config_at(1), config);
    }
    // the table of a cut can begin below its base, and never above
    for (at, opens) in [(0, true), (2, false)] {
        let dir = tempfile::tempdir().unwrap();
        let c = config(&dir);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let config = ConfigBase {
            at,
            ..at_one.clone()
        };
        persist(&mut wal, &[Output::Persist(base(Some(config)))]).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        match open(&c, &Status::new(&c)) {
            Ok((_, core, _)) => assert_eq!((opens, core.base()), (true, 1)),
            Err(error) => {
                let error = format!("{error:#}");
                assert!(
                    !opens && error.contains("below its configuration"),
                    "{error}"
                );
            }
        }
    }
    // the base of an install
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
    let record = Record::Core(base(Some(at_one)));
    let bytes = postcard::to_allocvec(&record).unwrap();
    wal.append_group(&[bytes]).unwrap();
    drop(wal);
    until_free(&c.wal_dir);
    let (_, core, ..) = open(&c, &Status::new(&c)).unwrap();
    assert_eq!((core.base(), core.base_t_eff()), (1, Some(8)));
    // it is no part of a group
    let cfg = core_config(&c, 0);
    let (head, table, _) = core.checkpoint();
    let parts = [
        GroupRecord::Segment(head),
        GroupRecord::Configs(table),
        GroupRecord::Open(vec![base(None)]),
        GroupRecord::SegmentEnd {
            configs: 1,
            opens: 1,
        },
    ];
    let refused = read_group(1, &cfg, parts).unwrap_err();
    assert!(refused.contains("unexpected record in Open"), "{refused}");

    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
    let mut group = Core::new(core_config(&c, 0)).checkpoint();
    group.0.base = 1;
    group.0.cursor = 1;
    group.0.base_t_eff = Some(8);
    let points = Failpoints::new(false);
    journal.rotate(&mut wal, &c, group, &points).unwrap();
    journal.cut_to(1);
    remove_all(&mut journal, &mut wal, &points);
    drop(wal);
    until_free(&c.wal_dir);
    let (_, core, ..) = open(&c, &Status::new(&c)).unwrap();
    assert_eq!((core.base(), core.base_t_eff()), (1, Some(8)));
    assert_eq!(core.cursor(), 1);
}

/// a table that names a change which the log does not have, and one that no change can give: an error for the node
/// and for `wal-info`, with the record, and never a panic. a table that its slots do give is read, see above
#[test]
fn a_table_that_the_slots_do_not_give_is_an_error() {
    let first = ConfigState::genesis(3);
    let state = |epoch: u32, start: Slot| ConfigState {
        epoch,
        start,
        ring: epoch,
        ring_start: start,
        ..first.clone()
    };
    let table = |current: &ConfigState, pending| ConfigBase {
        at: 1,
        current: current.clone(),
        pending,
    };
    // the change stands in slot 1, and the log ends before it
    let open_change = state(1, first.lead + 1);
    let not_given = "the log holds epoch 1, and its slots below 1 do not give it";
    let no_members = ConfigState {
        members: vec![],
        ..state(1, 1)
    };
    let no_window = ConfigState {
        lead: 0,
        ..state(1, 1)
    };
    let noops = |owner| WalRecord::Noops {
        owner,
        from: 1,
        to: 9,
    };
    for (table, ends, why) in [
        (table(&first, Some(open_change.clone())), true, not_given),
        (table(&first, Some(open_change.clone())), false, not_given),
        (table(&first, Some(no_window.clone())), false, not_given),
        (table(&no_window, None), false, not_given),
        (table(&state(1, 9), None), false, not_given),
        (table(&no_members, None), false, "gives its slots no owner"),
        (
            table(
                &first,
                Some(ConfigState {
                    members: vec![],
                    ..open_change.clone()
                }),
            ),
            false,
            "gives its slots no owner",
        ),
        (
            table(&first, Some(state(1, 0))),
            false,
            "configurations out of order",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let c = config(&dir);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let base = WalRecord::Base {
            base: 1,
            t_eff: Some(8),
            config: Some(table),
        };
        let records = [base, noops(0), noops(1), noops(2)].map(Output::Persist);
        let end = if ends { 1 } else { records.len() };
        persist(&mut wal, &records[..end]).unwrap();
        drop(wal);
        let error = failure(&c);
        assert!(error.contains(why), "{error}");
        let (opens, text) = wal_info(&c.wal_dir);
        assert!(!opens && text.contains(why), "{text}");
        if why.contains("do not give it") {
            let place = "segment 0000000000000000, record ";
            assert!(error.contains(place) && text.contains(place), "{error}");
        }
    }

    // the same table in the group that the log begins with
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
    let mut group = Core::new(core_config(&c, 0)).checkpoint();
    (group.0.base, group.0.cursor, group.0.base_t_eff) = (1, 1, Some(8));
    group.1.push(open_change);
    let points = Failpoints::new(false);
    journal.rotate(&mut wal, &c, group, &points).unwrap();
    journal.cut_to(1);
    remove_all(&mut journal, &mut wal, &points);
    drop(wal);
    assert!(failure(&c).contains(not_given));
    assert!(wal_info(&c.wal_dir).1.contains(not_given));
}

// exercise the file reader and structural checks without a core
pub(super) fn read_only_segment(
    c: &Config,
    expected_tail: &[WalRecord],
) -> Result<(Header, CheckpointGroup)> {
    until_free(&c.wal_dir);
    let cfg = core_config(c, 0);
    let mut decoder = Decoder::default();
    let mut group = None;
    let mut tail = Vec::new();
    Wal::open_segments(
        &c.wal_dir,
        &c.base_dir(),
        c.fsync,
        |_| {},
        |seq, bytes, _| {
            let Some(bytes) = bytes else {
                return decoder.finish(seq).map_err(io::Error::other);
            };
            if let Some(record) = decoder
                .frame(c, &cfg, seq, bytes)
                .map_err(io::Error::other)?
            {
                if matches!(record, Record::Incarnation(_) | Record::Lineage(_)) {
                    return Ok(());
                }
                if let Record::Core(r) = record {
                    tail.push(r);
                    return Ok(());
                }
                let Record::SegmentEnd { configs, opens } = record else {
                    panic!("unexpected tail")
                };
                assert!(group.is_none());
                let (header, parts) = decoder.group(configs, opens).map_err(io::Error::other)?;
                group = Some((
                    header,
                    read_group(seq, &cfg, parts).map_err(io::Error::other)?,
                ));
            }
            Ok(())
        },
    )?;
    assert_eq!(tail, expected_tail);
    group.context("missing group")
}

#[test]
fn a_large_table_and_the_ops_records_outlive_the_oldest_segment() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.peers.extend((3..7).map(|id| Peer {
        id,
        addr: format!("127.0.0.1:{}", 7100 + id),
    }));
    let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
    let cfg = core_config(&c, 0);
    let (mut head, mut table, opens) = Core::new(cfg.clone()).checkpoint();
    for member in &mut table[0].members {
        member.addr = "a".repeat(240);
    }
    for epoch in 1..=10_000 {
        let mut state = table.last().unwrap().clone();
        state.start = 10 + u64::from(epoch);
        state.epoch = epoch;
        state.members[0].addr = format!("{epoch:0240}");
        table.push(state);
    }
    assert!(postcard::experimental::serialized_size(&table).unwrap() > crate::wal::MAX_RECORD_LEN);
    head.cursor = 10_011;
    let points = Failpoints::new(false);
    journal.header.markers = vec![
        PeerRecord::RolledBack {
            peer: 1,
            why: Why::Votes { had: 4, seen: 6 },
        },
        birth(),
        said(1, 88, true),
    ];
    journal.header.votes = 4;
    journal
        .rotate(&mut wal, &c, (head.clone(), table.clone(), opens), &points)
        .unwrap();
    let base = WalRecord::Base {
        base: head.cursor,
        t_eff: Some(27),
        config: None,
    };
    journal
        .commit(&mut wal, &c, &[Output::Persist(base.clone())], &points)
        .unwrap();
    remove_all(&mut journal, &mut wal, &points);
    assert_eq!(journal.closed.len(), 0);
    drop(wal);
    let (header, (got, states, _)) = read_only_segment(&c, &[base]).unwrap();
    assert_eq!(header.markers, journal.header.markers);
    assert_eq!(header.votes, 4);
    assert_eq!(got, head);
    assert_eq!(states, table);
    // use short copies of the same table to exercise the file reader for each fault.
    for fault in 0..3 {
        let mut damaged = table[..4].to_vec();
        match fault {
            0 => {
                damaged.remove(1);
            }
            1 => damaged[1] = damaged[0].clone(),
            _ => damaged.swap(1, 2),
        }
        let root = tempfile::tempdir().unwrap();
        let mut bad = c.clone();
        bad.wal_dir = root.path().to_owned();
        let mut file = Wal::open(&bad.wal_dir, bad.fsync, |_| Ok(())).unwrap();
        let frames = header
            .encode(&bad, 0, (head.clone(), damaged, vec![]))
            .unwrap();
        file.append_group(&frames).unwrap();
        drop(file);
        let error = read_only_segment(&bad, &[]).unwrap_err();
        assert!(
            error.to_string().contains("Configs out of order"),
            "{error:#}"
        );
    }
    until_free(&c.wal_dir);
    let (_, core, _) = open(&c, &Status::new(&c)).unwrap();
    assert_eq!(core.table(), (table.last().unwrap(), None));
}

// even in never mode Base and Install must sync. remove the segment with Base and replay the next group
#[test]
fn the_time_and_install_outlive_a_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.fsync = Fsync::Never;
    let (mut wal, _, _) = open(&c, &Status::new(&c)).unwrap();
    let points = Failpoints::new(false);
    let before = wal.syncs();
    write(
        &mut wal,
        [Record::Install {
            next: 7,
            sha256: [3; 32],
        }],
    )
    .unwrap();
    assert_eq!(wal.syncs(), before + 1);
    drop(wal);
    until_free(&c.wal_dir);
    let (mut wal, _, replayed) = open(&c, &Status::new(&c)).unwrap();
    let mut journal = replayed;
    assert_eq!(journal.header.install, Some((7, [3; 32])));
    let before = wal.syncs();
    let records = [
        WalRecord::Decided {
            values: vec![(0, Value::Noop)],
        },
        WalRecord::Base {
            base: 1,
            t_eff: Some(110),
            config: None,
        },
    ];
    journal
        .commit(&mut wal, &c, &records.clone().map(Output::Persist), &points)
        .unwrap();
    assert_eq!(wal.syncs(), before + 1);
    let cfg = core_config(&c, journal.header.uid);
    let core = Core::recover(cfg.clone(), None, records);
    journal
        .rotate(&mut wal, &c, core.checkpoint(), &points)
        .unwrap();
    journal.cut_to(1);
    remove_all(&mut journal, &mut wal, &points);
    assert!(journal.closed.is_empty());
    drop(wal);
    let (header, (head, table, opens)) = read_only_segment(&c, &[]).unwrap();
    assert_eq!(header.votes, 1);
    assert_eq!(header.install, Some((7, [3; 32])));
    let recovered = Core::recover(cfg, Some((head, table)), opens);
    assert_eq!((recovered.base(), recovered.base_t_eff()), (1, Some(110)));
}

#[test]
fn ordinary_rotation_keeps_the_whole_range_of_noops() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
    let cfg = core_config(&c, journal.header.uid);
    let points = Failpoints::new(false);
    let records = [
        WalRecord::Decided {
            values: vec![(0, Value::Noop)],
        },
        WalRecord::Noops {
            owner: 1,
            from: 1,
            to: 7,
        },
    ];
    journal
        .commit(&mut wal, &c, &records.clone().map(Output::Persist), &points)
        .unwrap();
    let core = Core::recover(cfg, None, records);
    journal.bytes = SEGMENT_BYTES - 1;
    journal.after_batch(&mut wal, &c, &core, &points).unwrap();
    assert_eq!(wal.next_seq(), 1);
    journal.bytes += 1;
    journal.after_batch(&mut wal, &c, &core, &points).unwrap();
    assert_eq!(wal.next_seq(), 2);
    drop(wal);
    until_free(&c.wal_dir);
    let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
    assert_eq!(journal.closed, [Some(6)]);
    for base in [6, 7] {
        let effect = Output::Persist(WalRecord::Base {
            base,
            t_eff: Some(0),
            config: None,
        });
        journal.commit(&mut wal, &c, &[effect], &points).unwrap();
        remove_all(&mut journal, &mut wal, &points);
        assert_eq!(c.wal_dir.join(crate::wal::WAL_NAME).exists(), base == 6);
    }
}

/// what the batches after a `Base` do
fn remove_all(journal: &mut Journal, wal: &mut Wal, points: &Failpoints) {
    while journal.removes() {
        journal.remove_one(wal, points).unwrap();
    }
}

/// the log of node 0 without its actor. `records` holds everything that was ever written to it
struct Log {
    c: Config,
    wal: Wal,
    journal: Journal,
    records: Vec<WalRecord>,
}

impl Log {
    fn new(dir: &tempfile::TempDir, fsync: Fsync) -> Self {
        let mut c = config(dir);
        c.fsync = fsync;
        let (mut wal, _, mut journal) = open(&c, &Status::new(&c)).unwrap();
        let join = WalRecord::joined(0, 1);
        let output = [Output::Lineage([1; 16]), Output::Persist(join.clone())];
        let points = Failpoints::new(false);
        journal.commit(&mut wal, &c, &output, &points).unwrap();
        Self {
            c,
            wal,
            journal,
            records: vec![join],
        }
    }

    fn write_until(&mut self, records: &[WalRecord], points: &Failpoints) {
        self.records.extend_from_slice(records);
        let output: Vec<_> = records.iter().cloned().map(Output::Persist).collect();
        self.journal
            .commit(&mut self.wal, &self.c, &output, points)
            .unwrap();
        remove_all(&mut self.journal, &mut self.wal, points);
    }

    fn write(&mut self, records: &[WalRecord]) {
        self.write_until(records, &Failpoints::new(false));
    }

    /// from every record since the first one, so nothing can be missing in it
    fn whole(&self) -> Core {
        let mut cfg = core_config(&self.c, self.journal.header.uid);
        cfg.lineage = self.journal.header.lineage;
        Core::recover(cfg, None, self.records.clone())
    }

    fn rotate_until(&mut self, points: &Failpoints) {
        let group = self.whole().checkpoint();
        self.journal
            .rotate(&mut self.wal, &self.c, group, points)
            .unwrap();
    }

    fn rotate(&mut self) {
        self.rotate_until(&Failpoints::new(false));
    }

    fn len(&self, seq: u64) -> u64 {
        let path = self.c.wal_dir.join(format!("log/{seq:016x}.seg"));
        path.metadata().map_or(0, |meta| meta.len())
    }

    /// what a start of the node finds, with the check of a debug build and without it
    fn reopen(self) -> Self {
        let whole = self.whole();
        let Self {
            c,
            wal,
            journal,
            records,
        } = self;
        drop((wal, journal));
        opens_as(&c, &whole);
        until_free(&c.wal_dir);
        let (wal, _, journal) = open(&c, &Status::new(&c)).unwrap();
        Self {
            c,
            wal,
            journal,
            records,
        }
    }
}

/// what a start of the node and `wal-info` find
fn opens_as(c: &Config, whole: &Core) {
    until_free(&c.wal_dir);
    let (opens, text) = wal_info(&c.wal_dir);
    for fact in [
        format!("base: {}", whole.base()),
        format!("cursor: {}", whole.cursor()),
        "can_open: yes".into(),
    ] {
        assert!(opens && text.lines().any(|line| line == fact), "{text}");
    }
    for as_in_release in [false, true] {
        until_free(&c.wal_dir);
        AS_IN_RELEASE.set(as_in_release);
        let (_, core, ..) = open(c, &Status::new(c)).unwrap();
        assert!(core == *whole, "as in release: {as_in_release}");
    }
    AS_IN_RELEASE.set(false);
}

/// a start refuses the log, and `wal-info` says the same of the same record
fn both_refuse(c: &Config) -> String {
    let error = failure(c);
    until_free(&c.wal_dir);
    let (opens, text) = wal_info(&c.wal_dir);
    let said = text
        .lines()
        .find_map(|line| line.strip_prefix("can_open: "));
    let why = said.unwrap().strip_prefix("no, ").expect(&text);
    assert!(!opens && why.starts_with("segment "), "{text}");
    assert!(error.ends_with(why), "{error} {why}");
    error
}

fn value(slot: Slot, len: usize) -> Value {
    let mut entry = entry(slot, &["SET", "k", ""]);
    entry.ts_ms = 100 + slot;
    entry.cmds[0][2] = vec![1u8; len].into();
    Value::Entry(entry.into())
}

fn accept(slot: Slot, ballot: Ballot, value: Value) -> WalRecord {
    WalRecord::Accept {
        ballot,
        owner: (slot % 3) as NodeId,
        from: slot,
        to: slot + 1,
        values: vec![(slot, value)],
    }
}

fn noops(slots: std::ops::Range<Slot>) -> WalRecord {
    WalRecord::Decided {
        values: slots.map(|s| (s, Value::Noop)).collect(),
    }
}

fn base(base: Slot) -> WalRecord {
    WalRecord::Base {
        base,
        t_eff: Some(0),
        config: None,
    }
}

/// the group before the cut of the then oldest segment names slot 3, and only the `Base` two segments later
/// covers it. slot 1 was decided above the cursor in the segment that is gone, so the cursors of the later
/// groups are not what the rest of the log gives either
#[test]
fn a_stop_between_two_removals_leaves_a_log_that_opens() {
    for fsync in [Fsync::Never, Fsync::Always] {
        let root = Disk::start();
        let mut log = Log::new(&root, fsync);
        log.write(&[accept(3, Ballot::implicit(0), value(3, 9)), noops(1..2)]);
        log.rotate();
        log.write(&[noops(0..1), noops(2..3)]);
        log.rotate();
        let decided = WalRecord::Decided {
            values: vec![(3, value(3, 9)), (4, Value::Noop)],
        };
        log.write(&[decided]);
        assert_eq!(log.whole().cursor(), 5);
        assert_eq!(log.journal.closed, [Some(3), Some(3)]);
        let before = log.len(2);
        stopped(Failpoint::AfterRemovalDirSync, 1, |points| {
            log.write_until(&[base(5)], points)
        });
        assert_eq!([0, 1].map(|seq| log.len(seq) > 0), [false, true]);
        let whole = log.whole();
        let mut c = log.c.clone();
        drop(log);
        opens_as(&c, &whole);
        let lost = Disk::lose_power();
        c.wal_dir = lost.path().to_owned();
        opens_as(&c, &whole);

        until_free(&c.wal_dir);
        let last = c.wal_dir.join("log/0000000000000002.seg");
        let file = std::fs::OpenOptions::new().write(true).open(last).unwrap();
        file.set_len(before).unwrap();
        for as_in_release in [false, true] {
            AS_IN_RELEASE.set(as_in_release);
            let error = both_refuse(&c);
            assert!(
                error.contains("segment 0000000000000001, record ")
                    && error.contains("the group names an accept of slot 3 "),
                "{error}"
            );
        }
        AS_IN_RELEASE.set(false);
    }
}

#[test]
fn a_chain_of_names_holds_its_segments_until_the_base_is_above_the_slot() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = Log::new(&dir, Fsync::Always);
    let [b1, b2] = [1, 2].map(|round| Ballot { round, node: 1 });
    log.write(&[accept(3, Ballot::implicit(0), value(3, 9)), noops(0..3)]);
    log.rotate();
    log.write(&[accept(3, b1, value(3, 9))]);
    log.rotate();
    let promise = WalRecord::Promise {
        ballot: b2,
        owner: 0,
        from: 3,
        to: 4,
    };
    log.write(&[promise]);
    log.rotate();
    log = log.reopen();
    assert_eq!(log.journal.closed, [Some(3); 3]);
    log.write(&[base(3)]);
    log = log.reopen();
    assert_eq!(log.journal.closed.len(), 3);
    log.write(&[noops(4..5)]);
    let decided = WalRecord::Decided {
        values: vec![(3, value(3, 9))],
    };
    log.write(&[decided, base(4)]);
    assert!(log.journal.closed.is_empty());
    assert_eq!([2, 3].map(|seq| log.len(seq) > 0), [false, true]);
    log.reopen();
}

/// the value stays where it is, and no group has a copy of it
#[test]
fn a_value_that_stays_open_holds_the_segments_and_no_group_grows() {
    const LEN: usize = 1 << 20;
    let dir = tempfile::tempdir().unwrap();
    let mut log = Log::new(&dir, Fsync::Always);
    let on_disk = |log: &Log| (0..log.wal.next_seq()).map(|seq| log.len(seq)).sum::<u64>();
    let empty = log.len(0);
    log.write(&[noops(0..3), accept(3, Ballot::implicit(0), value(3, LEN))]);
    for round in 1..5 {
        log.rotate();
        assert!(log.len(round) < empty + 100, "{}", log.len(round));
        log.write(&[noops(3 + round..4 + round), base(round.min(3))]);
        log = log.reopen();
        assert!(log.len(0) > LEN as u64);
        assert_eq!(log.wal.bytes(), on_disk(&log));
    }
    let decided = WalRecord::Decided {
        values: vec![(3, value(3, LEN))],
    };
    log.write(&[decided, base(8)]);
    assert_eq!((log.len(0), log.len(3)), (0, 0));
    assert_eq!(log.wal.bytes(), on_disk(&log));
    log.reopen();
}

/// the `Base` of an install covers an open slot that no segment decides
#[test]
fn an_install_past_an_open_slot_writes_its_base_before_a_removal() {
    use Failpoint::*;
    for fsync in [Fsync::Never, Fsync::Always] {
        for point in [AfterBaseSync, AfterSegmentRemove, AfterRemovalDirSync] {
            let root = Disk::start();
            let mut log = Log::new(&root, fsync);
            log.write(&[accept(3, Ballot::implicit(0), value(3, 9))]);
            log.rotate();
            let mut core = log.whole();
            core.drain();
            let at = ConfigBase {
                at: 10,
                ..ConfigBase::genesis(3)
            };
            core.install(1, at, Some(200));
            let records: Vec<_> = core
                .drain()
                .into_iter()
                .filter_map(|output| match output {
                    Output::Persist(record) => Some(record),
                    _ => None,
                })
                .collect();
            assert!(matches!(records[0], WalRecord::Base { base: 10, .. }));
            stopped(point, 1, |points| log.write_until(&records[..1], points));
            assert_eq!(log.len(0) > 0, point == AfterBaseSync);
            let whole = log.whole();
            let mut c = log.c.clone();
            drop(log);
            opens_as(&c, &whole);
            let lost = Disk::lose_power();
            c.wal_dir = lost.path().to_owned();
            opens_as(&c, &whole);
        }
    }
}

/// what a name stands for is on the disk before the name is, whatever `fsync` is
#[test]
fn a_loss_of_power_in_a_rotation_leaves_every_named_vote() {
    use Failpoint::*;
    for fsync in [Fsync::Never, Fsync::Always] {
        for point in [
            AfterActiveSync,
            AfterSegmentWrite,
            AfterSegmentSync,
            AfterSegmentRename,
            AfterSegmentDirSync,
        ] {
            let root = Disk::start();
            let mut log = Log::new(&root, fsync);
            log.write(&[noops(0..1), accept(3, Ballot::implicit(0), value(3, 9))]);
            // the next one after a restart, which forgets what was not synced
            log = log.reopen();
            log.write(&[accept(1, Ballot::implicit(1), value(1, 9))]);
            stopped(point, 1, |points| log.rotate_until(points));
            let whole = log.whole();
            let mut c = log.c.clone();
            drop(log);
            let lost = Disk::lose_power();
            c.wal_dir = lost.path().to_owned();
            let second = c.wal_dir.join("log/0000000000000001.seg").exists();
            assert_eq!(second, point == AfterSegmentDirSync);
            opens_as(&c, &whole);
        }
    }
}

#[test]
fn a_group_that_is_not_what_the_log_gives_is_refused() {
    let named = |ballot| WalRecord::Named {
        slot: 3,
        ballot,
        own: false,
    };
    let other = named(Ballot { round: 7, node: 1 });
    for (open, name_error) in [(Some(other), true), (None, false)] {
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::new(&dir, Fsync::Always);
        log.write(&[
            accept(3, Ballot { round: 1, node: 1 }, value(3, 9)),
            noops(1..2),
        ]);
        let mut group = log.whole().checkpoint();
        assert_eq!(group.2.pop(), Some(named(Ballot { round: 1, node: 1 })));
        group.2.extend(open);
        let points = Failpoints::new(false);
        log.journal
            .rotate(&mut log.wal, &log.c, group, &points)
            .unwrap();
        // no segment is gone, so this base excuses nothing
        log.write(&[noops(0..1), base(1)]);
        let c = log.c.clone();
        drop(log);
        if name_error || cfg!(debug_assertions) {
            let error = both_refuse(&c);
            assert!(
                error.contains("segment 0000000000000001, record "),
                "{error}"
            );
            assert_eq!(error.contains("of slot 3 "), name_error, "{error}");
        }
        // it always compares
        until_free(&c.wal_dir);
        assert!(!wal_info(&c.wal_dir).0);
        AS_IN_RELEASE.set(true);
        until_free(&c.wal_dir);
        assert_eq!(open_fails(&c), name_error);
        AS_IN_RELEASE.set(false);
    }
}

/// only the owner's ballot can identify its vote in round 0. the same log with that ballot opens
#[test]
fn a_vote_of_round_0_with_the_ballot_of_another_node_is_refused() {
    let higher = Ballot { round: 1, node: 1 };
    let promise = |ballot| WalRecord::Promise {
        ballot,
        owner: 0,
        from: 3,
        to: 4,
    };
    let above = [
        promise(higher),
        accept(3, higher, value(3, 9)),
        promise(Ballot { round: 2, node: 2 }),
    ];
    for (above, rotates) in [(&above[..0], false), (&above[..0], true), (&above, true)] {
        for source in 0..3 {
            let dir = tempfile::tempdir().unwrap();
            let mut log = Log::new(&dir, Fsync::Always);
            log.write(&[accept(3, Ballot::implicit(source), value(3, 9))]);
            log.write(above);
            // the group is that of the sound log
            log.records[1] = accept(3, Ballot::implicit(0), value(3, 9));
            if rotates {
                log.rotate();
            }
            let whole = log.whole();
            let c = log.c.clone();
            drop(log);
            if source == 0 {
                opens_as(&c, &whole);
                continue;
            }
            for as_in_release in [false, true] {
                AS_IN_RELEASE.set(as_in_release);
                let error = both_refuse(&c);
                // the first group of five records, the join and its lineage stand before it
                let at = "segment 0000000000000000, record 8 at byte ";
                let why = format!(": a vote from slot 3 on has ballot 0.{source}");
                assert!(error.contains(at) && error.contains(&why), "{error}");
            }
            AS_IN_RELEASE.set(false);
        }
    }
}

fn open_fails(c: &Config) -> bool {
    open(c, &Status::new(c)).is_err()
}

#[test]
fn a_rotation_does_not_wait_for_large_open_accepts() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = Log::new(&dir, Fsync::Always);
    let max = crate::node::MAX_ENTRY_LEN - 1024;
    let open = [0, 3, 6].map(|slot| accept(slot, Ballot::implicit(0), value(slot, max)));
    log.write(&open);
    let core = log.whole();
    let points = Failpoints::new(false);
    for (bytes, next) in [(SEGMENT_BYTES - 1, 1), (SEGMENT_BYTES, 2)] {
        log.journal.bytes = bytes;
        log.journal
            .after_batch(&mut log.wal, &log.c, &core, &points)
            .unwrap();
        assert_eq!(log.wal.next_seq(), next);
    }
    assert_eq!(log.journal.bytes, 0);
    assert!(log.len(1) < 1024);
    let log = log.reopen();
    let header = &log.journal.header;
    assert_eq!((header.last_issued, header.votes), (106, 4));
}

pub(in crate::node::wal) fn said(peer: NodeId, uid: u64, born: bool) -> PeerRecord {
    PeerRecord::Said { peer, uid, born }
}

/// the birth list of three voters, of which the third one has uid 0xab
pub(in crate::node::wal) fn birth() -> PeerRecord {
    PeerRecord::Birth(Birth {
        first: First::of(&ConfigState::genesis(3), None),
        uids: vec![(0, 5), (1, 7), (2, 0xab)],
    })
}

/// a12: the birth list and the word of a peer are synced whatever `fsync` is, count as no vote, and outlive a
/// restart, a rotation and the join
#[test]
fn the_records_of_a_join_outlive_a_restart_and_a_rotation() {
    for fsync in [Fsync::Always, Fsync::Never] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.fsync = fsync;
        let points = Failpoints::new(false);
        let (mut wal, core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        assert_eq!(core.birth(), None);
        // not in the order of the peers, and the present record of a peer takes the place of the last
        for record in [
            birth(),
            said(2, 0xab, false),
            said(1, 7, true),
            said(2, 0xab, true),
        ] {
            let syncs = wal.syncs();
            let votes = journal
                .commit(&mut wal, &c, &[Output::Remember(record)], &points)
                .unwrap();
            assert_eq!((votes, wal.syncs()), (0, syncs + 1));
        }
        let group = core.checkpoint();
        let mut joined = false;
        // the first restart reads the tail, the second one the header of the next segment
        for step in 0..3 {
            if step == 1 {
                journal
                    .rotate(&mut wal, &c, group.clone(), &points)
                    .unwrap();
            }
            if step == 2 {
                let join = Output::Persist(WalRecord::joined(0, 0));
                let output = [Output::Lineage([1; 16]), join];
                journal.commit(&mut wal, &c, &output, &points).unwrap();
                joined = true;
            }
            drop(wal);
            until_free(&c.wal_dir);
            let core;
            (wal, core, journal) = open(&c, &Status::new(&c)).unwrap();
            assert_eq!((core.said(1), core.said(2)), (Some(true), Some(true)));
            assert_eq!(core.named_uid(2), Some(0xab));
            assert_eq!(core.fence().is_some(), joined);
            let marks = &journal.header.markers;
            assert_eq!(marks.len(), 3, "{marks:?}");
            assert_eq!(journal.header.votes, u64::from(joined));
        }
    }
}

/// a cut removes the segment in which the node joined, and each record of that life stands in the next group
#[test]
fn the_records_of_a_life_outlive_the_segment_that_a_cut_removes() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = Log::new(&dir, Fsync::Never);
    let words = [birth(), said(1, 7, true), said(2, 0xab, true)];
    let output = words.clone().map(Output::Remember);
    let points = Failpoints::new(false);
    log.journal
        .commit(&mut log.wal, &log.c, &output, &points)
        .unwrap();
    log.write(&[WalRecord::Born, noops(0..10)]);
    log.rotate();
    log.write(&[base(10)]);
    assert!(log.len(0) == 0 && log.len(1) > 0);
    let Log { c, wal, .. } = log;
    drop(wal);
    until_free(&c.wal_dir);
    let (_, core, journal) = open(&c, &Status::new(&c)).unwrap();
    assert_eq!(journal.header.markers, words);
    assert!(journal.joined && journal.born && core.birth().is_some());
    assert_eq!((core.said(1), core.said(2)), (Some(true), Some(true)));
    let (head, _, open) = core.checkpoint();
    assert_eq!((head.base, head.born), (10, true));
    assert_eq!(open, [WalRecord::joined(0, 1)]);
}

/// C5, C8: a log whose members have changed goes through a rotation, a cut and one more rotation, and each start finds
/// the table of its slots, although the file still has the first list
#[test]
fn a_log_with_a_changed_table_outlives_a_rotation_and_a_cut() {
    let dir = tempfile::tempdir().unwrap();
    let mut log = Log::new(&dir, Fsync::Never);
    let addr = "127.0.0.1:1".to_owned();
    let add = Op::Add {
        id: 300,
        addr: addr.clone(),
        kind: Kind::Data,
    };
    let changes = [
        (1, Op::SetAddr { id: 1, addr }),
        (3, add),
        (5, Op::Remove { id: 2 }),
    ];
    let mut values: Vec<_> = (0..10).map(|slot| (slot, value(slot, 9))).collect();
    for (expects, (slot, op)) in (0..).zip(changes) {
        values[slot].1 = change(expects, op);
    }
    log.write(&[WalRecord::Decided { values }]);
    let states = log.whole().drain().into_iter().filter_map(|o| match o {
        Output::Persist(state @ WalRecord::Epoch(_)) => Some(state),
        _ => None,
    });
    log.write(&states.collect::<Vec<_>>());
    let mut log = log.reopen();
    log.rotate();
    let mut log = log.reopen();
    log.write(&[base(10)]);
    assert_eq!(log.len(0), 0);
    let mut log = log.reopen();
    log.rotate();
    let log = log.reopen();
    let core = log.whole();
    let (now, next) = core.table();
    assert_eq!((now.epoch, next.map(|next| next.epoch)), (2, Some(3)));
    assert_eq!(now.members.last().unwrap().id, 300);
}

/// a state in the log that its slots contradict, one that skips an epoch, and one without an owner: an error with the
/// record, and no panic
#[test]
fn a_state_that_the_log_contradicts_is_an_error() {
    let first = ConfigState::genesis(3);
    let set = |addr: &str| {
        let addr = addr.to_owned();
        change(0, Op::SetAddr { id: 1, addr })
    };
    let Value::Config(other) = set("127.0.0.1:2") else {
        unreachable!()
    };
    let other = first.change(1, &other).unwrap();
    let skips = ConfigState {
        epoch: 2,
        ..other.clone()
    };
    let nobody = ConfigState {
        members: vec![],
        ..other.clone()
    };
    for (state, why) in [
        (
            other,
            "the log holds epoch 1, and its slots below 2 do not give it",
        ),
        (
            skips,
            "the log holds epoch 2 from slot 2 after epoch 0 from slot 0",
        ),
        (nobody, "gives its slots no owner"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::new(&dir, Fsync::Never);
        let values = vec![(0, value(0, 9)), (1, set("127.0.0.1:1")), (2, value(2, 9))];
        let records = [WalRecord::Decided { values }, WalRecord::Epoch(state)];
        let output = records.map(Output::Persist);
        log.journal
            .commit(&mut log.wal, &log.c, &output, &Failpoints::new(false))
            .unwrap();
        let Log { c, wal, .. } = log;
        drop(wal);
        let error = failure(&c);
        assert!(error.contains(why), "{error}");
        until_free(&c.wal_dir);
        let (opens, text) = wal_info(&c.wal_dir);
        assert!(!opens && text.contains(why), "{text}");
    }
}
