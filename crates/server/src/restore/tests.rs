use super::*;
use crate::node::wal as node_wal;
use crate::status::Status;
use crate::wal::power::{Disk, stopped};

fn fixture(root: &Path, node_id: NodeId) -> Config {
    let mut config = Config::parse(&format!(
        "node_id = {node_id}\ncluster_name = \"ring\"\nclient_addr = \"127.0.0.1:9010\"\n\
         peer_addr = \"127.0.0.1:9020\"\nbackend_addr = \"127.0.0.1:9030\"\nwal_dir = \"unused\"\n\
         [[members]]\nid = 0\naddr = \"127.0.0.1:9020\"\n\
         [[members]]\nid = 1\naddr = \"127.0.0.1:9021\"\n\
         [[members]]\nid = 2\naddr = \"127.0.0.1:9022\""
    ))
    .unwrap();
    config.wal_dir = root.join("wal");
    fs::create_dir_all(config.base_dir()).unwrap();
    config
}

fn input(root: &Path) -> PathBuf {
    input_of(root, basefile::tests::meta(9))
}

fn input_of(root: &Path, meta: BaseMeta) -> PathBuf {
    let dir = BaseDir::open(root, basefile::WalState::WithLineage).unwrap();
    let meta = BaseMeta {
        profile: PROFILE.into(),
        needed_from: Some(5),
        ..meta
    };
    let mut take = dir.take().unwrap();
    take.write(&basefile::tests::rdb("backup")).unwrap();
    let table = TouchTable {
        all: 7,
        ..TouchTable::default()
    };
    let ready = take.finish(&table, &meta, |_| Ok(())).unwrap();
    let expected = basefile::Expected {
        cluster_name: meta.cluster_name,
        lineage: meta.lineage,
        levels: crate::LEVELS,
        profile: PROFILE.into(),
    };
    dir.publish(ready, &expected).unwrap().path().to_owned()
}

fn options(path: PathBuf, voters: &[NodeId]) -> Restore {
    Restore {
        config: "unused".into(),
        backup: Some(path),
        rdb: None,
        restore_id: "first".into(),
        voters: voters.to_vec(),
        level: None,
    }
}

/// a node that is the only voter of a restore at slot 9
pub(crate) fn restored(root: &Path, cluster_name: &str) -> Config {
    let source = tempfile::tempdir().unwrap();
    let input = input(source.path());
    let mut config = fixture(root, 0);
    config.cluster_name = cluster_name.into();
    let options = options(input.clone(), &[0]);
    backup(&config, &options, &input, &Failpoints::new(false)).unwrap();
    config
}

#[test]
fn the_wal_reserve_and_a_partial_take_count_once() {
    let reserve = crate::MIN_WAL_SPACE;
    let input = 1 << 30;
    assert!(room(input, input, false, 0).is_ok());
    assert!(room(input + reserve - 1, input, true, 0).is_err());
    assert!(room(input + reserve, input, true, 0).is_ok());
    assert!(room(reserve + 1, input, true, input - 1).is_ok());
    assert!(room(reserve, input, true, input - 1).is_err());
    assert!(room(u64::MAX, u64::MAX, true, 0).is_err());
}

#[test]
fn the_same_origin_does_not_authorize_another_target() {
    let root = tempfile::tempdir().unwrap();
    let c = fixture(root.path(), 0);
    let quiet = Failpoints::new(false);
    let begin = |c: &Config, mode| Target::open(c, mode, 1, &quiet, |_| Ok([7; 16]));
    drop(begin(&c, Origin::Restore).unwrap());
    let mark = c.wal_dir.join(MARK);
    let bytes = fs::read(&mark).unwrap();
    let mut other = c.clone();
    other.node_id = 1;
    assert!(begin(&other, Origin::Restore).is_err());
    assert!(begin(&c, Origin::Salvage).is_err());
    other.node_id = 0;
    other.lifecycle.base_dir = Some(root.path().join("elsewhere"));
    fs::create_dir(other.base_dir()).unwrap();
    assert!(begin(&other, Origin::Restore).is_err());
    assert_eq!(bytes, fs::read(&mark).unwrap());
    fs::write(&mark, &bytes[..7]).unwrap();
    assert!(begin(&c, Origin::Restore).is_err());
    let (ok, text) = node_wal::wal_info(&c.wal_dir);
    assert!(!ok && text.contains("never on a copy"), "{text}");
    assert!(!text.contains("a start makes a new one"));
}

#[test]
fn the_base_is_durable_before_the_first_segment() {
    for selected in [&[0][..], &[0, 1]] {
        power_loss(selected);
    }
}

fn power_loss(selected: &[NodeId]) {
    let source = tempfile::tempdir().unwrap();
    let input = input(source.path());
    let options = options(input.clone(), selected);
    let quiet = Failpoints::new(false);
    for point in [
        Failpoint::AfterRestoreWrite,
        Failpoint::AfterRestoreSync,
        Failpoint::AfterRestoreRename,
        Failpoint::AfterRestoreDirSync,
        Failpoint::AfterTakeStream,
        Failpoint::AfterTakeSync,
        Failpoint::BeforeRestoreBaseSync,
        Failpoint::AfterTakeRename,
        Failpoint::AfterSegmentCreate,
        Failpoint::AfterSegmentWrite,
        Failpoint::AfterSegmentSync,
        Failpoint::AfterSegmentRename,
        Failpoint::AfterSegmentDirSync,
        Failpoint::AfterRestoreRemove,
        Failpoint::AfterRestoreRemovalSync,
    ] {
        let root = Disk::start();
        let mut config = fixture(root.path(), 0);
        Disk::check_lock_at_stop(&config.wal_dir);
        stopped(point, 1, |points| {
            backup(&config, &options, &input, points).unwrap();
        });
        let survives = Disk::lose_power();
        config.wal_dir = survives.path().join("wal");
        let file = config.base_dir().join("00000000000000000009.vrbase");
        if matches!(
            point,
            Failpoint::AfterSegmentDirSync
                | Failpoint::AfterRestoreRemove
                | Failpoint::AfterRestoreRemovalSync
        ) {
            assert!(file.is_file());
            assert!(backup(&config, &options, &input, &quiet).is_err());
        } else {
            assert!(
                wal::segments_of(&config.wal_dir).unwrap().is_empty(),
                "{point:?}"
            );
            if pending(&config.wal_dir).unwrap() {
                let err = node_wal::open(&config, &Status::new(&config))
                    .err()
                    .unwrap();
                assert!(format!("{err:#}").contains("no lineage"), "{err:#}");
            }
            let previous = file.exists().then(|| fs::read(&file).unwrap());
            backup(&config, &options, &input, &quiet).unwrap();
            if let Some(bytes) = previous {
                assert_eq!(bytes, fs::read(&file).unwrap());
            }
        }
        let (wal, core, _) = node_wal::open(&config, &Status::new(&config)).unwrap();
        assert_eq!((core.cursor(), core.base_t_eff()), (9, Some(5000)));
        assert!(!pending(&config.wal_dir).unwrap());
        assert_eq!(core.life().lineage.is_some(), selected.len() == 1);
        assert_eq!(core.life().born, selected.len() == 1);
        drop(wal);
        let (yes, word) = node_wal::begin_again(std::slice::from_ref(&config.wal_dir));
        assert!(!yes && !word.contains("check incomplete"), "{word}");
        let (opens, report) = node_wal::wal_info(&config.wal_dir);
        assert!(
            opens && report.contains(&format!("nodes: {}", selected.len())),
            "{report}"
        );
        let base = BaseFile::open(&file).unwrap();
        assert_eq!(base.meta().needed_from, Some(5));
        assert_eq!(base.check().unwrap().all, 7);
    }
}

#[test]
fn voters_and_single_wal_identity_change_the_first_identity() {
    let source = tempfile::tempdir().unwrap();
    let input = input(source.path());
    let mut firsts = Vec::new();
    for selected in [&[0, 1][..], &[0, 2], &[0], &[0]] {
        let root = tempfile::tempdir().unwrap();
        let config = fixture(root.path(), 0);
        let options = options(input.clone(), selected);
        backup(&config, &options, &input, &Failpoints::new(false)).unwrap();
        for path in [
            config.wal_dir.join("log/lock"),
            config.wal_dir.join(wal::WAL_NAME),
            input.clone(),
        ] {
            use std::os::unix::fs::PermissionsExt;
            let mode = path.metadata().unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{path:?}");
        }
        let (_, core, _) = node_wal::open(&config, &Status::new(&config)).unwrap();
        let life = core.life();
        firsts.push(life.first.unwrap());
        assert_eq!(life.lineage.is_some(), selected.len() == 1);
        assert_eq!(life.born, selected.len() == 1);
        assert_eq!(life.joined, selected.len() == 1);
        assert_eq!(core.fence(), (selected.len() == 1).then_some(9));
        if let Some(birth) = core.birth() {
            assert_eq!(birth.uid(0), Some(life.uid));
        }
    }
    assert_ne!(firsts[0].origin, firsts[1].origin);
    assert_ne!(firsts[2].origin, firsts[3].origin);
}

/// an arbiter has no backend to fill, and its file has no place for one
#[test]
fn a_restore_leaves_out_an_arbiter() {
    let source = tempfile::tempdir().unwrap();
    let mut meta = basefile::tests::meta(9);
    meta.config.current.members[2].kind = Kind::Arbiter;
    let input = input_of(source.path(), meta);
    let quiet = Failpoints::new(false);
    let root = tempfile::tempdir().unwrap();
    let config = fixture(root.path(), 0);
    let files = |dir: &Path| fs::read_dir(dir).unwrap().count();
    let before = files(&config.wal_dir);
    let named = options(input.clone(), &[0, 1, 2]);
    let refused = backup(&config, &named, &input, &quiet).unwrap_err();
    assert!(
        refused
            .to_string()
            .starts_with("--voters: node 2 is an arbiter"),
        "{refused}"
    );
    assert_eq!(files(&config.wal_dir), before);

    let told = backup(&config, &options(input.clone(), &[]), &input, &quiet).unwrap();
    assert!(told.ends_with(PAIR), "{told}");
    let (_, core, _) = node_wal::open(&config, &Status::new(&config)).unwrap();
    let voters = core.table().0.voters().map(|voter| (voter.id, voter.kind));
    assert!(voters.eq([(0, Kind::Data), (1, Kind::Data)]));
}

#[test]
fn a_restore_onto_two_voters_alone_names_the_next_step() {
    let source = tempfile::tempdir().unwrap();
    let input = input(source.path());
    for (voters, warns) in [(&[0][..], false), (&[0, 1], true), (&[0, 1, 2], false)] {
        let root = tempfile::tempdir().unwrap();
        let config = fixture(root.path(), 0);
        let options = options(input.clone(), voters);
        let told = backup(&config, &options, &input, &Failpoints::new(false)).unwrap();
        assert_eq!(told.contains("voters: "), warns, "{told}");
        assert_eq!(told.ends_with(PAIR), warns, "{told}");
    }
}

#[test]
fn an_empty_wal_cannot_claim_the_base_of_a_finished_restore() {
    let source = tempfile::tempdir().unwrap();
    let input = input(source.path());
    let quiet = Failpoints::new(false);
    for selected in [&[0][..], &[0, 1]] {
        let root = tempfile::tempdir().unwrap();
        let mut c = fixture(root.path(), 0);
        c.lifecycle.base_dir = Some(root.path().join("base"));
        fs::create_dir(c.base_dir()).unwrap();
        fs::remove_dir(c.wal_dir.join("bases")).unwrap();
        let options = options(input.clone(), selected);
        let output = backup(&c, &options, &input, &quiet).unwrap();
        assert!(output.contains(&format!(
            "source cluster: {}",
            BaseFile::open(&input).unwrap().meta().cluster_name
        )));
        let file = c.base_dir().join("00000000000000000009.vrbase");
        let before = fs::read(&file).unwrap();
        c.wal_dir = root.path().join("empty");
        fs::create_dir(&c.wal_dir).unwrap();
        drop(wal::lock_restore(&c.wal_dir).unwrap());
        let error = backup(&c, &options, &input, &quiet).unwrap_err();
        assert!(error.to_string().contains("base_dir"), "{error:#}");
        assert!(Target::open(&c, Origin::Salvage, 1, &quiet, |_| Ok([7; 16])).is_err());
        assert_eq!(before, fs::read(file).unwrap());
        assert!(!pending(&c.wal_dir).unwrap());
    }
}

#[test]
fn salvage_checks_space_and_its_own_mark_before_the_backend() {
    let quiet = Failpoints::new(false);
    let root = Disk::start();
    let mut c = fixture(root.path(), 0);
    let parent = root.path().join("external");
    fs::create_dir(&parent).unwrap();
    fs::remove_dir(c.base_dir()).unwrap();
    c.lifecycle.base_dir = Some(parent.join("bases"));
    fs::create_dir(c.base_dir()).unwrap();
    let begin = |c: &Config, bytes, id, points: &Failpoints| {
        Target::open(c, Origin::Salvage, bytes, points, |_| Ok([id; 16]))
    };
    let error = begin(&c, u64::MAX, 7, &quiet).err().unwrap();
    assert!(error.to_string().contains("free space"));
    assert!(!pending(&c.wal_dir).unwrap());
    stopped(Failpoint::AfterRestoreDirSync, 1, |points| {
        begin(&c, 1, 7, points).unwrap();
    });
    let survives = Disk::lose_power();
    c.wal_dir = survives.path().join("wal");
    assert!(survives.path().join("external/bases").is_dir());
    // Mount the surviving external directory at the absolute path in the mark.
    fs::rename(survives.path().join("external/bases"), c.base_dir()).unwrap();
    let saved = fs::read(c.wal_dir.join(MARK)).unwrap();
    assert!(begin(&c, 1, 8, &quiet).is_err());
    let (retry, ..) = begin(&c, 1, 7, &quiet).unwrap();
    assert_eq!(retry.uid.to_be_bytes(), saved[..8]);
    let fresh = tempfile::tempdir().unwrap();
    let fresh = fixture(fresh.path(), 0);
    let (_target, ..) = begin(&fresh, 1, 7, &quiet).unwrap();
    use std::os::unix::fs::PermissionsExt;
    let mode = fresh.wal_dir.join(MARK).metadata().unwrap().permissions();
    assert_eq!(mode.mode() & 0o777, 0o600);
}

#[test]
fn restore_refuses_a_used_directory_and_an_unlisted_node() {
    let source = tempfile::tempdir().unwrap();
    let input = input(source.path());
    let options = options(input.clone(), &[0]);
    let root = tempfile::tempdir().unwrap();
    let config = fixture(root.path(), 0);
    let used = config.wal_dir.join("other");
    fs::write(&used, b"keep").unwrap();
    let points = Failpoints::new(false);
    assert!(backup(&config, &options, &input, &points).is_err());
    assert_eq!(fs::read(&used).unwrap(), b"keep");
    assert!(!config.wal_dir.join("log").exists());
    let other = tempfile::tempdir().unwrap();
    let config = fixture(other.path(), 1);
    assert!(backup(&config, &options, &input, &points).is_err());
    assert!(!config.wal_dir.join("log").exists());
}

#[test]
fn salvage_is_conservative_and_redis_11_is_not_a_backup_import() {
    let root = tempfile::tempdir().unwrap();
    let config = fixture(root.path(), 0);
    let state = ConfigState::genesis(3).restored(0, &[0, 1]).unwrap();
    let mut meta = salvage_meta(&config, state, [7; 16], 1, 11, (8, 5000)).unwrap();
    assert_eq!(meta.needed_from, Some(0));
    assert_eq!((meta.next, meta.config.current.start), (9, 9));
    let expected = basefile::Expected {
        cluster_name: config.cluster_name,
        lineage: meta.lineage,
        levels: crate::LEVELS,
        profile: PROFILE.into(),
    };
    expected.check(&meta).unwrap();
    assert!(basefile::restore_level(&meta).is_err());
    meta.origin = Origin::Take;
    assert!(expected.check(&meta).is_err());
    meta.rdb_version = RDB_VERSION;
    assert_eq!(basefile::restore_level(&meta), Ok(1));
    meta.level = 2;
    assert!(basefile::restore_level(&meta).is_err());
    meta.level = 1;
    meta.profile.push('x');
    assert!(basefile::restore_level(&meta).is_err());
}

#[test]
fn only_the_process_in_the_unfinished_record_can_be_flushed() {
    let contents = valkeyraft_backend::Contents {
        loading: false,
        primary: true,
        libraries: 0,
        databases: vec![(0, 1)],
    };
    let clear = |named| salvage_clear(named, "live", &contents, vec![]);
    assert!(matches!(clear(Some("live")), Ok(Clear::All)));
    for named in [None, Some("old")] {
        assert!(clear(named).is_err());
    }
    let empty = valkeyraft_backend::Contents {
        databases: vec![],
        ..contents
    };
    assert!(matches!(
        salvage_clear(Some("old"), "live", &empty, vec![]),
        Ok(Clear::BesideKeys)
    ));
}

#[test]
fn checks_both_raw_rdb_headers_and_the_whole_crc() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dump.rdb");
    for (header, version) in [(&b"VALKEY081"[..], 81), (REDIS_RDB_START, 11)] {
        let mut data = [header, &[0xff]].concat();
        data.extend_from_slice(&rdb_crc64(0, &data).to_le_bytes());
        fs::write(&path, &data).unwrap();
        let (_, checked, _) = check_rdb(&mut File::open(&path).unwrap()).unwrap();
        assert_eq!(checked, version);
        data[9] = 0;
        fs::write(&path, &data).unwrap();
        assert!(check_rdb(&mut File::open(&path).unwrap()).is_err());
    }
}
