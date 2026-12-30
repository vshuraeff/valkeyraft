//! a file sync persists an inode's bytes. a directory sync persists its mapping of names to
//! inodes. restoring only these snapshots discards unsynced writes, creates, renames and unlinks.

use super::*;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::OsString;
use std::num::NonZeroU64;
use std::os::unix::fs::MetadataExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use tempfile::TempDir;

pub(crate) struct Disk {
    root: PathBuf,
    names: HashMap<PathBuf, Vec<(OsString, u64, bool)>>,
    data: HashMap<u64, Vec<u8>>,
    check_lock: Option<PathBuf>,
}

thread_local! { static DISK: RefCell<Option<Disk>> = const { RefCell::new(None) }; }

pub(crate) fn stopping() -> bool {
    DISK.with_borrow(|disk| {
        if let Some(dir) = disk.as_ref().and_then(|d| d.check_lock.as_ref()) {
            assert_eq!(held(dir).unwrap(), Some(true), "publication lost the lock");
        }
        disk.is_some()
    })
}

pub(crate) fn synced_dir(path: &Path) {
    DISK.with_borrow_mut(|disk| {
        let Some(disk) = disk else { return };
        let path = path.canonicalize().unwrap();
        let Ok(relative) = path.strip_prefix(&disk.root) else {
            return;
        };
        let entries = fs::read_dir(path.as_path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                (entry.file_name(), meta.ino(), meta.is_dir())
            })
            .collect();
        disk.names.insert(relative.to_owned(), entries);
    });
}

pub(crate) fn synced_file(file: &File) {
    DISK.with_borrow_mut(|disk| {
        let Some(disk) = disk else { return };
        let meta = file.metadata().unwrap();
        let mut data = vec![0; meta.len() as usize];
        file.read_exact_at(&mut data, 0).unwrap();
        disk.data.insert(meta.ino(), data);
    });
}

impl Disk {
    pub(crate) fn check_lock_at_stop(dir: &Path) {
        DISK.with_borrow_mut(|disk| disk.as_mut().unwrap().check_lock = Some(dir.to_owned()));
    }

    pub(crate) fn start() -> TempDir {
        let dir = tempfile::tempdir().unwrap();
        DISK.replace(Some(Self {
            root: dir.path().canonicalize().unwrap(),
            names: HashMap::new(),
            data: HashMap::new(),
            check_lock: None,
        }));
        dir
    }

    fn restore(&self, root: &Path, relative: &Path) {
        if let Some(entries) = self.names.get(relative) {
            for (name, inode, dir) in entries {
                let child = relative.join(name);
                if *dir {
                    fs::create_dir(root.join(&child)).unwrap();
                    self.restore(root, &child);
                } else {
                    let data = self.data.get(inode).map_or(&[][..], Vec::as_slice);
                    fs::write(root.join(child), data).unwrap();
                }
            }
        }
    }

    pub(crate) fn lose_power() -> TempDir {
        let disk = DISK.take().unwrap();
        let root = tempfile::tempdir().unwrap();
        disk.restore(root.path(), Path::new(""));
        root
    }
}

fn open(root: &Path, mode: Fsync) -> (Wal, Vec<(u64, u8)>) {
    let mut records = vec![];
    let wal = Wal::open_segments(
        &root.join("wal"),
        &root.join("base"),
        mode,
        |_| {},
        |seq, frame, _| {
            if let Some(frame) = frame {
                assert_eq!(frame.len(), 1);
                records.push((seq, frame[0]));
            }
            Ok(())
        },
    )
    .unwrap();
    (wal, records)
}

pub(crate) fn stopped(point: Failpoint, count: u64, operation: impl FnOnce(&Failpoints)) {
    let points = Failpoints::new(true);
    points
        .configure(point.as_str(), NonZeroU64::new(count))
        .unwrap();
    let stop = catch_unwind(AssertUnwindSafe(|| operation(&points))).unwrap_err();
    assert_eq!(stop.downcast_ref::<Failpoint>(), Some(&point));
}

#[test]
fn first_segment_in_never_mode_has_durable_wal_log_and_base_names() {
    let root = Disk::start();
    let (mut wal, _) = open(root.path(), Fsync::Never);
    wal.rotate(&[vec![0]], &Failpoints::new(false)).unwrap();
    drop(wal);
    let restored = Disk::lose_power();
    for name in ["wal", "wal/log", "base"] {
        assert!(restored.path().join(name).is_dir(), "{name}");
    }
    assert_eq!(open(restored.path(), Fsync::Never).1, [(0, 0)]);
}

#[test]
fn loss_at_each_rotation_step_keeps_the_synced_prefix_and_only_durable_names() {
    use Failpoint::*;
    for mode in [Fsync::Never, Fsync::Always] {
        for point in [
            AfterActiveSync,
            AfterSegmentCreate,
            AfterSegmentWrite,
            AfterSegmentSync,
            AfterSegmentRename,
            AfterSegmentDirSync,
        ] {
            let root = Disk::start();
            let (mut wal, _) = open(root.path(), mode);
            wal.rotate(&[vec![0]], &Failpoints::new(false)).unwrap();
            wal.append_unsynced(&[[1]]).unwrap();
            stopped(point, 1, |p| wal.rotate(&[vec![2]], p).unwrap());
            drop(wal);
            let restored = Disk::lose_power();
            assert!(restored.path().join("wal/log").is_dir());
            assert!(restored.path().join("base").is_dir());
            let (_, records) = open(restored.path(), mode);
            let mut expected = vec![(0, 0), (0, 1)];
            if point == AfterSegmentDirSync {
                expected.push((1, 2));
            }
            assert_eq!(records, expected, "{point:?}");

            super::tests::until_free(&root.path().join("wal"));
            let (_, actual) = open(root.path(), mode);
            assert_eq!(
                actual.last(),
                Some(
                    if matches!(point, AfterSegmentRename | AfterSegmentDirSync) {
                        &(1, 2)
                    } else {
                        &(0, 1)
                    }
                )
            );
            assert!(!root.path().join("wal/log").join(TEMP).exists());
        }
    }
}

#[test]
fn the_new_name_can_reach_disk_as_soon_as_rename_returns() {
    let root = Disk::start();
    let (wal, _) = open(root.path(), Fsync::Never);
    stopped(Failpoint::AfterSegmentRename, 1, |p| {
        super::publish_segment(&wal.log, 0, &[vec![7]], p).unwrap();
    });
    // the filesystem can write the directory before the caller requests its sync.
    super::sync_dir(&wal.log).unwrap();
    drop(wal);
    let restored = Disk::lose_power();
    assert_eq!(open(restored.path(), Fsync::Never).1, [(0, 7)]);
}

#[test]
fn crash_after_rename_then_restart_and_sync_a_vote_then_lose_power() {
    let root = Disk::start();
    let (mut wal, _) = open(root.path(), Fsync::Always);
    stopped(Failpoint::AfterSegmentRename, 1, |p| {
        wal.rotate(&[vec![3]], p).unwrap()
    });
    drop(wal);
    super::tests::until_free(&root.path().join("wal"));
    let (mut wal, _) = open(root.path(), Fsync::Always);
    wal.append_group(&[[4]]).unwrap();
    drop(wal);
    let restored = Disk::lose_power();
    assert_eq!(open(restored.path(), Fsync::Always).1, [(0, 3), (0, 4)]);
}

#[test]
fn loss_at_each_cut_step_keeps_the_base_and_consecutive_segments() {
    use Failpoint::*;
    for mode in [Fsync::Never, Fsync::Always] {
        for (point, count, first) in [
            (AfterBaseSync, 1, 0),
            (AfterSegmentRemove, 1, 0),
            (AfterRemovalDirSync, 1, 1),
            (AfterSegmentRemove, 2, 1),
            (AfterRemovalDirSync, 2, 2),
        ] {
            let root = Disk::start();
            let (mut wal, _) = open(root.path(), mode);
            for i in 0..3 {
                wal.rotate(&[vec![i]], &Failpoints::new(false)).unwrap();
            }
            stopped(point, count, |p| {
                wal.append_unsynced(&[[9]]).unwrap();
                wal.make_durable().unwrap();
                p.hit(AfterBaseSync);
                wal.remove_oldest(2, p).unwrap();
            });
            drop(wal);
            let restored = Disk::lose_power();
            let (_, records) = open(restored.path(), mode);
            let mut expected: Vec<_> = (first..3).map(|i| (i, i as u8)).collect();
            expected.push((2, 9));
            assert_eq!(records, expected, "{point:?}/{count}");

            super::tests::until_free(&root.path().join("wal"));
            let (_, actual) = open(root.path(), mode);
            if point == AfterSegmentRemove {
                expected.remove(0);
            }
            assert_eq!(actual, expected, "process stop at {point:?}/{count}");
        }
    }
}

#[test]
fn explicit_sync_in_never_mode_keeps_every_prior_record_and_no_later_one() {
    let root = Disk::start();
    let (mut wal, _) = open(root.path(), Fsync::Never);
    wal.rotate(&[vec![0]], &Failpoints::new(false)).unwrap();
    wal.append_group(&[[1], [2]]).unwrap();
    wal.make_durable().unwrap();
    wal.append_group(&[[3]]).unwrap();
    drop(wal);
    let restored = Disk::lose_power();
    assert_eq!(
        open(restored.path(), Fsync::Never).1,
        [(0, 0), (0, 1), (0, 2)]
    );
}
