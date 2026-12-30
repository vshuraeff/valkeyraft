use std::num::NonZeroU64;
use std::str::FromStr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Result, bail, ensure};

#[derive(Debug, Default)]
pub(crate) struct WallClock(AtomicI64);

impl WallClock {
    pub(crate) fn read(&self) -> u64 {
        crate::node::wall_ms().saturating_add_signed(self.0.load(Relaxed))
    }

    pub(crate) fn set_offset(&self, offset_ms: i64) {
        self.0.store(offset_ms, Relaxed);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failpoint {
    AfterWalBeforeSend,
    AfterExecBeforeReply,
    AfterProposePersist,
    /// the backend has the marker of an early Deliver, and nothing behind that request has happened
    AfterEarlyApply,
    AfterActiveSync,
    AfterSegmentCreate,
    AfterSegmentWrite,
    AfterSegmentSync,
    AfterSegmentRename,
    AfterSegmentDirSync,
    AfterBaseSync,
    AfterSegmentRemove,
    AfterRemovalDirSync,
    AfterTakeHold,
    AfterTakeStream,
    AfterTakeSync,
    AfterTakeLogSync,
    AfterTakeRename,
    AfterTakeCut,
    /// a backup is complete under its temporary name
    AfterBackupCopy,
    /// the `Base` record is synced and its segments are gone, and the older files are still there
    AfterLogCut,
    AfterOldFiles,
    /// some bytes of a base file of a peer are here
    AfterFetchPart,
    /// all of them, checked, under a name that no open uses
    AfterFetchComplete,
    AfterInstallRecord,
    AfterFetchRename,
    /// the backend is empty, and the log still begins at the old base
    AfterInstallFlush,
    AfterInstallLoad,
    /// does not end the process: so many takes fail
    FailTake,
    /// does not end the process: the file of the next take names another marker than its RDB has
    TakeWrongMarker,
    AfterRestoreWrite,
    AfterRestoreSync,
    AfterRestoreRename,
    AfterRestoreDirSync,
    BeforeRestoreBaseSync,
    AfterRestoreRemove,
    AfterRestoreRemovalSync,
    /// does not end the process: the sync of the log at the end of a stop gives an error
    FailLastSync,
}

impl Failpoint {
    const ALL: [Self; 38] = [
        Self::AfterWalBeforeSend,
        Self::AfterExecBeforeReply,
        Self::AfterProposePersist,
        Self::AfterEarlyApply,
        Self::AfterActiveSync,
        Self::AfterSegmentCreate,
        Self::AfterSegmentWrite,
        Self::AfterSegmentSync,
        Self::AfterSegmentRename,
        Self::AfterSegmentDirSync,
        Self::AfterBaseSync,
        Self::AfterSegmentRemove,
        Self::AfterRemovalDirSync,
        Self::AfterTakeHold,
        Self::AfterTakeStream,
        Self::AfterTakeSync,
        Self::AfterTakeLogSync,
        Self::AfterTakeRename,
        Self::AfterTakeCut,
        Self::AfterBackupCopy,
        Self::AfterLogCut,
        Self::AfterOldFiles,
        Self::AfterFetchPart,
        Self::AfterFetchComplete,
        Self::AfterInstallRecord,
        Self::AfterFetchRename,
        Self::AfterInstallFlush,
        Self::AfterInstallLoad,
        Self::FailTake,
        Self::TakeWrongMarker,
        Self::AfterRestoreWrite,
        Self::AfterRestoreSync,
        Self::AfterRestoreRename,
        Self::AfterRestoreDirSync,
        Self::BeforeRestoreBaseSync,
        Self::AfterRestoreRemove,
        Self::AfterRestoreRemovalSync,
        Self::FailLastSync,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AfterWalBeforeSend => "after-wal-before-send",
            Self::AfterExecBeforeReply => "after-exec-before-reply",
            Self::AfterProposePersist => "after-propose-persist",
            Self::AfterEarlyApply => "after-early-apply",
            Self::AfterActiveSync => "after-active-sync",
            Self::AfterSegmentCreate => "after-segment-create",
            Self::AfterSegmentWrite => "after-segment-write",
            Self::AfterSegmentSync => "after-segment-sync",
            Self::AfterSegmentRename => "after-segment-rename",
            Self::AfterSegmentDirSync => "after-segment-dir-sync",
            Self::AfterBaseSync => "after-base-sync",
            Self::AfterSegmentRemove => "after-segment-remove",
            Self::AfterRemovalDirSync => "after-removal-dir-sync",
            Self::AfterTakeHold => "after-take-hold",
            Self::AfterTakeStream => "after-take-stream",
            Self::AfterTakeSync => "after-take-sync",
            Self::AfterTakeLogSync => "after-take-log-sync",
            Self::AfterTakeRename => "after-take-rename",
            Self::AfterTakeCut => "after-take-cut",
            Self::AfterBackupCopy => "after-backup-copy",
            Self::AfterLogCut => "after-log-cut",
            Self::AfterOldFiles => "after-old-files",
            Self::AfterFetchPart => "after-fetch-part",
            Self::AfterFetchComplete => "after-fetch-complete",
            Self::AfterInstallRecord => "after-install-record",
            Self::AfterFetchRename => "after-fetch-rename",
            Self::AfterInstallFlush => "after-install-flush",
            Self::AfterInstallLoad => "after-install-load",
            Self::FailTake => "fail-take",
            Self::TakeWrongMarker => "take-wrong-marker",
            Self::AfterRestoreWrite => "after-restore-write",
            Self::AfterRestoreSync => "after-restore-sync",
            Self::AfterRestoreRename => "after-restore-rename",
            Self::AfterRestoreDirSync => "after-restore-dir-sync",
            Self::BeforeRestoreBaseSync => "before-restore-base-sync",
            Self::AfterRestoreRemove => "after-restore-remove",
            Self::AfterRestoreRemovalSync => "after-restore-removal-sync",
            Self::FailLastSync => "fail-last-sync",
        }
    }
}

impl FromStr for Failpoint {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|point| name.eq_ignore_ascii_case(point.as_str()))
            .ok_or_else(|| anyhow::anyhow!("unknown failpoint {name}"))
    }
}

pub struct Failpoints {
    enabled: bool,
    remaining: Mutex<[u64; Failpoint::ALL.len()]>,
}

impl Failpoints {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            remaining: Mutex::new([0; Failpoint::ALL.len()]),
        }
    }

    /// arm a named one-shot counter or disarm all counters with `OFF`.
    pub fn configure(&self, name: &str, count: Option<NonZeroU64>) -> Result<()> {
        ensure!(self.enabled, "RING DEBUG is disabled");
        let mut remaining = self.remaining.lock().expect("failpoint counters poisoned");
        if name.eq_ignore_ascii_case("off") {
            if count.is_some() {
                bail!("FAILPOINT OFF takes no count");
            }
            remaining.fill(0);
        } else {
            remaining[name.parse::<Failpoint>()? as usize] = count.map_or(1, NonZeroU64::get);
        }
        Ok(())
    }

    pub fn hit(&self, point: Failpoint) {
        self.hit_when(point, || true);
    }

    /// the process ends once another task has come so far
    pub(crate) fn hit_when(&self, point: Failpoint, reached: impl Fn() -> bool) {
        if self.take_hit(point) {
            while !reached() {
                crate::wal::beside_the_runtime(|| std::thread::sleep(Duration::from_millis(1)));
            }
            #[cfg(test)]
            if crate::wal::power::stopping() {
                std::panic::panic_any(point);
            }
            crate::log::abort(format!("failpoint {} fired\n", point.as_str()));
        }
    }

    /// a point that gives an error instead
    pub(crate) fn fails(&self, point: Failpoint) -> Result<()> {
        ensure!(!self.take_hit(point), "failpoint {} fired", point.as_str());
        Ok(())
    }

    /// gives an error as often as it was armed for
    pub(crate) fn fails_each(&self, point: Failpoint) -> Result<()> {
        let mut remaining = self.remaining.lock().expect("failpoint counters poisoned");
        let count = &mut remaining[point as usize];
        ensure!(*count == 0, "failpoint {} fired", {
            *count -= 1;
            point.as_str()
        });
        Ok(())
    }

    pub(crate) fn take_hit(&self, point: Failpoint) -> bool {
        if !self.enabled {
            return false;
        }
        let mut remaining = self.remaining.lock().expect("failpoint counters poisoned");
        let count = &mut remaining[point as usize];
        if *count == 0 {
            return false;
        }
        *count -= 1;
        *count == 0
    }

    #[cfg(test)]
    pub(crate) fn remaining(&self, point: Failpoint) -> u64 {
        self.remaining.lock().expect("failpoint counters poisoned")[point as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counted_failpoints_fire_once_and_can_be_disarmed() {
        let points = Failpoints::new(true);
        for point in Failpoint::ALL {
            points
                .configure(point.as_str(), NonZeroU64::new(2))
                .unwrap();
            assert!(!points.take_hit(point));
            assert!(points.take_hit(point));
            assert!(!points.take_hit(point));
            points.configure(point.as_str(), None).unwrap();
            assert!(points.take_hit(point));
            assert!(!points.take_hit(point));
            points.configure(point.as_str(), None).unwrap();
        }
        points.configure("OFF", None).unwrap();
        for point in Failpoint::ALL {
            assert!(!points.take_hit(point));
        }
        assert!(points.configure("missing", None).is_err());
        assert!(points.configure("OFF", NonZeroU64::new(1)).is_err());
        assert!(
            Failpoints::new(false)
                .configure("after-wal-before-send", None)
                .is_err()
        );
    }
}
