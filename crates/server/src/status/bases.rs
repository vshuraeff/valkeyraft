//! what the node knows of its base files and of the log above them (decisions C8): the schedule of the takes
//! counts by it, and RING INFO and /status show it

use std::io;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde_json::{Value, json};
use valkeyraft_proto::{NodeId, Slot};

use crate::config::{Config, Lifecycle};
use crate::metrics::free_bytes;

/// a kept file
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct File {
    pub(crate) next: Slot,
    pub(crate) bytes: u64,
    /// from a previous lineage, for this store alone
    pub(crate) local_only: bool,
}

/// why a log keeps the slots below a kept file
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoCut {
    /// the backend has not applied every slot below the file, or an open of it is under way
    NotApplied,
    /// the log gives another t_eff below the file, or another configuration at it
    OtherHistory,
    /// fewer than two files are right by all their bytes
    OneFile,
    /// a load has not worked yet, so nothing below the file could be built again
    NoFeedProof,
    /// a peer takes a base file here, and it needs the slots above it (C11)
    Held,
    /// a disk failed, or the node stops
    Failed,
}

impl NoCut {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::NotApplied => "not_applied",
            Self::OtherHistory => "other_history",
            Self::OneFile => "one_file",
            Self::NoFeedProof => "feed_unproven",
            Self::Held => "held",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Known {
    /// the first slot of the log. only the actor writes it
    pub(crate) first_slot: Slot,
    pub(crate) inspected: bool,
    /// the newest kept file
    pub(crate) newest: Option<File>,
    /// `wal_written` when the log reached `newest`, below 0 for the log of an earlier life
    pub(crate) written: Option<i64>,
    /// `next` and the time of the holds of the last two takes, or of the start: a rate counts from the older one
    pub(crate) holds: [Option<(Slot, u64)>; 2],
    /// how long the last take ran
    pub(crate) took: Option<Duration>,
    /// takes that failed since the last one that gave a file
    pub(crate) failed: u32,
    /// takes that found no room before the older file was gone
    pub(crate) tight: u64,
    /// files that this process took out of use
    pub(crate) set_aside: u64,
    /// a load has worked with the present settings, as the last open found it
    pub(crate) feed_proven: bool,
    pub(crate) no_cut: Option<NoCut>,
    /// the size that the next file is expected to have
    pub(crate) next_bytes: Option<u64>,
    /// of `base_dir`
    pub(crate) free: Option<u64>,
    /// RING DEBUG ROOM: `base_dir` counts as a volume of so many bytes
    pub(crate) volume: Option<u64>,
    /// how many nodes this one works with, and how many of them have a lower id
    pub(crate) others: usize,
    pub(crate) lower: usize,
}

impl Known {
    /// the newest file the heartbeat can name for this log
    pub(crate) fn have(&self, cursor: Slot) -> Option<Slot> {
        self.newest
            .filter(|file| !file.local_only && file.next <= cursor)
            .map(|file| file.next)
    }

    pub(crate) fn newest_is(&mut self, newest: Option<File>) {
        self.inspected = true;
        if newest.map(|file| file.next) != self.newest.map(|file| file.next) {
            self.written = None;
        }
        self.newest = newest;
        self.next_bytes = newest.map(|file| file.bytes).or(self.next_bytes);
    }

    /// takes the `written` of an estimate, which was made without the lock: by now there can be another newest
    /// file, or a take that has counted
    pub(crate) fn estimated(&mut self, estimate: &Self) {
        if self.newest == estimate.newest {
            self.written = self.written.or(estimate.written);
        }
    }

    /// the slots below this cursor and the bytes of WAL that lie above the newest kept file
    pub(crate) fn above(&self, cursor: Slot, written: u64) -> (Slot, u64) {
        let slots = cursor.saturating_sub(self.newest.map_or(0, |file| file.next));
        let since = self.written.unwrap_or(written as i64);
        (slots, (written as i64).saturating_sub(since).max(0) as u64)
    }
}

/// one sample of the file and the log above it, shared by all reporting paths
pub(crate) struct BaseStats {
    pub(crate) known: Known,
    pub(crate) slots: Option<Slot>,
    pub(crate) bytes: Option<u64>,
    pub(crate) byte_threshold: u64,
    pub(crate) threshold: Slot,
    pub(crate) peak: Option<u64>,
    pub(crate) free_files: Option<f64>,
}

pub(crate) struct Bases {
    known: Mutex<Known>,
    settings: Lifecycle,
}

impl Bases {
    pub(super) fn new(config: &Config) -> Self {
        Self {
            known: Mutex::default(),
            settings: config.lifecycle.clone(),
        }
    }

    /// from here on this node works with these others
    pub(crate) fn stands(&self, me: NodeId, others: impl Iterator<Item = NodeId>) {
        let (lower, higher): (Vec<_>, Vec<_>) = others.partition(|id| *id < me);
        self.change(|known| {
            (known.lower, known.others) = (lower.len(), lower.len() + higher.len());
        });
    }

    /// held for one read or one change of some numbers
    fn lock(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn read(&self) -> Known {
        *self.lock()
    }

    pub(crate) fn change<T>(&self, change: impl FnOnce(&mut Known) -> T) -> T {
        change(&mut self.lock())
    }

    pub(crate) fn free_in(&self, base_dir: &Path) -> io::Result<u64> {
        let free = free_bytes(base_dir)?;
        let Some(volume) = self.read().volume else {
            return Ok(free);
        };
        let mut used = 0;
        for file in std::fs::read_dir(base_dir)? {
            used += file?.metadata()?.len();
        }
        Ok(free.min(volume.saturating_sub(used)))
    }

    /// the slots and the bytes of WAL above a newest kept file of this size that make a take due (C8). the
    /// product of two settings can pass u64 and stops there
    pub(crate) fn thresholds(&self, bytes: u64) -> (Slot, u64) {
        let Lifecycle {
            base_every_slots,
            base_every_bytes,
            base_size_ratio,
            base_max_slots,
            ..
        } = self.settings;
        let factor = base_size_ratio * bytes as f64 / base_every_bytes as f64;
        let grown = |every: u64| match factor > 1.0 {
            // the cast stops at the ends of u64
            true => (factor * every as f64) as u64,
            false => every,
        };
        // so the nodes do not fork at one moment. ids have gaps, so the place counts and not the id: it adds less
        // than a quarter
        let known = self.read();
        let parts = 4 * (known.others as u128 + 1);
        let spread = |limit: u64| {
            let limit = u128::from(limit) * (parts + known.lower as u128) / parts;
            u64::try_from(limit).unwrap_or(u64::MAX)
        };
        (
            spread(grown(base_every_slots).min(base_max_slots)),
            spread(grown(base_every_bytes)),
        )
    }

    /// from the end of a take that ran so long to the next one of the schedule
    pub(crate) fn pause_after(&self, took: Duration) -> Duration {
        took.max(Duration::from_secs(self.settings.base_min_interval_s))
    }

    /// the slots above the newest file just before the next one has its name,
    /// if the rate since the last file holds. none before a take has shown how long one runs
    fn peak(&self, known: &Known, cursor: Slot, now: u64, slots: Slot) -> Option<u64> {
        let took = known.took?.as_secs_f64();
        let (from, at) = known.holds.into_iter().flatten().next()?;
        let seconds = now.saturating_sub(at) as f64 / 1e6;
        let rate = cursor.saturating_sub(from) as f64 / seconds.max(1.0);
        let least = took + (self.settings.base_min_interval_s as f64).max(took);
        Some(((slots as f64).max(rate * least) + rate * took) as u64)
    }

    pub(crate) fn stats(&self, cursor: Slot, written: u64, now: u64) -> BaseStats {
        let known = self.read();
        let (slots, bytes) = known.above(cursor, written);
        let next_bytes = known.next_bytes.filter(|bytes| *bytes > 0);
        let (threshold, byte_threshold) =
            self.thresholds(known.newest.map_or(0, |file| file.bytes));
        BaseStats {
            known,
            slots: known.inspected.then_some(slots),
            bytes: known.written.map(|_| bytes),
            byte_threshold,
            threshold,
            peak: self.peak(&known, cursor, now, threshold),
            free_files: known
                .free
                .zip(next_bytes)
                .map(|(free, next)| free as f64 / next as f64),
        }
    }

    /// with the names of RING INFO and /status
    pub(super) fn shown(
        &self,
        cursor: Slot,
        written: u64,
        now: u64,
    ) -> [(&'static str, Value); 13] {
        let stats = self.stats(cursor, written, now);
        let known = stats.known;
        [
            ("log_first_slot", json!(known.first_slot)),
            ("log_not_cut", json!(known.no_cut.map(NoCut::word))),
            ("base_newest", json!(known.newest.map(|file| file.next))),
            ("base_log_slots", json!(stats.slots)),
            ("base_log_bytes", json!(stats.bytes)),
            ("base_log_slots_threshold", json!(stats.threshold)),
            ("base_log_bytes_threshold", json!(stats.byte_threshold)),
            ("base_log_slots_peak", json!(stats.peak)),
            ("base_takes_failed_in_row", json!(known.failed)),
            ("base_tight_total", json!(known.tight)),
            ("base_set_aside_total", json!(known.set_aside)),
            ("base_dir_free_files", json!(stats.free_files)),
            ("feed_proven", json!(known.feed_proven)),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    fn bases(settings: Lifecycle, node: NodeId) -> Bases {
        let bases = Bases {
            known: Mutex::default(),
            settings,
        };
        bases.stands(node, (0..3).filter(|id| *id != node));
        bases
    }

    /// C8: one factor for both, a highest slot threshold and none for the bytes, and each node a little later
    /// than the one before it
    #[test]
    fn the_thresholds_grow_with_the_file() {
        let default = bases(Lifecycle::default(), 0);
        for (size, slots, bytes) in [
            (0, 262_144, 256 << 20),
            (GIB / 2, 262_144, 256 << 20),
            (GIB, 524_288, 512 << 20),
            (100 * GIB, 2_097_152, 50 * GIB),
        ] {
            assert_eq!(default.thresholds(size), (slots, bytes), "{size}");
        }
        let last = bases(Lifecycle::default(), 2);
        assert_eq!(
            last.thresholds(0),
            (262_144 * 14 / 12, (256 << 20) * 14 / 12)
        );
        assert_eq!(last.thresholds(100 * GIB).0, 2_097_152 * 14 / 12);
        // the place counts and not the id
        last.stands(300, [7, 0].into_iter());
        assert_eq!(last.thresholds(0).0, 262_144 * 14 / 12);
        last.stands(300, [0, 7, 65_000].into_iter());
        assert_eq!(last.thresholds(0).0, 262_144 * 18 / 16);
    }

    /// the largest settings that a file may hold: a factor of 2^68 leaves u64, and neither product wraps into a
    /// low threshold
    #[test]
    fn a_product_that_passes_u64_stops_there() {
        let settings = |every_bytes| {
            let mut settings = Lifecycle::default();
            (settings.base_every_slots, settings.base_max_slots) = (1 << 32, 1 << 32);
            (settings.base_every_bytes, settings.base_size_ratio) = (every_bytes, 100.0);
            settings
        };
        for every_bytes in [1, 1 << 40] {
            for node in [0, 2] {
                let limit = |least: u64| least + least / 6 * u64::from(node) / 2;
                let (slots, bytes) = bases(settings(every_bytes), node).thresholds(u64::MAX);
                assert!((1 << 32..=limit(1 << 32) + 1).contains(&slots), "{slots}");
                assert_eq!(bytes, u64::MAX);
            }
        }
    }

    #[test]
    fn the_log_above_the_newest_file_is_counted_from_its_hold() {
        let mut settings = Lifecycle::default();
        (settings.base_every_slots, settings.base_min_interval_s) = (1000, 60);
        let bases = bases(settings, 0);
        let shown = |cursor, written, now| {
            let shown = bases.shown(cursor, written, now);
            let names = ["base_log_slots", "base_log_bytes", "base_log_slots_peak"];
            names.map(|wanted| {
                let found = shown.iter().find(|(name, _)| *name == wanted);
                found.unwrap().1.as_u64()
            })
        };
        assert_eq!(shown(70, 500, 1), [None, None, None]);
        bases.change(|known| known.newest_is(None));
        assert_eq!(shown(70, 500, 1), [Some(70), None, None]);
        bases.change(|known| {
            known.newest_is(Some(File {
                next: 50,
                bytes: 9,
                local_only: false,
            }));
            // 300 bytes of an earlier life lie above it
            known.written = Some(-300);
            known.holds = [Some((50, 1_000_000)), None];
            known.took = Some(Duration::from_secs(10));
        });
        assert_eq!(shown(70, 500, 2_000_000)[..2], [Some(20), Some(800)]);
        // 100 slots a second: the interval and the take of 10 s let more pass than the threshold
        assert_eq!(shown(1050, 500, 11_000_000)[2], Some(100 * 70 + 100 * 10));
        // one a second: the threshold rules
        assert_eq!(shown(60, 500, 11_000_000)[2], Some(1000 + 10));
        // the same file again keeps the count, another one ends it
        for (next, bytes) in [(50, Some(800)), (51, None)] {
            bases.change(|known| {
                known.newest_is(Some(File {
                    next,
                    bytes: 9,
                    local_only: false,
                }))
            });
            assert_eq!(shown(70, 500, 2_000_000)[1], bytes);
        }
        // an estimate counts for the file that it was made for, and only where nothing was counted
        let of = |next, written| Known {
            newest: Some(File {
                next,
                bytes: 9,
                local_only: false,
            }),
            written: Some(written),
            ..Known::default()
        };
        for (estimate, bytes) in [
            (of(50, 100), None),
            (of(51, 400), Some(100)),
            (of(51, 0), Some(100)),
        ] {
            bases.change(|known| known.estimated(&estimate));
            assert_eq!(shown(70, 500, 2_000_000)[1], bytes);
        }
    }
}
