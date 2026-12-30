use std::collections::BTreeMap;
use std::ops::Range;

use anyhow::{Context, Result, bail, ensure};
use valkeyraft_backend::Error as BackendError;
use valkeyraft_proto::Slot;

use super::{FailedWindow, FailureEvidence};

pub(super) const MAX_FAILURES: u8 = 3;

/// what a recovery has counted, and when it ends in a stop (decisions A9). it is set aside while the
/// backend loads its dataset and goes on afterwards: an entry that ends the process, or a process
/// that ends during every replay, would otherwise start afresh after each load
pub(super) struct Recovery {
    pub(super) rebuild: bool,
    /// the last one that failed
    pub(super) slot: Slot,
    pub(super) failures: BTreeMap<Slot, u8>,
    pub(super) isolated: BTreeMap<Slot, FailedWindow>,
    pub(super) failed_batches: usize,
    /// the lost connection, and the opens in a row that failed after it
    open_failures: u8,
    /// the run ids of the processes that were met loading since the last open that did not fail
    loads: Vec<String>,
    /// the verified prefix that got furthest ends below this slot. no count from the start of the
    /// log: a cut can move that while the recovery is set aside
    furthest_verified: Slot,
    stalled: u8,
}

impl Recovery {
    pub(super) fn new(rebuild: bool, slot: Slot) -> Self {
        Self {
            rebuild,
            slot,
            failures: BTreeMap::new(),
            isolated: BTreeMap::new(),
            failed_batches: 0,
            open_failures: 1,
            loads: Vec::new(),
            furthest_verified: 0,
            stalled: 0,
        }
    }

    pub(super) fn after(failed: FailedWindow, rebuild: bool) -> Self {
        let mut recovery = Self::new(rebuild, failed.slots.start);
        if let FailureEvidence::Slot(at) = failed.evidence {
            recovery.slot = at;
            recovery.failures.insert(at, 1);
        }
        recovery.isolated.insert(failed.slots.start, failed);
        recovery
    }

    pub(super) fn opened(&mut self) {
        self.open_failures = 1;
        self.loads.clear();
    }

    pub(super) fn open_failed(&mut self, error: BackendError) -> Result<()> {
        for window in self.isolated.values_mut() {
            window.verify_on = None;
        }
        note_failure(&mut self.open_failures, self.slot, error).map(drop)
    }

    /// the process loads its dataset. that can take any time, and the same process answering again
    /// makes up for a silence, but a process that took the place of a loading one says that it died
    pub(super) fn met_loading(&mut self, run_id: String) -> Result<()> {
        if self.loads.last() == Some(&run_id) {
            self.open_failures = 1;
            return Ok(());
        }
        self.loads.push(run_id);
        ensure!(
            self.loads.len() < usize::from(MAX_FAILURES),
            "the backend dies while it loads its dataset: {MAX_FAILURES} processes loaded and none \
             could be opened, the last is {}",
            self.loads.last().expect("pushed"),
        );
        Ok(())
    }

    pub(super) fn slot_failed(&mut self, at: Slot, error: BackendError) -> Result<BackendError> {
        self.slot = at;
        note_failure(self.failures.entry(at).or_default(), at, error)
    }

    /// after a replay that failed with `prefix` verified, from the start of the log as it is now;
    /// `learned`: it isolated a new window.
    /// for n slots, at most n prefix advances and three learned windows can reset the budget: at
    /// most 3n + 12 failed replays. after each of them and at the beginning, two opens in a row can
    /// fail, each with one possible flush, so without a load at most 6n + 26 rebuilds. two processes
    /// can load before the third one stops the node, and each can set open_failures back once before
    /// it is flushed: four flushes in a row, at most 12n + 52 rebuilds. n = 0 leaves only the first row
    pub(super) fn replay_failed(
        &mut self,
        prefix: Range<Slot>,
        learned: bool,
        error: &BackendError,
    ) -> Result<()> {
        // a prefix that ends where the log begins is empty: at first, and after a cut that passed
        // the furthest one
        self.furthest_verified = self.furthest_verified.max(prefix.start);
        if learned || prefix.end > self.furthest_verified {
            self.furthest_verified = self.furthest_verified.max(prefix.end);
            self.stalled = 0;
            return Ok(());
        }
        self.stalled += 1;
        ensure!(
            self.stalled < MAX_FAILURES,
            "backend replay made no progress after {MAX_FAILURES} attempts: last slot {}, furthest verified prefix length {}: {error}",
            self.slot,
            self.furthest_verified - prefix.start,
        );
        Ok(())
    }
}

fn note_failure(failures: &mut u8, slot: Slot, error: BackendError) -> Result<BackendError> {
    if matches!(error, BackendError::Config(_)) {
        return Err(error).context("backend refused configuration during recovery");
    }
    *failures += 1;
    if *failures >= MAX_FAILURES {
        bail!("backend made no progress at slot {slot} after {MAX_FAILURES} attempts: {error}");
    }
    tracing::warn!(slot, failures = *failures, %error, "backend recovery failed");
    Ok(error)
}
