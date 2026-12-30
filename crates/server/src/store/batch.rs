use std::ops::Range;

use valkeyraft_backend::ApplyOutcome;
use valkeyraft_proto::Slot;

/// a backend that starts accepting batches again earns this many verified entries
const INITIAL_STRETCH: usize = 256;
const CONFIRMED_WINDOWS: usize = 3;

#[derive(Default)]
pub(super) struct Batching {
    windows: Vec<Range<Slot>>,
    stretch: usize,
    remaining: usize,
    healthy: usize,
    /// count progressing slots once even if a reopen sends the same log prefix again
    through: Slot,
}

impl Batching {
    pub(super) fn active(&self) -> bool {
        self.remaining != 0
    }

    pub(super) fn limit(&self, start: Slot, mut end: Slot) -> Slot {
        if self.active() {
            return start + 1;
        }
        for window in &self.windows {
            if window.contains(&start) {
                return start + 1;
            }
            if window.start > start {
                end = end.min(window.start);
            }
        }
        end
    }

    pub(super) fn confirmed(&mut self, slots: Range<Slot>) -> Option<usize> {
        if self.active() || self.windows.contains(&slots) {
            return None;
        }
        self.healthy = 0;
        let through = slots.end;
        if self.stretch == 0 {
            self.windows.push(slots);
            if self.windows.len() < CONFIRMED_WINDOWS {
                return None;
            }
            self.stretch = INITIAL_STRETCH;
        } else {
            // a fixed operational cap would permit a linear number of failed probes
            self.stretch = self.stretch.saturating_mul(2);
        }
        self.through = through;
        self.remaining = self.stretch;
        Some(self.stretch)
    }

    pub(super) fn interrupt_batch_streak(&mut self) {
        self.healthy = 0;
    }

    /// whether the successful application just ended single-entry mode
    pub(super) fn observe(&mut self, outcomes: &[ApplyOutcome]) -> bool {
        let active = self.active();
        if !active && self.windows.is_empty() {
            return false;
        }
        let applied: Vec<_> = outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                ApplyOutcome::Applied { slot, window, .. } => Some((*slot, *window)),
                ApplyOutcome::ScriptRejected { slot, .. } => Some((*slot, *slot)),
                ApplyOutcome::Skipped { .. } => None,
            })
            .collect();
        let mut count = 0;
        for window in applied.chunk_by(|a, b| a.1 == b.1) {
            // outside single-entry mode a window of one entry shows nothing about batches
            if !active && window.len() < 2 {
                continue;
            }
            for &(slot, _) in window {
                if slot >= self.through {
                    self.through = slot + 1;
                    count += 1;
                }
            }
        }
        if active {
            self.remaining = self.remaining.saturating_sub(count);
            return !self.active();
        }
        self.healthy = self.healthy.saturating_add(count);
        if self.healthy >= self.stretch.max(INITIAL_STRETCH) {
            *self = Self::default();
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STRETCH: Slot = INITIAL_STRETCH as Slot;

    fn entries(slots: Range<Slot>) -> Vec<ApplyOutcome> {
        let window = slots.start;
        slots
            .map(|slot| ApplyOutcome::Applied {
                slot,
                window,
                replies: Vec::new(),
                marked: 0,
                acl: None,
                script_hashes: Vec::new(),
            })
            .collect()
    }

    #[test]
    fn failed_probes_double_the_stretch_and_healthy_batches_reset_it() {
        let mut batching = Batching::default();
        assert_eq!(batching.confirmed(0..2), None);
        assert_eq!(batching.confirmed(0..2), None);
        assert_eq!(batching.confirmed(2..4), None);
        assert_eq!(batching.confirmed(4..6), Some(256));
        assert_eq!(batching.limit(6, 20), 7);

        let first_half = entries(6..134);
        assert!(!batching.observe(&first_half));
        assert!(!batching.observe(&first_half));
        assert!(batching.observe(&entries(134..262)));
        assert_eq!(batching.limit(262, 270), 270);

        assert_eq!(batching.confirmed(262..264), Some(512));
        assert!(batching.observe(&entries(264..776)));
        assert!(!batching.observe(&entries(776..1032)));
        batching.interrupt_batch_streak();
        assert!(!batching.observe(&entries(1032..1288)));
        assert_eq!(batching.limit(0, 20), 1);
        assert!(!batching.observe(&entries(1288..1544)));
        assert_eq!(batching.limit(0, 20), 20);
        assert_eq!(batching.confirmed(1544..1546), None);
        assert_eq!(batching.confirmed(1546..1548), None);
        assert_eq!(batching.confirmed(1548..1550), Some(256));
    }

    /// entries that a limit left alone in their batch, or beside slots that ran nothing, do not show
    /// that batches work
    #[test]
    fn a_batch_of_one_entry_heals_nothing() {
        let mut batching = Batching::default();
        assert_eq!(batching.confirmed(0..2), None);
        for slot in 2..2 * STRETCH {
            let mut batch = entries(slot..slot + 1);
            batch.push(ApplyOutcome::Skipped { slot: 0 });
            assert!(!batching.observe(&batch));
        }
        assert_eq!(batching.limit(0, 20), 1, "the failed window is kept");
        let end = 2 * STRETCH;
        assert!(!batching.observe(&entries(end..end + STRETCH)));
        assert_eq!(batching.limit(0, 20), 20);
    }
}
