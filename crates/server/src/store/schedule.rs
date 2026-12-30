//! when a store takes a base file by itself (docs/decisions.md C8, When and Thresholds)

use super::*;

/// the longest pause after a failed take, in `Timing::take_pause`
const LONGEST_PAUSE: u32 = 60;

#[derive(Clone, Copy, Default)]
pub(super) struct Schedule {
    /// the end of the last take that gave a file, and how long it ran
    last: Option<(Instant, Duration)>,
    /// the pause after a failed take is over then
    again: Option<Instant>,
    /// the begin of the last take for a peer
    for_a_peer: Option<Instant>,
}

impl Store {
    /// begins a take when one is due. else the time when one is, if nothing but time is missing
    pub(super) fn take_by_itself(&mut self) -> Option<Instant> {
        if self.taking.is_some() || self.status.ended.get().is_some() || self.readable().is_none() {
            return None;
        }
        let known = self.status.bases.read();
        // the last open has shown it, and only an open can change it
        if !known.feed_proven {
            return None;
        }
        let missing = known.newest.is_none() && known.first_slot > 0;
        let at = match missing {
            true => self.schedule.again,
            false => Some(self.due_by_the_threshold()?),
        };
        let now = Instant::now();
        if let Some(at) = at.filter(|at| *at > now) {
            return Some(at);
        }
        let begun = self.begin_take(TakeTo::Keep, None);
        // the works of a take that was given up are still on their way out
        begun.is_err().then(|| now + self.timing.retry_delay)
    }

    /// the rule *Peer* of C8. true: the file of a take comes, and the peer asks again
    pub(super) fn take_for_a_peer(&mut self, lowest: Slot) -> bool {
        if self.log.next() < lowest || !self.status.bases.read().feed_proven {
            return false;
        }
        if self.taking.is_some() {
            return true;
        }
        let every = Duration::from_secs(self.config.lifecycle.base_min_interval_s);
        let last = self.schedule.for_a_peer;
        if last.is_some_and(|last| last.elapsed() < every) {
            return false;
        }
        let begins = self.begin_take(TakeTo::Keep, None).is_ok();
        if begins {
            self.schedule.for_a_peer = Some(Instant::now());
        }
        begins
    }

    /// from when on the schedule can take a file by the threshold, and a backup is a kept file too (C14):
    /// `base_min_interval_s` and the time of the last take have passed again since its end, and so has the pause
    /// after one that failed. none below the threshold
    pub(super) fn due_by_the_threshold(&self) -> Option<Instant> {
        if !self.above_the_threshold() {
            return None;
        }
        let Schedule { last, again, .. } = self.schedule;
        let after_last = last.map(|(end, took)| end + self.status.bases.pause_after(took));
        Some(after_last.max(again).unwrap_or_else(Instant::now))
    }

    fn above_the_threshold(&self) -> bool {
        let (next, written) = (self.log.next(), self.status.wal_written.get());
        let mut known = self.status.bases.read();
        if known.written.is_none() {
            // nobody counted the WAL of an earlier life. its values are here, and most of its bytes are values.
            // the actor waits for the lock in each of its turns, so nothing holds it while they are counted
            let first = known
                .newest
                .map_or(0, |file| file.next)
                .max(self.log.start());
            let items = self.log.range(first.min(next)..next).iter();
            let bytes: usize = items.map(|item| encoded_len(&item.delivery.value)).sum();
            known.written = Some(written as i64 - bytes as i64);
        }
        self.status.bases.change(|now| {
            now.estimated(&known);
            now.holds[0].get_or_insert((next, self.status.now()));
        });
        let (slots, bytes) = known.above(next, written);
        let size = known.newest.map_or(0, |file| file.bytes);
        let (most_slots, most_bytes) = self.status.bases.thresholds(size);
        slots >= most_slots || bytes >= most_bytes
    }

    pub(super) fn took(&mut self, took: Duration) {
        self.schedule = Schedule {
            last: Some((Instant::now(), took)),
            again: None,
            ..self.schedule
        };
        self.status.bases.change(|known| {
            known.failed = 0;
            known.took = Some(took);
        });
    }

    pub(super) fn failed_to_take(&mut self) {
        let failed = self.status.bases.change(|known| {
            known.failed = known.failed.saturating_add(1);
            known.failed
        });
        let pause = 1 << (failed - 1).min(6);
        let pause = self.timing.take_pause * LONGEST_PAUSE.min(pause);
        self.schedule.again = Some(Instant::now() + pause);
    }
}
