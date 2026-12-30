//! the part of the decided log that the store holds: every slot from its start on. only this type
//! turns a slot into an index

use std::ops::Range;

use anyhow::{Result, ensure};
use valkeyraft_proto::{Slot, Value};

use crate::api::Delivery;

pub(super) struct Logged {
    pub(super) delivery: Delivery,
    pub(super) t_eff: u64,
    pub(super) watch_aborted: bool,
}

/// what the log says about a verified marker (decisions A9)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Answer {
    /// it holds the entry of the marker, with the same t_eff
    Agrees,
    /// it ends below the marker
    NotReached,
    /// it holds something else at the slot of the marker
    Contradicts,
    /// it begins above the marker, so it can neither confirm nor contradict it
    BelowStart,
}

pub(super) struct History {
    start: Slot,
    /// the t_eff below the start: the fold of t_eff goes on from it
    t_start: u64,
    items: Vec<Logged>,
}

impl History {
    pub(super) fn new(start: Slot, t_start: u64) -> Self {
        Self {
            start,
            t_start,
            items: Vec::new(),
        }
    }

    /// the first slot it can hold
    pub(super) fn start(&self) -> Slot {
        self.start
    }

    /// the slot that is delivered next
    pub(super) fn next(&self) -> Slot {
        self.start + self.items.len() as Slot
    }

    /// the t_eff of the slot below the next one
    pub(super) fn t_eff(&self) -> u64 {
        self.items.last().map_or(self.t_start, |item| item.t_eff)
    }

    /// where the item of this slot is. the one place that turns a slot into an index
    fn index(&self, slot: Slot) -> Option<usize> {
        usize::try_from(slot.checked_sub(self.start)?).ok()
    }

    pub(super) fn get(&self, slot: Slot) -> Option<&Logged> {
        self.items.get(self.index(slot)?)
    }

    /// the items of these slots, which the log has to hold
    pub(super) fn range(&self, slots: Range<Slot>) -> &[Logged] {
        let indices = self.indices(slots);
        &self.items[indices]
    }

    pub(super) fn range_mut(&mut self, slots: Range<Slot>) -> &mut [Logged] {
        let indices = self.indices(slots);
        &mut self.items[indices]
    }

    fn indices(&self, slots: Range<Slot>) -> Range<usize> {
        let index = |slot| self.index(slot).expect("a slot below the start of the log");
        index(slots.start)..index(slots.end)
    }

    pub(super) fn push(&mut self, delivery: Delivery) -> Result<()> {
        ensure!(
            delivery.slot == self.next(),
            "out-of-order store delivery for slot {} (expected {})",
            delivery.slot,
            self.next(),
        );
        let previous = self.t_eff();
        let t_eff = match &delivery.value {
            Value::Entry(entry) => previous.max(entry.ts_ms),
            Value::Noop | Value::Config(_) | Value::Control { .. } => previous,
        };
        self.items.push(Logged {
            delivery,
            t_eff,
            watch_aborted: false,
        });
        Ok(())
    }

    /// the log begins at this slot from now on, unless it does so above it already. returns the items
    /// that it held below
    pub(super) fn cut(&mut self, to: Slot) -> Result<Vec<Logged>> {
        ensure!(
            to <= self.next(),
            "cut at slot {to} above the end of the log, the next slot is {}",
            self.next(),
        );
        if to <= self.start {
            return Ok(Vec::new());
        }
        // moves what stays, which is little beside a million items below
        let kept = self.items.split_off(self.indices(self.start..to).end);
        let dropped = std::mem::replace(&mut self.items, kept);
        self.t_start = dropped.last().map_or(self.t_start, |item| item.t_eff);
        self.start = to;
        Ok(dropped)
    }

    pub(super) fn answer(&self, (slot, t_eff): (Slot, u64)) -> Answer {
        if slot < self.start {
            return Answer::BelowStart;
        }
        match self.get(slot) {
            None => Answer::NotReached,
            Some(item) if matches!(item.delivery.value, Value::Entry(_)) && item.t_eff == t_eff => {
                Answer::Agrees
            }
            Some(_) => Answer::Contradicts,
        }
    }
}
