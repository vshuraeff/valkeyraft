//! r17: a node that gives way claims its own slots ahead of the writes of the others, so none of them waits for its
//! claim. it is the claim of r4, made earlier: the bound of r11 rises above the highest entry that this node knows

use std::collections::VecDeque;

use valkeyraft_proto::{NodeId, Slot};

use crate::Core;

/// the setting of a node that gives way
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ahead {
    /// the time over which the proposals of the others are counted
    pub span_ms: u64,
    /// slots each second that the own proposals may pass, beside those that the others use. 0: no claim ahead
    pub budget_per_s: u64,
}

/// what a node that gives way does, for RING INFO. the sums begin with the process
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AheadInfo {
    /// this node proposes nothing below it any more
    pub next_own: Slot,
    /// how far the last look wanted the bound above the highest entry; 0 while a condition does not hold
    pub size: u64,
    /// slots that the own proposals can pass now. below 0 after one that passed more
    pub tokens: i64,
    /// slots that the bound rose by, above the highest entry
    pub claimed: u64,
    /// slots that the own proposals passed, but for one period each
    pub passed: u64,
    /// slots that the proposals of the others used
    pub credit: u64,
    /// heartbeat rounds in which the tokens or the limit made `size` smaller than the proposals ask for
    pub short: u64,
}

/// steps of the span. one more is counted, so that the sum covers all of it
const STEPS: u64 = 8;

#[derive(PartialEq, Eq)]
pub(crate) struct Giving {
    set: Ahead,
    /// the proposals of the others in each step
    pub(crate) counted: VecDeque<(u64, u64)>,
    /// thousandths of a slot. the first look takes it down to the most that it can be
    pub(crate) tokens: i64,
    filled: u64,
    info: AheadInfo,
}

impl Giving {
    pub(crate) fn new(set: Ahead) -> Giving {
        Giving {
            set,
            counted: VecDeque::new(),
            tokens: i64::MAX,
            filled: 0,
            info: AheadInfo::default(),
        }
    }

    /// the step of this time. those before the span go, also while nothing can be claimed
    fn step(&mut self, now: u64) -> u64 {
        let step = now / (self.set.span_ms / STEPS).max(1);
        while self.counted.front().is_some_and(|(s, _)| s + STEPS < step) {
            self.counted.pop_front();
        }
        step
    }

    /// the tokens grow with the time and with the slots that the others use
    fn fill(&mut self, now: u64, lead: u64, used: u64) {
        let most = (2 * self.set.budget_per_s).max(2 * (lead / 4) + 64);
        let time = now.saturating_sub(self.filled);
        let more = time.saturating_mul(self.set.budget_per_s);
        let more = more.saturating_add(used.saturating_mul(1000));
        let more = i64::try_from(more).unwrap_or(i64::MAX);
        self.tokens = self.tokens.saturating_add(more).min(most as i64 * 1000);
        self.filled = now;
    }

    /// how far to claim ahead: the slots of the proposals in the span
    fn size(&mut self, now: u64, lead: u64, period: u64, round: bool) -> u64 {
        self.fill(now, lead, 0);
        self.step(now);
        let seen: u64 = self.counted.iter().map(|(_, count)| count).sum();
        let want = period * seen.max(1);
        let size = want.min(lead / 4).min((self.tokens / 1000).max(0) as u64);
        let size = if size < period { 0 } else { size };
        self.info.short += u64::from(round && size < want);
        size
    }
}

impl Core {
    /// none on a node that does not give way
    pub fn claims_ahead(&self) -> Option<AheadInfo> {
        self.giving.as_ref().map(|giving| AheadInfo {
            next_own: self.bound,
            tokens: giving.tokens / 1000,
            ..giving.info
        })
    }

    /// for RING INFO of every node: the owner of the open slot at the cursor, while an entry above it waits
    pub fn waits_for(&self) -> Option<NodeId> {
        self.max_seen.filter(|seen| *seen >= self.cursor)?;
        // a node that has no table yet can know an entry
        self.table.at(self.cursor).config.owner(self.cursor)
    }

    /// two voters need each other for every write. a claim of a node that no majority hears does not help either, and a
    /// ring change has its own claim up to its start
    fn may_claim_ahead(&self) -> bool {
        let ring = self.table.at(self.cursor);
        self.start.is_some()
            && !self.silent()
            && self.leaving.is_none()
            && self.uncertain.is_none()
            && ring.owners.contains(&self.cfg.me)
            && ring.voters.len() >= 3
            && self.pending_start().is_none()
            && self.active_majority(self.cursor)
    }

    /// the bound rises ahead of the highest entry. never past half of the window, so a ring that is decided later
    /// starts above it
    pub(crate) fn claim_ahead(&mut self, round: bool) {
        let may = self.may_claim_ahead();
        let (now, lead) = (self.now, self.lead());
        let period = self.table.at(self.cursor).period();
        let Some(giving) = &mut self.giving else {
            return;
        };
        let next = self.max_seen.filter(|_| may && giving.set.budget_per_s > 0);
        let Some(next) = next.map(|seen| seen + 1) else {
            giving.info.size = 0;
            return;
        };
        let size = giving.size(now, lead, period, round);
        let to = (next + size).min(self.cursor + lead / 2);
        giving.info.size = size;
        giving.info.claimed += to.saturating_sub(self.bound.max(next));
        self.bound = self.bound.max(to);
    }

    /// this node keeps the proposal of another owner at this slot, for the first time
    pub(crate) fn count_proposal(&mut self, slot: Slot) {
        let (now, lead) = (self.now, self.lead());
        let period = self.table.at(slot).period();
        let Some(giving) = &mut self.giving else {
            return;
        };
        let step = giving.step(now);
        match giving.counted.back_mut() {
            Some((s, count)) if *s == step => *count += 1,
            _ => giving.counted.push_back((step, 1)),
        }
        // what it passed above that is paid by its owner. two that give way would else fill each other's buckets
        let used = (slot + 1).saturating_sub(self.max_seen.map_or(0, |seen| seen + 1));
        let used = used.min(period);
        giving.fill(now, lead, used);
        giving.info.credit += used;
    }

    /// an own proposal pays for the slots that it passes: the others have to claim theirs there
    pub(crate) fn pay_for(&mut self, slot: Slot) {
        let (now, lead) = (self.now, self.lead());
        let period = self.table.at(slot).period();
        let Some(giving) = &mut self.giving else {
            return;
        };
        giving.fill(now, lead, 0);
        let next = self.max_seen.map_or(0, |seen| seen + 1);
        let passed = slot.saturating_sub(next + period);
        giving.tokens -= passed as i64 * 1000;
        giving.info.passed += passed;
    }
}
