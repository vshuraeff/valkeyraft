//! r17 in the simulator: the settings that the lives of the nodes draw, bursts of entries, and two oracles on every claim
//! and every word of a highest slot, which hold in every run

use super::*;
use valkeyraft_core::Ahead;

#[derive(Clone, Copy, Default, PartialEq)]
pub enum Mode {
    #[default]
    Off,
    /// each life of each node draws whether it gives way
    Draw,
    /// the same, with bursts of entries and no window that is too small for a claim ahead
    Bursts,
}

thread_local! {
    /// what the test of this thread says itself, and nothing changes it
    pub static MODE: std::cell::Cell<Option<Mode>> = const { std::cell::Cell::new(None) };
}

/// VR_SIM_AHEAD=draw or bursts is for the walks over seeds. a schedule with a name compares settings of its own, or has
/// bounds for them, so its nodes draw nothing
fn mode() -> Mode {
    if let Some(mode) = MODE.get() {
        return mode;
    }
    let set = match std::env::var("VR_SIM_AHEAD").as_deref() {
        Ok("draw") => Mode::Draw,
        Ok("bursts") => Mode::Bursts,
        _ => return Mode::Off,
    };
    let thread = std::thread::current();
    let test = thread.name().unwrap_or("main");
    assert_ne!(test, "main", "VR_SIM_AHEAD needs a thread for each test");
    if test.contains("simulation_seeds") {
        set
    } else {
        Mode::Off
    }
}

/// a quarter of a window of 8 is less than a period
pub fn lead(lead: u64) -> u64 {
    if mode() == Mode::Bursts {
        lead.max(64)
    } else {
        lead
    }
}

#[derive(Default)]
pub struct Claims {
    rng: Option<Rng>,
    /// the highest slot of an own proposal of any node
    top: Option<Slot>,
    /// the last slot of a window in which a value found no place: its node names it as seen (r8)
    full: Option<Slot>,
    /// the longest claim ahead
    pub longest: u64,
    /// the nodes that have claimed ahead
    pub by: BTreeSet<NodeId>,
    /// a node that proposes many entries in a short time: how many, and how many in each step
    burst: (NodeId, u64, u64),
    /// this node loses its power in the write that decides an entry above the slot, right behind that record
    pub torn: Option<(NodeId, Slot)>,
}

impl Claims {
    pub fn new(seed: u64) -> Claims {
        Claims {
            rng: (mode() != Mode::Off).then(|| Rng::new(seed ^ 0x0141_0141)),
            ..Claims::default()
        }
    }

    /// cuts the records of this write behind that decision
    pub(super) fn tear(&mut self, i: NodeId, records: &mut Vec<WalRecord>) -> bool {
        let Some((node, slot)) = self.torn else {
            return false;
        };
        let decides = |rec: &WalRecord| {
            matches!(rec, WalRecord::Decided { values }
                if values.iter().any(|(s, v)| *s > slot && *v != Value::Noop))
        };
        let at = records.iter().position(decides).filter(|_| node == i);
        if let Some(at) = at {
            records.truncate(at + 1);
            self.torn = None;
        }
        at.is_some()
    }

    /// the setting of the next life of a node
    pub fn draw(&mut self, cfg: &mut CoreConfig) {
        if let Some(rng) = &mut self.rng {
            let gives = rng.below(2) == 0;
            let set = Ahead {
                span_ms: 50 + rng.below(1_951),
                budget_per_s: rng.below(65_537),
            };
            cfg.ahead = gives.then_some(set);
        }
    }
}

impl Sim {
    /// a step of a walk whose nodes draw: hundreds of entries of one node now and then
    pub fn bursts(&mut self) {
        let n = self.n() as u64;
        // the queue of a slow link holds sixteen entries, and a lost burst comes back one by one
        let most = if self.cfgs[0].link_bytes < 1 << 20 {
            70
        } else {
            700
        };
        let Some(rng) = self.claims.rng.as_mut().filter(|_| mode() == Mode::Bursts) else {
            return;
        };
        let (node, left, each) = &mut self.claims.burst;
        if *left == 0 {
            if rng.ppm(10_000) {
                *node = rng.below(n) as NodeId;
                (*left, *each) = (most / 7 + rng.below(most), 1 + rng.below(most / 35));
            }
            return;
        }
        let (node, some) = (*node, (*each).min(*left));
        *left -= some;
        for _ in 0..some {
            if self.is_up(node) && !self.stands(node) {
                self.propose(node);
            }
        }
    }

    /// the node that owns this slot
    fn owner_of(&self, slot: Slot) -> NodeId {
        let owner = self.ledger.owner(slot);
        let node = self.cfgs.iter().position(|cfg| cfg.me == owner);
        node.expect("the owner has a node") as NodeId
    }

    /// whether its owner has claimed ahead, and its log claims this slot
    fn claimed_ahead(&self, slot: Slot) -> bool {
        let node = self.owner_of(slot);
        self.claims.by.contains(&node) && self.ledger.written_claim(node, slot)
    }

    /// nothing is decided from this slot on, or only noops of a claim ahead
    pub fn nothing_above(&self, end: Slot) -> bool {
        let mut above = self.ledger.decided.range(end..);
        above.all(|(slot, value)| *value == Value::Noop && self.claimed_ahead(*slot))
    }

    /// what a quiet cluster decides from `from` up to `end`: at most this many slots of reservations, and one claim
    /// ahead. between the slots of a claim the others settle those of an owner that is gone
    pub fn only_reserved(&self, from: Slot, end: Slot, reserved: Slot) -> bool {
        let settled = |slot| {
            let mut votes = self.ledger.majorities(slot);
            !self.is_up(self.owner_of(slot)) && votes.any(|(ballot, _)| ballot.round > 0)
        };
        let mut values = self.ledger.decided.range(from..end);
        end <= from + reserved + self.claims.longest
            && values.all(|(&slot, value)| {
                *value == Value::Noop
                    && (slot < from + reserved || self.claimed_ahead(slot) || settled(slot))
            })
    }

    pub(super) fn note_claims(&mut self, i: NodeId, outs: &[Output]) {
        let first = Ballot::implicit(self.cfgs[i as usize].me);
        let claims = &mut self.claims;
        for out in outs {
            if let Output::Persist(WalRecord::Accept {
                ballot, from, to, ..
            }) = out
            {
                // an owner whose range others have revoked goes on above it
                let seen = match *ballot {
                    ballot if ballot == first => *from,
                    Ballot { round: 1.., .. } => to - 1,
                    _ => continue,
                };
                claims.top = claims.top.max(Some(seen));
            }
        }
        if let Some(core) = &self.nodes[i as usize].core {
            if core.waiting() > 0 {
                claims.full = claims
                    .full
                    .max(Some(core.cursor() + core.table().0.lead - 1));
            }
            let size = core.claims_ahead().map_or(0, |info| info.size);
            claims.longest = claims.longest.max(size);
            if size > 0 {
                claims.by.insert(i);
            }
        }
    }

    /// a claim is on the disk before a message has it, and no node names a slot as seen that nobody used
    pub(super) fn check_claims(&self, i: NodeId, msg: &Msg) {
        let node = &self.nodes[i as usize];
        let skip = match msg {
            Msg::Accepted { skip, .. } => skip,
            Msg::Heartbeat(beat) => {
                // a scenario without the setting may put any slot into a message
                let giving = self.cfgs.iter().any(|cfg| cfg.ahead.is_some());
                if let Some(seen) = beat.max_seen.filter(|_| giving) {
                    let states = self.ledger.history.iter().flat_map(|h| &h.states);
                    let ring = states.map(|state| state.ring_start).max();
                    assert!(
                        self.claims.top >= Some(seen)
                            || ring > Some(seen)
                            || node.monitor.fence > Some(seen)
                            || self.claims.full >= Some(seen),
                        "R17: node {i} names slot {seen}, the highest proposal is {:?}",
                        self.claims.top
                    );
                }
                &beat.skip
            }
            _ => return,
        };
        let written = node.own_next.unwrap_or(0).max(node.base);
        assert!(
            skip.to <= written,
            "R17: node {i} claims up to {}, its log up to {written}",
            skip.to
        );
    }
}
