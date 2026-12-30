//! a target of a start (a8) or of the sign-ins (b6) beside a core. it is fed as the server feeds it
//! (crates/server/src/node.rs), and it is judged by what was answered before it was made, by the rings of the
//! history and by the words that came
use super::changes::{ConfigState, voters};
use std::collections::{BTreeMap, BTreeSet};
use valkeyraft_core::startup::Startup;
use valkeyraft_core::{Core, Heartbeat, WalRecord, own_witness};
use valkeyraft_proto::{Lineage, NodeId, Slot, Value};

/// a start and a sign-in count only when something was answered before them: else no target is too low
pub const STARTS: &str = "starts that serve after an answer";
pub const OPENED: &str = "targets opened again";
pub const LIGHT: &str = "states with the same voters beside a fixed target";
pub const INSTALLS: &str = "installs beside a fixed target";
pub const PASSED: &str = "installs with a ring that was decided above a fixed target";

/// the last slot of each history of which an origin has said that it is chosen
pub type Answered = BTreeMap<Lineage, Slot>;

pub struct Target {
    me: NodeId,
    /// by its log and its store it is a witness itself. it was one when the target was fixed, if there is one
    own: bool,
    /// the end of what it knew at the start of the target. the harness has compared it with the log
    word: Slot,
    startup: Startup,
    before: Answered,
    open: Vec<Ring>,
    /// the voters of the rings that a fixed target rests on. they stay until it opens, also when such a ring has ended:
    /// one of the same voters can follow
    fixed: Vec<BTreeSet<NodeId>>,
    /// who has said that it is a witness, and the end of what it knew then
    witnesses: BTreeMap<NodeId, Slot>,
    /// the newest state of the table
    epoch: u32,
    /// a file is on its way into the core
    installs: bool,
    /// how often a ring had to open a fixed target again
    pub opened: usize,
    /// how many new states with the same voters met a fixed target
    pub light: usize,
    /// how often an install brought a new ring that was decided above a fixed target. a delivery of it opens nothing
    pub passed: usize,
}

/// an open ring. the harness has compared it with the history
struct Ring {
    /// where it was decided
    decided: Option<Slot>,
    voters: BTreeSet<NodeId>,
    /// the target rests on it wherever it was decided: it was open when the target was fixed, or after an install, which
    /// passes the slots of changes
    needed: bool,
}

fn witness(core: &Core) -> Option<Slot> {
    own_witness(core.cursor(), core.max_accepted(), core.fence())
}

/// a8: from its fence on a node knows of each slot what it voted. it is a witness once it has delivered all below the
/// fence, or has accepted an entry that is not below the slot before it
pub fn is_witness(
    fence: Option<Slot>,
    next: Slot,
    accepted: impl FnOnce() -> Option<Slot>,
) -> bool {
    fence.is_some_and(|fence| next >= fence || accepted().is_some_and(|slot| slot + 1 >= fence))
}

/// the highest slot of an entry that these records accept
pub fn last_accept<'a>(log: impl Iterator<Item = &'a WalRecord>) -> Option<Slot> {
    let values = log.filter_map(|record| match record {
        WalRecord::Accept { values, .. } => Some(values),
        _ => None,
    });
    let entries = values.flatten().filter(|(_, value)| *value != Value::Noop);
    entries.map(|(slot, _)| *slot).max()
}

impl Target {
    /// own: `is_witness` of this node
    pub fn new(me: NodeId, core: &Core, own: bool, before: Answered) -> Self {
        let mut target = Self {
            me,
            own,
            word: core
                .max_accepted()
                .map_or(0, |slot| slot + 1)
                .max(core.cursor()),
            startup: Startup::new(me, witness(core), core.table()),
            before,
            open: Vec::new(),
            fixed: Vec::new(),
            witnesses: BTreeMap::new(),
            epoch: 0,
            installs: false,
            opened: 0,
            light: 0,
            passed: 0,
        };
        target.opens(core.table(), false);
        target.rests(None, false);
        target
    }

    fn opens(&mut self, table: (&ConfigState, Option<&ConfigState>), needed: bool) {
        let before = std::mem::take(&mut self.open);
        let ring = |state: &ConfigState| {
            let decided = state.ring_start.checked_sub(state.lead);
            let voters = voters(state).map(|m| m.id).collect();
            let known = |r: &Ring| r.needed && (r.decided, &r.voters) == (decided, &voters);
            Ring {
                needed: needed || before.iter().any(known),
                decided,
                voters,
            }
        };
        self.open = [Some(table.0), table.1]
            .into_iter()
            .flatten()
            .map(ring)
            .collect();
        self.epoch = table.1.unwrap_or(table.0).epoch;
    }

    /// a8: the rings on which this target has to rest. whoever knew of a change that was decided at or above it would
    /// have reported more
    fn needs(&self, target: Slot) -> impl Iterator<Item = &BTreeSet<NodeId>> {
        let above = move |ring: &&Ring| ring.decided.is_some_and(|slot| slot >= target);
        let needs = self.open.iter().filter(move |r| r.needed || !above(r));
        needs.map(|ring| &ring.voters)
    }

    pub fn fixed(&self) -> Option<Slot> {
        self.startup.target()
    }

    /// opens: one of the rings is new to the target. then it covers each word that is there, as when it is fixed first
    fn rests(&mut self, before: Option<Slot>, opens: bool) {
        if let Some(target) = self.fixed() {
            let own = self.own.then_some(&self.word);
            let covers = self
                .witnesses
                .values()
                .chain(own)
                .all(|word| *word <= target);
            assert!(
                covers || before.is_some() && !opens,
                "a8: the target {target} of {} lies below a word of {:?} or its own {own:?}",
                self.me,
                self.witnesses
            );
            if opens || before != Some(target) {
                for ring in &mut self.open {
                    ring.needed = true;
                }
                self.fixed = self.open.iter().map(|ring| ring.voters.clone()).collect();
            }
        }
    }

    /// a8: a fixed target rests on witnesses from a majority of each ring that it needs, and this node can be one of
    /// them
    fn judge(&self) {
        let Some(target) = self.fixed() else {
            return;
        };
        for ring in self.needs(target) {
            let heard = |id: &&NodeId| match **id {
                id if id == self.me => self.own,
                id => self.witnesses.contains_key(&id),
            };
            assert!(
                ring.iter().filter(heard).count() > ring.len() / 2,
                "a8: the target {target} of {} rests on {:?}, which are no majority of {ring:?}",
                self.me,
                self.witnesses
            );
        }
    }

    /// a word that came over a link which counts
    pub fn heard(&mut self, peer: NodeId, beat: &Heartbeat) {
        let before = self.fixed();
        if beat.witness {
            let word = beat.accepted.map_or(0, |slot| slot + 1).max(beat.cursor);
            self.witnesses.entry(peer).or_insert(word);
        }
        self.startup
            .heartbeat(peer, beat.witness, beat.cursor, beat.accepted);
        assert!(
            before.is_none() || before == self.fixed(),
            "a8: a late word of {peer} moves the target {before:?} of {}",
            self.me
        );
        self.rests(before, false);
        self.judge();
    }

    /// a file is about to come. whether it meets a fixed target
    pub fn installs(&mut self) -> bool {
        self.installs = true;
        self.fixed().is_some()
    }

    /// the table has changed, by a delivery or by an install. an install says both, and it is over with the second: what
    /// the first one leaves, the second one can still open
    pub fn changed(&mut self, table: (&ConfigState, Option<&ConfigState>), installed: bool) {
        let before = self.fixed();
        let epoch = self.epoch;
        let known: Vec<_> = self.open.iter().map(|ring| ring.voters.clone()).collect();
        self.opens(table, installed);
        if installed {
            self.startup.installs(table);
        } else {
            self.startup.open_rings(table);
        }
        // a8: an address, a learner and the end of the old ring leave the voters as they are
        let same = |ring: &Ring| {
            self.fixed.contains(&ring.voters) || !self.installs && known.contains(&ring.voters)
        };
        let same = self.open.iter().all(same);
        self.light += usize::from(before.is_some() && same && self.epoch > epoch);
        assert!(
            before.is_none() || !same || before == self.fixed(),
            "a8: the target {before:?} of {} moves to {:?}, and the voters are the same",
            self.me,
            self.fixed()
        );
        if self.installs && !installed && before == self.fixed() {
            return;
        }
        let new = |target| {
            let above = |r: &Ring| r.decided >= Some(target) && !self.fixed.contains(&r.voters);
            self.open.iter().any(above)
        };
        self.passed += usize::from(self.installs && before.is_some_and(new));
        let opens = |target| self.needs(target).any(|ring| !self.fixed.contains(ring));
        let opens = before.is_some_and(opens);
        self.opened += usize::from(opens);
        self.rests(before, opens);
        if installed {
            self.installs = false;
            self.judge();
        }
    }

    /// whether something was answered before the target was made, in the history of this node. without it `reached` says
    /// little
    pub fn tested(&self, core: &Core) -> bool {
        let lineage = core.life().lineage;
        lineage.is_some_and(|of| self.before.contains_key(&of))
    }

    /// what a target that is reached has met. first: the label under which it is counted itself
    pub fn counts(&self, first: &'static str, core: &Core) -> [(&'static str, usize); 4] {
        [
            (first, usize::from(self.tested(core))),
            (OPENED, self.opened),
            (PASSED, self.passed),
            (LIGHT, self.light),
        ]
    }

    /// after a batch: whether each slot below the target is delivered. what was answered before the target was made
    /// lies below the target itself, also when the store is past both
    pub fn reached(&mut self, core: &Core, own: bool, next: Slot) -> bool {
        let before = self.fixed();
        if before.is_none() {
            self.own = own;
        }
        self.startup.own(witness(core));
        self.rests(before, false);
        self.judge();
        let target = self.fixed();
        let ready = self.startup.reached(next.checked_sub(1), None);
        assert_eq!(
            ready,
            target.is_some_and(|target| target <= next),
            "a8: whether {} is ready at {next} with the target {target:?}",
            self.me
        );
        let last = core.life().lineage.and_then(|of| self.before.get(&of));
        assert!(
            !ready || last.is_none_or(|slot| Some(*slot) < target),
            "o9: {} would serve at {next} with the target {target:?}, and {last:?} was answered before",
            self.me
        );
        ready
    }
}

/// a target of node 0 of three, which the word of node 1 can fix together with its own
#[cfg(test)]
fn restarted(own: bool, answered: Slot) -> (Core, Target) {
    let lineage = Some([1; 16]);
    let cfg = valkeyraft_core::CoreConfig {
        lineage,
        ..valkeyraft_core::CoreConfig::new(0, 3)
    };
    let core = Core::recover(cfg, None, [WalRecord::joined(0, 0)]);
    let before = lineage.map(|of| (of, answered)).into_iter().collect();
    let mut target = Target::new(0, &core, own, before);
    let beat = Heartbeat {
        witness: true,
        accepted: Some(9),
        ..Heartbeat::default()
    };
    target.heard(1, &beat);
    assert_eq!(target.fixed(), Some(10));
    (core, target)
}

#[test]
#[should_panic(expected = "o9: 0 would serve at 12 with the target Some(10), and Some(11)")]
fn a_store_past_the_answer_hides_no_low_target() {
    let (core, mut target) = restarted(true, 11);
    target.reached(&core, true, 12);
}

/// the ring of four opens the target, and the words that are there fix it again in the same call at the same slot. a
/// new state of these voters then leaves it, although node 3 has told more meanwhile
#[test]
fn a_target_that_comes_back_at_its_slot_rests_on_the_new_ring() {
    let (_, mut target) = restarted(true, 0);
    for (peer, accepted, epoch) in [(2, 5, 1), (3, 20, 2)] {
        let beat = Heartbeat {
            witness: true,
            accepted: Some(accepted),
            ..Heartbeat::default()
        };
        target.heard(peer, &beat);
        let state = ConfigState {
            epoch,
            ..ConfigState::genesis(4)
        };
        target.changed((&state, None), false);
        assert_eq!((target.fixed(), target.opened), (Some(10), 1));
    }
    assert_eq!(target.light, 1);
}

/// node 3 gets a vote and loses it again, all below the target. the voters that are left have fixed it before, so what
/// node 3 told late does not count. it does for a ring with node 4
#[test]
fn a_ring_that_comes_back_opens_nothing() {
    let (_, mut target) = restarted(true, 0);
    let ring = |epoch: u32, decided: Slot, ids: &[NodeId]| {
        let mut state = ConfigState::genesis(5);
        state.members.retain(|m| ids.contains(&m.id));
        (state.epoch, state.ring, state.lead) = (epoch, epoch, 1);
        (state.start, state.ring_start) = (decided + 1, decided + 1);
        state
    };
    let first = ConfigState::genesis(3);
    let rings = [
        first,
        ring(1, 3, &[0, 1, 2, 3]),
        ring(2, 5, &[0, 1, 2]),
        ring(3, 7, &[0, 1, 2, 4]),
    ];
    let hears = [(2, 5), (3, 20), (4, 7)];
    let after = [(10, 1), (10, 1), (21, 2)];
    for (at, (peer, accepted)) in hears.into_iter().enumerate() {
        let beat = Heartbeat {
            witness: true,
            accepted: Some(accepted),
            ..Heartbeat::default()
        };
        target.heard(peer, &beat);
        target.changed((&rings[at], Some(&rings[at + 1])), false);
        target.changed((&rings[at + 1], None), false);
        assert_eq!(
            (target.fixed(), target.opened),
            (Some(after[at].0), after[at].1)
        );
    }
}

/// node 0 passes the change that made node 3 a voter, above its target, and nobody of that ring but node 1 has spoken.
/// the core gives its table before the install is over
#[test]
fn a_ring_that_an_install_passes_opens_the_target() {
    let (_, mut target) = restarted(true, 0);
    let first = ConfigState::genesis(4);
    let ring_start = 12 + first.lead;
    let state = ConfigState {
        epoch: 1,
        start: ring_start,
        ring: 1,
        ring_start,
        ..first
    };
    target.installs();
    for (installed, fixed) in [(false, Some(10)), (true, None)] {
        target.changed((&state, None), installed);
        assert_eq!(target.fixed(), fixed);
    }
    assert_eq!((target.opened, target.passed), (1, 1));
}

/// it was a witness for itself with the slots below 30
#[test]
#[should_panic(expected = "lies below a word of {1: 10} or its own Some(30)")]
fn a_target_covers_the_own_word_too() {
    let (_, mut target) = restarted(true, 0);
    target.word = 30;
    target.rests(None, false);
}

#[test]
#[should_panic(expected = "which are no majority")]
fn a_node_below_its_fence_is_no_witness_for_itself() {
    assert!(is_witness(Some(5), 3, || Some(4)) && is_witness(Some(5), 5, || None));
    restarted(is_witness(Some(5), 3, || Some(3)), 0);
}
