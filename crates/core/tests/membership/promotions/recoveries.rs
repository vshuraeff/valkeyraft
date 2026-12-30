//! all voters but one are lost at some step, and the log of that one goes on as a new history, alone. it adds and
//! promotes others there, and can lose them again. each oracle goes by what the world saw reach the disk of the
//! survivor, and by nothing that a core says of it
use super::*;
use valkeyraft_core::config::{First, Recovery};

/// what the offline command writes behind a log
struct Plan {
    /// all below it was decided before
    cursor: Slot,
    decisions: Vec<(Slot, Value)>,
    /// how many of these the log gave. the others are the removals, and the wait for the ring of each
    given: usize,
    removed: Vec<NodeId>,
}

impl World {
    /// the value that the disk of this process holds as decided. one that an owner has skipped is empty (r4)
    pub(super) fn settled(&self, i: usize, slot: Slot) -> Option<&Value> {
        let p = &self.procs[i];
        let lineage = p.core.life().lineage?;
        let below = || self.values.get(&(lineage, slot));
        let known = p.known.get(&slot);
        let known = known.or_else(|| below().filter(|_| slot < p.core.base()));
        let owner = owner_in(self.ring(lineage, slot), slot);
        let mut skips = p.skips.iter();
        let mut skipped =
            || skips.any(|(of, from, to)| *of == owner && (*from..*to).contains(&slot));
        known.or_else(|| skipped().then_some(&Value::Noop))
    }

    /// it is its own slot, from its fence on, and its disk says that it has proposed nothing there
    pub(super) fn skipped_it(&self, i: usize, slot: Slot) -> bool {
        let p = &self.procs[i];
        let (me, lineage) = (p.cfg.me, p.core.life().lineage.expect("a history"));
        let promotion = self.histories[&lineage].promotion(me, p.cfg.uid);
        let fence = promotion.map_or(0, |(_, ring)| ring.start);
        let votes = self.votes.get(&(lineage, slot, Ballot::implicit(me)));
        let mut votes = votes.into_iter().flatten();
        (fence..p.claimed).contains(&slot)
            && owner_in(self.ring(lineage, slot), slot) == me
            && !votes.any(|(value, ids)| *value != Value::Noop && ids.contains(&me))
    }

    /// the first slot that its disk does not hold as decided
    fn first_open(&self, i: usize) -> Slot {
        let open = |slot: &Slot| self.settled(i, *slot).is_none() && !self.skipped_it(i, *slot);
        (0..).find(open).expect("a log ends")
    }

    /// the value of the slot on the disk of this process: decided, or else accepted with the highest ballot. its own
    /// claim holds as far as its window reaches (r4)
    fn holds(&self, i: usize, slot: Slot) -> Option<&Value> {
        let p = &self.procs[i];
        let lineage = p.core.life().lineage?;
        let least = Ballot { round: 0, node: 0 };
        let most = Ballot {
            round: u32::MAX,
            node: NodeId::MAX,
        };
        let votes = (lineage, slot, least)..=(lineage, slot, most);
        let mut votes = self.votes.range(votes).rev().flat_map(|(_, votes)| votes);
        let near = || slot < self.first_open(i) + self.histories[&lineage].states[0].lead;
        let own = || (self.skipped_it(i, slot) && near()).then_some(&Value::Noop);
        let decided = self.settled(i, slot).or_else(own);
        decided.or_else(|| Some(&votes.find(|(_, ids)| ids.contains(&p.cfg.me))?.0))
    }

    /// the end of the last slot from this one on of which its disk has a value
    pub(super) fn held_end(&self, i: usize, from: Slot) -> Slot {
        let p = &self.procs[i];
        let ours = p.core.life().lineage;
        let votes = self.votes.keys().filter(|(of, ..)| Some(*of) == ours);
        let ends = votes.map(|(_, slot, _)| slot + 1);
        let ends = ends.chain(p.known.keys().map(|slot| slot + 1));
        let ends = ends.chain(p.skips.iter().map(|(_, _, to)| *to));
        let end = ends.max().unwrap_or(0).max(p.claimed);
        let mut slots = (from..end).rev();
        slots
            .find(|slot| self.holds(i, *slot).is_some())
            .map_or(from, |slot| slot + 1)
    }

    /// none for a disk that is no master of its history with a vote, now and after each change that it holds. a
    /// recovered log has to decide a slot of its own before the next recovery
    fn plan(&self, i: usize) -> Option<(Plan, History)> {
        let p = &self.procs[i];
        let me = p.cfg.me;
        let core = Process::core(&p.cfg, &p.dir);
        let lineage = core.life().lineage?;
        let first = self.births.get(&lineage)?.first.start;
        let again = self.recovered.contains(&lineage);
        let cursor = core.cursor();
        let place = core.stopped().is_none()
            && bases::on_disk(&p.dir).0
            && self.named(lineage, me) == Some(p.cfg.uid)
            && !(again && cursor <= first);
        if !place {
            return None;
        }
        let mut history = History::new(self.histories[&lineage].states[0].clone());
        for ((_, slot), value) in self.values.range((lineage, 0)..(lineage, cursor)) {
            if let Value::Config(change) = value {
                history.decided(*slot, change);
            }
        }
        let is_master = |h: &History| h.last().role(me) == Role::Member;
        let given = core
            .recovery_slots()
            .map(|(slot, value)| (slot, value.clone()));
        let mut decisions: Vec<(Slot, Value)> = given.collect();
        let mut stays = is_master(&history);
        for (slot, value) in &decisions {
            if let Value::Config(change) = value {
                history.decided(*slot, change);
                stays &= is_master(&history);
            }
        }
        if !stays {
            return None;
        }
        let (given, mut removed) = (decisions.len(), Vec::new());
        loop {
            let last = history.last().clone();
            let mut next = cursor + decisions.len() as Slot;
            decisions.extend((next..last.start).map(|slot| (slot, Value::Noop)));
            next = next.max(last.start);
            let Some(other) = last.members.iter().find(|m| m.id != me) else {
                let plan = Plan {
                    cursor,
                    decisions,
                    given,
                    removed,
                };
                return Some((plan, history));
            };
            let id = ChangeId {
                origin: me,
                incarnation: 0,
                seq: next,
            };
            let (expects, op) = (last.epoch, remove(other.id));
            let change = ConfigChange { id, expects, op };
            history.decided(next, &change);
            decisions.push((next, Value::Config(change)));
            removed.push(other.id);
        }
    }

    /// the command on the stopped log: a checkpoint, the decisions, and the record that begins the next history
    fn recover(&mut self, i: usize, origin: Lineage) -> Plan {
        assert!(!self.procs[i].running);
        let (plan, history) = self.plan(i).expect("a log that the command takes");
        let (me, uid) = (self.id(i), self.procs[i].cfg.uid);
        self.check_plan(i, &plan);
        let core = &mut self.procs[i].core;
        core.drain();
        let old = core.life().lineage.expect("a history");
        self.rotate(i);
        let next = plan.cursor + plan.decisions.len() as Slot;
        let values = plan.decisions.clone();
        let recovery = Recovery {
            old,
            next,
            uid,
            origin,
        };
        let dir = &mut self.procs[i].dir;
        dir.push(Record::Wal(WalRecord::Decided { values }));
        dir.push(Record::Wal(WalRecord::Recovery(recovery)));

        let core = Process::core(&self.procs[i].cfg, &self.procs[i].dir);
        // the table, the epoch and the first slot are those of the plan, and the list names this wal alone
        let mut state = history.last().clone();
        state.members[0].uid = None;
        let first = First {
            start: next,
            ..First::of(&state, Some(origin))
        };
        let birth = Birth {
            first,
            uids: vec![(me, uid)],
        };
        let lineage = birth.lineage(&self.procs[i].cfg.cluster);
        assert_eq!(core.birth(), Some(&birth), "the birth of the new history");
        assert_eq!(core.life().lineage, Some(lineage));
        // alone it owns each slot, so its claim of before can go on behind the plan
        let cursor = next.max(self.procs[i].claimed);
        assert_eq!(core.cursor(), cursor, "the claim behind the plan");
        assert!(core.decided(next).all(|(_, value)| *value == Value::Noop));
        assert!(!self.births.contains_key(&lineage), "a history of before");

        // the new history has all that the log had. nobody delivered or voted for a slot that is not there: a skipped one
        let value = |slot| self.values.get(&(old, slot)).unwrap_or(&Value::Noop);
        let below: Vec<_> = (0..plan.cursor)
            .map(|slot| (slot, value(slot).clone()))
            .collect();
        for (slot, value) in below.into_iter().chain(plan.decisions.iter().cloned()) {
            self.values.insert((lineage, slot), value.clone());
            let known = self.procs[i].known.entry(slot).or_insert(value.clone());
            assert_eq!(*known, value, "slot {slot} had another value here");
        }
        self.births.insert(lineage, birth);
        self.histories.insert(lineage, history);
        self.recovered.insert(lineage);
        self.before.push((i, self.serial, old));
        let mut kept = Vec::new();
        for (id, (of, slot)) in &mut self.answered {
            let entry = |value: &Value| matches!(value, Value::Entry(entry) if entry.id == *id);
            if *of == old && self.values.get(&(lineage, *slot)).is_some_and(entry) {
                *of = lineage;
                kept.push(*slot);
            }
        }
        // o9: the targets of the new history lie above them too
        for slot in kept {
            self.answers(lineage, slot);
        }
        plan
    }

    /// the plan has each slot once, from the first open one to the last one held: the value that the log held there, and
    /// a noop where it held none. the slots are counted here, and not taken from the plan
    fn check_plan(&self, i: usize, plan: &Plan) {
        let cursor = self.first_open(i);
        let ends = (plan.cursor, plan.cursor + plan.given as Slot);
        let right = (cursor, self.held_end(i, cursor));
        assert_eq!(ends, right, "where the plan begins and ends");
        for (slot, given) in (cursor..).zip(&plan.decisions[..plan.given]) {
            let right = self.holds(i, slot).unwrap_or(&Value::Noop).clone();
            assert_eq!(*given, (slot, right), "the plan at slot {slot}");
        }
    }
}

impl Growth {
    /// what the disk of the survivor is like at the loss
    fn count_loss(&mut self, i: usize, plan: &Plan) {
        let w = &self.walk.w;
        let p = &w.procs[i];
        let known = |slot: &Slot| w.settled(i, *slot).is_some() || w.skipped_it(i, *slot);
        let slots = plan.cursor..plan.cursor + plan.given as Slot;
        let accepted = |slot: &Slot| !known(slot) && w.holds(i, *slot).is_some();
        let entry = |slot: &Slot| matches!(w.holds(i, *slot), Some(Value::Entry(_)));
        let answers = w.answered.values().filter(|(of, _)| *of == self.lineage);
        let answers: Vec<Slot> = answers.map(|(_, slot)| *slot).collect();
        let above = |slot: &&Slot| **slot >= plan.cursor;
        let kept = answers.iter().filter(above).filter(|slot| entry(slot));
        let alone = kept.clone().filter(|slot| accepted(slot));
        let two_values = |slot: &Slot| {
            let slots = w
                .votes
                .iter()
                .filter(|((of, s, _), _)| (of, s) == (&self.lineage, slot));
            let votes = slots.flat_map(|(_, votes)| votes);
            let mut mine = votes
                .filter(|(_, ids)| ids.contains(&p.cfg.me))
                .map(|(v, _)| v);
            let first = mine.next();
            mine.any(|value| Some(value) != first)
        };
        let own = plan.decisions[..plan.given].iter();
        let change = own.filter(|(_, value)| matches!(value, Value::Config(_)));
        let (core, history) = (Process::core(&p.cfg, &p.dir), self.history());
        let last = core.config_at(plan.cursor);
        let learner = last.newest().members.iter().any(|m| !m.voting);
        let met = [
            ("recoveries", 1),
            (
                "slots accepted and not decided",
                slots.clone().filter(accepted).count(),
            ),
            (
                "slots decided above a gap",
                slots.clone().filter(known).count(),
            ),
            (
                "gaps",
                slots.clone().filter(|s| w.holds(i, *s).is_none()).count(),
            ),
            (
                "slots with two values",
                slots.clone().filter(two_values).count(),
            ),
            ("answered writes held above the cursor", kept.count()),
            ("answered writes held as accepted alone", alone.count()),
            (
                "answered writes that the lost nodes held alone",
                answers
                    .iter()
                    .filter(above)
                    .filter(|slot| !entry(slot))
                    .count(),
            ),
            (
                "losses with an open ring",
                usize::from(last.pending.is_some()),
            ),
            ("changes in the plan that the log held", change.count()),
            ("losses beside a learner", usize::from(learner)),
            (
                "losses that the others knew a newer table of",
                usize::from(history.last().epoch > last.newest().epoch),
            ),
            ("survivors with a cut log", usize::from(core.base() > 0)),
            (
                "survivors that a promotion named",
                usize::from(p.cfg.base.current.members.is_empty()),
            ),
            (
                "second recoveries",
                usize::from(w.recovered.contains(&self.lineage)),
            ),
        ];
        for (what, times) in met {
            *self.walk.seen.entry(what).or_default() += times;
        }
    }

    /// all voters are lost but one, and its log goes on alone. false: the command takes none of the logs
    fn lose_all_but_one(&mut self) -> bool {
        let left = 0..self.walk.w.procs.len();
        let left: Vec<usize> = left.filter(|i| !self.walk.lost.contains(i)).collect();
        let ours = |i: &usize| self.walk.w.procs[*i].core.life().lineage == Some(self.lineage);
        let can = left.iter().copied().filter(ours);
        let can: Vec<usize> = can.filter(|i| self.walk.w.plan(*i).is_some()).collect();
        if can.is_empty() {
            return false;
        }
        let survivor = self.walk.one_of(&can);
        for i in left.into_iter().filter(|i| *i != survivor) {
            // half of them run on in the old history. one without a history would be a new node there and here
            let stays = self.walk.rare(2) && ours_of(&self.walk.w, i).is_some();
            if !stays {
                self.walk.w.stop(i);
            }
            self.walk.lost.insert(i);
        }
        self.walk.w.stop(survivor);
        let (plan, _) = self.walk.w.plan(survivor).expect("nothing was written");
        self.count_loss(survivor, &plan);
        let mut origin = [0; 16];
        origin[..8].copy_from_slice(&self.walk.w.rng.next().to_le_bytes());
        self.walk.w.recover(survivor, origin);
        self.walk.w.start(survivor);
        self.lineage = ours_of(&self.walk.w, survivor).expect("a new history");
        if self.walk.rare(2) {
            let records = self.walk.w.rng.below(8) as usize;
            self.walk.w.procs[survivor].crash = Some(records);
        }
        self.orders = Orders::default();
        self.ids = self.history().last().next_id + 1 + self.walk.w.rng.below(2) as NodeId;
        self.reckless = false;
        true
    }
}

impl Growth {
    /// the faults end, and the cluster comes to rest. from now on the operator keeps the old nodes down, as the command
    /// says: one of them can hold the link of an id that the new history uses, and take a blank new node for its own
    /// history. such a node is of no use here, and another one takes its place. false: it stays shut, as in the
    /// other walks of growth
    fn settle(&mut self) -> bool {
        self.walk.end_faults();
        for i in 0..self.walk.w.procs.len() {
            let p = &self.walk.w.procs[i];
            let of = p.core.life().lineage;
            // an old node has told it of the wal that the older history names. ours names none for its id
            let (w, id) = (&self.walk.w, p.cfg.me);
            let older = |uid: u64| {
                let mut others = w.histories.keys().filter(|of| **of != self.lineage);
                others.any(|of| w.named(*of, id) == Some(uid))
            };
            let ended = matches!(p.core.stopped(), Some(PeerRecord::Lost { named, .. }) if older(*named))
                && self.wal(id).is_none();
            let taken = of.is_some_and(|of| of != self.lineage);
            if (taken || ended) && self.walk.lost.insert(i) {
                self.count("new nodes that an older history took");
            }
            if self.walk.lost.contains(&i) {
                self.walk.w.stop(i);
            }
        }
        let mut closed = self.finish().err();
        // a voter that was behind can make the ring whole again while the walk waits there
        if !matches!(closed, None | Some(RACED | SHUT)) && self.whole() {
            closed = self.finish().err();
        }
        if let Some(end @ (RACED | SHUT)) = closed {
            self.count(end);
            return false;
        }
        assert_eq!(closed, None, "{}", self.walk.w.describe());
        true
    }
}

fn ours_of(w: &World, i: usize) -> Option<Lineage> {
    w.procs[i].core.life().lineage
}

fn walk(seed: u64, size: u8) -> crate::growth::Seen {
    let mut g = begin(seed, size, 0x133);
    let ms = 300 + g.walk.w.rng.below(600);
    g.storm(ms);
    for _ in 0..2 {
        if !g.lose_all_but_one() {
            g.count("no log that the command takes");
            return ends(g);
        }
        let ms = 300 + g.walk.w.rng.below(600);
        g.storm(ms);
        if g.walk.rare(2) {
            if !g.settle() {
                return ends(g);
            }
            g.ids += 1;
            let ms = 100 + g.walk.w.rng.below(300);
            g.storm(ms);
        }
    }
    if g.settle() {
        g.rest();
    }
    ends(g)
}

fn ends(mut g: Growth) -> crate::growth::Seen {
    let (grew, shrank, [pair, _]) = crate::growth::steps(&g.history().states);
    let mut seen = std::mem::take(&mut g.walk.seen);
    seen.extend(std::mem::take(&mut g.walk.w.judged));
    seen.extend(g.walk.w.bases.seen());
    seen.extend([
        ("walks", 1),
        ("promotions in all rings of the last history", grew),
        ("removals in all rings of the last history", shrank),
        ("a pair of masters between two changes", usize::from(pair)),
        ("writes", g.walk.w.answered.len()),
    ]);
    seen.into_iter().map(|(what, n)| (what, n as u64)).collect()
}

/// at least a tenth of what 10,000 walks of each size meet. no size with seven masters
const FLOORS: [(&str, [u64; 4]); 29] = [
    ("recoveries", [1_974, 1_979, 1_987, 0]),
    ("second recoveries", [980, 981, 987, 0]),
    ("slots accepted and not decided", [1_017, 963, 876, 0]),
    ("slots decided above a gap", [1_648, 2_423, 3_681, 0]),
    ("gaps", [1_603, 2_313, 2_582, 0]),
    ("slots with two values", [1, 0, 0, 0]),
    ("answered writes held above the cursor", [179, 426, 790, 0]),
    ("answered writes held as accepted alone", [20, 34, 136, 0]),
    (
        "answered writes that the lost nodes held alone",
        [142, 258, 317, 0],
    ),
    ("losses with an open ring", [54, 60, 81, 0]),
    ("changes in the plan that the log held", [231, 301, 318, 0]),
    ("losses beside a learner", [985, 1_100, 1_131, 0]),
    (
        "losses that the others knew a newer table of",
        [123, 204, 255, 0],
    ),
    ("survivors with a cut log", [925, 972, 811, 0]),
    ("survivors that a promotion named", [198, 206, 214, 0]),
    ("new nodes that an older history took", [2, 4, 4, 0]),
    ("a pair of masters between two changes", [196, 215, 194, 0]),
    ("installs", [1_626, 1_738, 1_701, 0]),
    ("crashes", [10_133, 10_716, 11_764, 0]),
    ("hellos between two histories", [32_716, 36_024, 66_330, 0]),
    ("at rest", [980, 981, 987, 0]),
    (STARTS, [6_113, 6_760, 7_363, 0]),
    (OPENED, [212, 255, 488, 0]),
    (LIGHT, [1_168, 1_598, 1_851, 0]),
    (INSTALLS, [52, 128, 39, 0]),
    (SIGN_INS, [224, 282, 310, 0]),
    (NEWER, [11_876, 12_366, 12_773, 0]),
    (STRAY_VOTES, [19_188, 28_533, 50_354, 0]),
    (
        "messages of another history on a link",
        [174_172, 205_683, 387_523, 0],
    ),
];

/// how often they may end shut. the rule of the bound is that of growth.rs
const SHUT_MOST: [u64; 4] = [8; 4];

/// an arbiter needed the ring of the lost master until the other one gave it the slots
#[test]
fn fixed_red_seeds_of_recoveries() {
    walk(5069, DUAL);
}

fn walks(size: u8, index: u64) {
    crate::walk_seeds(
        "recoveries",
        size,
        index,
        walk,
        &FLOORS,
        &[(SHUT, SHUT_MOST), (RACED, SHUT_MOST)],
    );
}

mod simulation_seeds_recoveries {
    crate::grown_sizes!(dual = crate::DUAL, three = 3, five = 5);
}

/// three masters become two and an arbiter, and one master is left
#[test]
fn each_other_member_goes_in_its_own_slot() {
    let mut w = cluster(3);
    let new = w.process(3);
    let (addr, kind) = ("n3:1".into(), Kind::Arbiter);
    w.order(0, Op::Add { id: 3, addr, kind }, &[0, 1, 2]);
    w.until("no table", |w| {
        w.procs[new].core.role() == Role::ArbiterLearner
    });
    w.promote(1, new, &[0, 1, 2]);
    w.order(1, remove(2), &[0, 1]);
    w.stop(2);
    let write = w.write(0, &[0, 1]);
    for i in [0, 1, new] {
        w.stop(i);
    }
    let old = w.procs[0].core.life().lineage;
    let plan = w.recover(0, [7; 16]);
    assert_eq!(plan.removed, [1, 3]);
    // a ring starts 16 slots above its change, and only then the next change can go
    let slots = plan
        .decisions
        .iter()
        .filter(|(_, v)| matches!(v, Value::Config(_)));
    let slots: Vec<Slot> = slots.map(|(slot, _)| *slot).collect();
    let next = plan.cursor + plan.decisions.len() as Slot;
    assert_eq!(slots, [next - 32, next - 16]);
    w.start(0);
    assert_eq!(
        w.table(0).members.iter().map(|m| m.id).collect::<Vec<_>>(),
        [0]
    );
    let later = w.write(0, &[0]);
    assert!(write < plan.cursor && later >= next);
    // the old ones start again, and the new history has no link to them
    for i in [1, new] {
        w.start(i);
    }
    w.run(400);
    assert!(w.procs[1].serves() && w.procs[1].core.has_quorum(w.now));
    assert!(
        [1, new]
            .iter()
            .all(|i| w.procs[*i].core.life().lineage == old)
    );
    assert!(w.procs[0].links.is_empty());
    // the record goes with its segment, and what it began stays
    for _ in 0..2 {
        w.write(0, &[0]);
        w.take(0);
        w.rotate(0);
        w.cut_log(0);
    }
    let recovery = |r: &Record| matches!(r, Record::Wal(WalRecord::Recovery(_)));
    assert!(!w.procs[0].dir.iter().any(recovery));
    w.restart(0);
    w.write(0, &[0]);
}

/// five masters, and one of them hears the proposals of node 2 alone. it holds that write as accepted, above a slot of
/// which it knows nothing. both writes were answered, and the first one is lost with the nodes that had it
#[test]
fn an_accept_above_a_gap_stays_and_the_gap_is_a_noop() {
    let mut w = cluster(5);
    let others = [1, 2, 3, 4];
    w.write(0, &[0, 1, 2, 3, 4]);
    w.part_all(0, &[1, 3, 4]);
    w.mute.push((2, 0, NO_PROPOSAL));
    let lost = w.write(1, &others);
    let kept = w.write(2, &others);
    let lineage = ours_of(&w, 0).expect("a history");
    let value = w.values[&(lineage, kept)].clone();
    assert!(lost < kept && w.accepted(0, |v| *v == value));
    for i in 0..5 {
        w.stop(i);
    }
    let plan = w.recover(0, [7; 16]);
    let at = |slot: Slot| &plan.decisions[(slot - plan.cursor) as usize];
    assert_eq!(at(lost), &(lost, Value::Noop));
    assert_eq!(at(kept), &(kept, value));
    assert_eq!(plan.removed, [1, 2, 3, 4]);
    w.start(0);
    let later = w.write(0, &[0]);
    let new = ours_of(&w, 0).expect("a new history");
    let answered = |slot| w.answered.values().any(|answer| *answer == (new, slot));
    assert!(!answered(lost) && answered(kept) && answered(later));
}

/// a write of node 1 reaches node 4 alone, and then node 1 dies. the others settle its slot as a noop, and node 4 gives
/// that its vote too. it holds two values of the slot, and hears of no decision
#[test]
fn the_value_of_the_highest_ballot_stays() {
    let mut w = cluster(5);
    w.write(0, &[0, 1, 2, 3, 4]);
    let proposal: Lose = |msg| matches!(msg, Msg::Propose { .. });
    let promise: Lose = |msg| matches!(msg, Msg::Promise { .. });
    let no_ballot: Lose = |msg| !matches!(msg, Msg::Prepare { .. } | Msg::Accept { .. });
    w.mute.extend([0, 2, 3].map(|to| (1, to, proposal)));
    let id = w.send(1);
    let entry = move |v: &Value| matches!(v, Value::Entry(e) if e.id == id);
    w.until("no vote", |w| w.accepted(4, entry));
    w.stop(1);
    w.mute.push((4, 0, promise));
    w.mute.extend([(0, 4, no_ballot), (2, 4, ALL), (3, 4, ALL)]);
    let mut slots = w.votes.iter().filter(|(_, votes)| entry(&votes[0].0));
    let slot = slots.next().expect("the vote of node 4").0.1;
    w.until("no second vote", |w| w.holds(4, slot) == Some(&Value::Noop));
    assert!(!w.procs[4].known.contains_key(&slot));
    for i in [0, 2, 3, 4] {
        w.stop(i);
    }
    let plan = w.recover(4, [7; 16]);
    assert_eq!(plan.decisions[(slot - plan.cursor) as usize].1, Value::Noop);
}

/// one master and an arbiter after a recovery. a new node loses the power between the record of its history and that of
/// the birth list, and then an empty second process of the master has its link. the arbiter gives the list again, and
/// that names another wal for the master. so the link goes to the only one that has a file
#[test]
fn a_new_node_leaves_the_empty_process_when_it_knows_the_birth_list() {
    let mut w = cluster(3);
    for i in 0..3 {
        w.stop(i);
    }
    w.recover(0, [7; 16]);
    w.start(0);
    let arbiter = w.process(3);
    let (addr, kind) = ("n3:1".into(), Kind::Arbiter);
    w.order(0, Op::Add { id: 3, addr, kind }, &[0]);
    w.until("no table", |w| {
        w.procs[arbiter].core.role() == Role::ArbiterLearner
    });
    w.promote(0, arbiter, &[0, arbiter]);

    let new = w.process(4);
    w.part(new, 0);
    w.procs[new].crash = Some(1);
    let (addr, kind) = ("n4:1".into(), Kind::Data);
    w.order(0, Op::Add { id: 4, addr, kind }, &[0, arbiter]);
    w.until("it runs", |w| !w.procs[new].running);
    assert!(matches!(w.procs[new].dir[..], [Record::History(_)]));

    w.part(new, arbiter);
    let empty = w.process(0);
    w.start(new);
    w.until("no link", |w| w.linked(new, empty));
    w.together(new, &[arbiter]);
    w.until("no birth list", |w| w.has_list(new).is_some());
    w.together(new, &[0]);
    w.until("no table", |w| w.procs[new].core.role() == Role::Learner);
}
