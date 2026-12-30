//! the ring grows and shrinks beside several wals for one id: two disks of a new node before its promotion, a
//! second process of a voter, another cluster with the same ids, logs that are lost for ever, planned stops and
//! base files. an order goes to any voter, and none waits for the one before
use super::serving::{SIGN_INS, STRAY_VOTES};
use super::*;
use crate::common::changes::{BESIDE_A_LOST, Log, Logs, shut};
use crate::growth::{Orders, RACED, SHUT, intact};

mod recoveries;

const BESIDE_A_LEARNER: &str = "crashes and stops between ADD and PROMOTE";

struct Growth {
    walk: Walk,
    lineage: Lineage,
    orders: Orders,
    /// when the next order goes out
    next: u64,
    /// no id from here on
    ids: NodeId,
    /// loses more than the rings bear
    reckless: bool,
    /// the last order and its answer
    last: String,
    /// takes an answer for a permission to lose any one voter
    trusts: bool,
    /// the epoch of the last answer without a warning, how many gave one, and which logs were lost before
    covered: (u32, usize, BTreeSet<usize>),
}

impl Growth {
    fn count(&mut self, what: &'static str) {
        *self.walk.seen.entry(what).or_default() += 1;
    }

    fn history(&self) -> &History {
        &self.walk.w.histories[&self.lineage]
    }

    /// the wal that the history names for the id
    fn wal(&self, id: NodeId) -> Option<usize> {
        let named = self.walk.w.named(self.lineage, id)?;
        self.walk.w.procs.iter().position(|p| p.cfg.uid == named)
    }

    fn gone(&self, id: NodeId) -> bool {
        self.wal(id).is_none_or(|i| self.walk.lost.contains(&i))
    }

    fn disks(&self, id: NodeId) -> Vec<usize> {
        let of = |i: &usize| self.walk.w.id(*i) == id && !self.walk.lost.contains(i);
        (0..self.walk.w.procs.len()).filter(of).collect()
    }

    fn voters(&self) -> Vec<NodeId> {
        voters(self.history().last()).map(|m| m.id).collect()
    }

    /// the oldest epoch whose ring a voter with its log can still need
    fn oldest(&self) -> Option<u32> {
        let live = self.voters().into_iter().filter(|id| !self.gone(*id));
        let next = live.filter_map(|id| self.wal(id));
        let next = next.map(|i| self.walk.w.procs[i].next).min()?;
        Some(table_at(&self.history().states, next).current.epoch)
    }

    /// each ring that one of them can need, also by an open order
    fn rings(&mut self) -> Vec<ConfigState> {
        let (w, lineage) = (&self.walk.w, self.lineage);
        let decided = |slot| w.values.contains_key(&(lineage, slot));
        self.orders.update(&w.histories[&lineage], decided);
        self.orders.rings(self.history(), self.oldest())
    }

    /// each decided ring that one of them can need has a majority with its logs
    fn whole(&self) -> bool {
        let decided = Orders::default().rings(self.history(), self.oldest());
        decided.iter().all(|ring| intact(ring, |id| self.gone(id)))
    }

    fn faults(&self) -> usize {
        let seen = |what| self.walk.seen.get(what).copied().unwrap_or(0);
        seen("crashes") + seen("stops")
    }

    fn order(&mut self, op: Op) {
        self.rings();
        let rings = self.orders.after(self.history(), &op);
        // one voter alone after a recovery grows only when the disk that gets the vote counts as there
        let named = match op {
            Op::Promote { id, .. } if self.walk.w.recovered.contains(&self.lineage) => Some(id),
            _ => None,
        };
        let gone = |id| Some(id) != named && self.gone(id);
        if !self.reckless && !rings.iter().all(|ring| intact(ring, gone)) {
            return;
        }
        let up = self.voters().into_iter().filter_map(|id| self.wal(id));
        let up: Vec<usize> = up.filter(|i| self.walk.w.procs[*i].serves()).collect();
        if up.is_empty() {
            return;
        }
        let at = self.walk.one_of(&up);
        let result = self.walk.w.try_order(at, op.clone());
        self.last = format!("{at} is asked for {op:?}: {result:?}");
        if let Ok(id) = result {
            let lost = voters(self.history().last()).map(|m| m.id);
            let lost: BTreeSet<NodeId> = lost.filter(|id| self.gone(*id)).collect();
            let history = self.walk.w.histories.get_mut(&self.lineage);
            let history = history.expect("its history");
            let mut orders = history.by_a_log.iter_mut();
            if let Some((_, before)) = orders.find(|(of, _)| *of == id) {
                *before = lost;
            }
            self.orders.push(id, op, history);
        }
    }

    fn act(&mut self) {
        if self.walk.w.now < self.next {
            return;
        }
        self.next = self.walk.w.now + 10 + self.walk.w.rng.below(120);
        let last = self.history().last().clone();
        let voters = self.voters();
        let voter = voters[self.walk.w.rng.below(voters.len() as u64) as usize];
        let learner = last.members.iter().find(|m| !m.voting).map(|m| m.id);
        let dice = self.walk.w.rng.below(100);
        let addr = format!("m{}:1", self.walk.w.now);
        match learner {
            Some(id) if dice < 60 => self.promote(id),
            Some(id) if dice < 66 => self.order(remove(id)),
            None if last.next_id < self.ids && dice < 50 => self.add(last.next_id),
            _ if dice < 72 => {
                // it finds its place taken, or the log that had it is lost
                self.walk.w.process(voter);
                self.count("second processes of a voter");
            }
            _ if dice < 78 => self.order(Op::SetAddr { id: voter, addr }),
            _ if voters.len() > 2 && dice < 94 => {
                let dead = voters.into_iter().find(|id| self.gone(*id));
                self.order(remove(dead.unwrap_or(voter)));
            }
            _ => {}
        }
    }

    /// the process starts before the addition or after it
    fn add(&mut self, id: NodeId) {
        if self.disks(id).is_empty() && self.walk.rare(2) {
            self.walk.w.process(id);
        }
        let kind = if self.walk.rare(3) {
            Kind::Arbiter
        } else {
            Kind::Data
        };
        let addr = format!("n{id}:1");
        self.order(Op::Add { id, addr, kind });
    }

    fn promote(&mut self, id: NodeId) {
        let mut disks = self.disks(id);
        if disks.is_empty() || disks.len() == 1 && self.walk.rare(4) {
            disks.push(self.walk.w.process(id));
            if disks.len() == 2 {
                self.count("two disks before a promotion");
            }
        }
        let disk = self.walk.one_of(&disks);
        self.order(self.walk.w.promotion(disk));
        if self.walk.rare(4) {
            let records = self.walk.w.rng.below(8) as usize;
            self.walk.w.procs[disk].crash = Some(records);
        }
    }

    /// the directory of a process is gone for ever
    fn lose(&mut self, i: usize) {
        let id = self.walk.w.id(i);
        let voter = self.voters().contains(&id) && self.wal(id) == Some(i);
        let rings = self.rings();
        let kept = |ring| intact(ring, |id| self.gone(id) || self.wal(id) == Some(i));
        // an open order can name it
        let safe = rings.iter().all(kept) && !self.orders.promotes(id);
        if self.walk.lost.contains(&i) || !safe && !self.reckless {
            return;
        }
        if voter {
            let (table, pending) = self.walk.w.procs[i].core.table();
            let open = pending.is_some() || self.walk.w.procs[i].next < table.start;
            self.count("voters lost");
            if open {
                self.count("voters lost with an open ring");
            }
        }
        self.walk.w.stop(i);
        self.walk.lost.insert(i);
    }

    /// an answer said that the ring bears the loss of any one voter: one goes at that moment. nobody looks at the logs first
    fn hear_answers(&mut self) {
        let Some((lineage, epoch, by)) = self.walk.w.covered.clone() else {
            return;
        };
        let (known, answers, _) = &self.covered;
        if lineage != self.lineage || (*known, *answers) == (epoch, by.len()) {
            return;
        }
        self.covered = (epoch, by.len(), self.walk.lost.clone());
        // often a later answer, of another origin
        if !self.trusts || self.walk.rare(2) {
            return;
        }
        self.rings();
        let voters = self.voters();
        // one of an order that is on its way would be a second one
        let quiet = self.history().last().epoch == epoch && !self.orders.waits();
        let voter = self
            .walk
            .one_of(&voters.iter().map(|id| usize::from(*id)).collect::<Vec<_>>());
        if !quiet || voters.len() < 3 || voters.iter().any(|id| self.gone(*id)) {
            return;
        }
        let i = self.wal(voter as NodeId).expect("it is not gone");
        self.walk.w.stop(i);
        self.walk.lost.insert(i);
        self.count("voters lost by an answer");
        if by.last() == Some(&i) {
            self.count("origins lost by their answer");
        }
    }

    /// no answer without a warning came for the newest ring, or more than one of its voters is lost since. a ring of two bears no
    /// loss
    fn check_closed(&self) {
        // a voter that was behind can have what the lost one had, and then nothing is closed
        if self.whole() && !shut(self.history(), &self.logs()) {
            return;
        }
        let (epoch, _, before) = &self.covered;
        let lost = self.voters().into_iter().filter(|id| self.gone(*id));
        let since = lost.filter(|id| self.wal(*id).is_none_or(|i| !before.contains(&i)));
        assert!(
            *epoch != self.history().last().epoch || self.voters().len() == 2 || since.count() > 1,
            "8.3: closed, after {:?} and the loss of {:?}",
            self.walk.w.covered,
            self.walk.lost
        );
    }

    fn chaos(&mut self, ms: u64) {
        self.storm(ms);
        self.walk.end_faults();
    }

    fn storm(&mut self, ms: u64) {
        let end = self.walk.w.now + ms;
        let mut down = Vec::new();
        while self.walk.w.now < end {
            self.act();
            let learner = self.history().last().members.iter().any(|m| !m.voting);
            let before = self.faults();
            let i = self.walk.fault();
            if self.walk.rare(10) {
                self.walk.w.stray_links();
            }
            if self.walk.rare(300) {
                self.lose(i);
            }
            let new = (self.walk.w.procs.iter())
                .position(|p| p.running && p.cfg.base.current.members.is_empty() && !p.joined);
            if let Some(new) = new.filter(|_| self.walk.rare(30)) {
                // around its birth list, what it said, its join and its birth
                let records = self.walk.w.rng.below(6) as usize;
                self.walk.w.procs[new].crash = Some(records);
            }
            self.walk.w.step();
            self.hear_answers();
            self.walk.revive(&mut down);
            if learner {
                let faults = self.faults() - before;
                *self.walk.seen.entry(BESIDE_A_LEARNER).or_default() += faults;
            }
        }
    }

    /// why the cluster has no rest yet
    fn unrest(&self) -> Option<String> {
        let w = &self.walk.w;
        let last = self.history().last();
        let mut cursors = BTreeSet::new();
        for id in last.members.iter().map(|m| m.id) {
            let Some(p) = self.wal(id).map(|i| &w.procs[i]) else {
                return Some(format!("{id} has no wal"));
            };
            let open = p.core.retiring().iter().any(|(_, closed)| !closed);
            if !p.serves() || p.core.table() != (last, None) || open {
                return Some(format!("{id} waits, {:?}", p.core.retiring()));
            }
            if !p.core.has_quorum(w.now) {
                return Some(format!("{id} has no lease"));
            }
            // probe rollout would say no for ever
            let voter = self.voters().contains(&id);
            if voter && self.voters().len() > 1 && p.core.only_log() {
                return Some(format!("{id} takes its log for the only one"));
            }
            cursors.insert(p.next);
        }
        (cursors.len() > 1).then(|| format!("cursors {cursors:?}"))
    }

    /// of each voter that is not lost, by its disk and by the reports that came to it
    fn logs(&self) -> Logs {
        let w = &self.walk.w;
        let ids = self.history().states.iter().flat_map(voters).map(|m| m.id);
        let ids: BTreeSet<NodeId> = ids.filter(|id| !self.gone(*id)).collect();
        let log = |id: NodeId| {
            let i = self.wal(id).expect("it is not gone");
            let core = Process::core(&w.procs[i].cfg, &w.procs[i].dir);
            let (now, pending) = core.table();
            let told = w.bases.durable.iter().filter(|((to, from), _)| {
                // of the wal that the history names
                *to == i && self.wal(w.id(*from)) == Some(*from)
            });
            let log = Log {
                next: w.procs[i].next,
                base: core.base(),
                ring: pending.unwrap_or(now).ring,
                told: told.map(|((_, from), at)| (w.id(*from), *at)).collect(),
                decided: (w.procs[i].next..w.held_end(i, w.procs[i].next))
                    .filter(|slot| w.settled(i, *slot).is_some() || w.skipped_it(i, *slot))
                    .collect(),
            };
            (id, log)
        };
        ids.into_iter().map(log).collect()
    }

    /// as in the other walks of growth
    fn stays_shut(&mut self) {
        let masters = self.history().last().owners().map(|m| m.id);
        let masters = masters.filter(|id| !self.gone(*id));
        let masters: Vec<usize> = masters.filter_map(|id| self.wal(id)).collect();
        let probes: Vec<_> = masters.iter().map(|i| self.walk.w.send(*i)).collect();
        self.walk.w.run(1_000);
        let answers = &self.walk.w.answered;
        let answered = probes.iter().any(|id| answers.contains_key(id));
        assert!(shut(self.history(), &self.logs()) && !answered);
    }

    /// the lost voters go, the learners get a vote, and every member rests. else why the cluster stays closed: a
    /// decided ring has lost its majority, or an arbiter missed the ring
    fn finish(&mut self) -> Result<(), &'static str> {
        let end = self.walk.w.now + 30_000;
        while let Some(why) = self.unrest() {
            if !self.whole() {
                // a majority has lost its logs. the lease check has passed at each step
                self.walk.w.run(1_000);
                self.check_closed();
                return Err("closed, a majority of a ring has no log");
            }
            if self.walk.w.now >= end && shut(self.history(), &self.logs()) {
                self.stays_shut();
                self.check_closed();
                let raced = self.history().raced(&self.logs());
                return Err(if raced { RACED } else { SHUT });
            }
            let w = &self.walk.w;
            assert!(
                w.now < end,
                "o8: {why}, {}, {:?}\n{}",
                self.last,
                self.history().last(),
                w.describe()
            );
            let last = self.history().last().clone();
            // the removal of one can wait for that of another, so each of them has its turn
            let dead = voters(&last).map(|m| m.id).filter(|id| self.gone(*id));
            let dead: Vec<NodeId> = dead.collect();
            let dead = dead
                .get((w.now / 200) as usize % dead.len().max(1))
                .copied();
            let learner = last.members.iter().find(|m| !m.voting);
            if w.now >= self.next {
                self.next = w.now + 200;
                match (dead, learner) {
                    (Some(id), _) => self.order(remove(id)),
                    (None, Some(m)) => {
                        // one of them has the links
                        let mut disks = self.disks(m.id);
                        if disks.is_empty() {
                            disks.push(self.walk.w.process(m.id));
                        }
                        let disk = self.walk.one_of(&disks);
                        self.order(self.walk.w.promotion(disk));
                    }
                    (None, None) => {}
                }
            }
            self.walk.w.step();
        }
        Ok(())
    }
}

/// a cluster of this size is born, and sometimes another one beside it
fn begin(seed: u64, size: u8, salt: u64) -> Growth {
    let mut w = World::of(first_table(size, seed));
    let size = nodes(size);
    w.rng = Rng::new(!seed ^ salt);
    w.slow = [0, 10, 60][w.rng.below(3) as usize];
    w.serving.sign_ins = true;
    let first: Vec<usize> = (0..size.into()).collect();
    // another cluster with the same ids and other wals
    let beside = w.rng.below(6) == 0;
    if beside {
        let second: Vec<usize> = first.iter().map(|id| w.process(*id as NodeId)).collect();
        for i in &second {
            w.part_all(*i, &first);
        }
        w.born(&second);
    }
    w.born(&first);
    let lineage = w.procs[0].core.life().lineage.expect("a history");
    let next = w.now + w.rng.below(100);
    let ids = NodeId::from(size) + 1 + w.rng.below(3) as NodeId;
    let reckless = w.rng.below(8) == 0;
    let walk = Walk {
        w,
        voters: Vec::new(),
        lost: BTreeSet::new(),
        seen: Seen::from([("beside another history", usize::from(beside))]),
        stops: Rng::new(seed),
    };
    Growth {
        walk,
        lineage,
        orders: Orders::default(),
        next,
        ids,
        reckless,
        last: String::new(),
        trusts: seed % 8 == 5,
        covered: (0, 0, BTreeSet::new()),
    }
}

impl Growth {
    /// the end of a walk that came to rest: each member writes, and each has every answered write
    fn rest(&mut self) {
        let voters = self.voters().into_iter();
        let named = voters.map(|id| self.wal(id).expect("it rests"));
        self.walk.voters = named.collect();
        self.walk.settle();
        self.walk.w.check_rings();
        for i in self.walk.live() {
            self.walk.w.check_rest(i);
        }
        self.count("at rest");
    }
}

fn walk(seed: u64, size: u8) -> crate::growth::Seen {
    let mut g = begin(seed, size, 0x115);
    for _ in 0..2 {
        g.chaos(600);
        g.ids += 1;
    }
    g.walk.w.run(400);
    g.reckless = false;
    if let Err(closed) = g.finish() {
        g.count(closed);
    } else {
        g.rest();
    }
    let (grew, shrank, [pair, lone]) = crate::growth::steps(&g.history().states);
    let given_up = g.walk.w.procs.iter().filter(|p| p.core.stopped().is_some());
    let given_up = given_up.count();
    let mut seen = std::mem::take(&mut g.walk.seen);
    seen.extend(std::mem::take(&mut g.walk.w.judged));
    seen.extend(g.walk.w.bases.seen());
    seen.extend([
        ("walks", 1),
        ("promotions", grew),
        ("removals of a voter", shrank),
        ("a pair between two changes", usize::from(pair)),
        ("one master and an arbiter", usize::from(lone)),
        (
            "promotions of an arbiter",
            crate::growth::arbiters(&g.history().states),
        ),
        ("given up", given_up),
        ("writes", g.walk.w.answered.len()),
    ]);
    seen.into_iter().map(|(what, n)| (what, n as u64)).collect()
}

/// how often 10,000 walks have to meet what they are for: at least a tenth of what they met. 0: too rare for a floor
const FLOORS: [(&str, [u64; 4]); 45] = [
    ("promotions", [981, 1_199, 1_417, 1_563]),
    ("removals of a voter", [883, 967, 1_815, 2_259]),
    ("voters lost", [604, 597, 946, 1_168]),
    ("voters lost with an open ring", [15, 21, 45, 59]),
    ("answers without a warning", [3_622, 1_089, 1_852, 2_800]),
    ("voters lost by an answer", [45, 7, 10, 7]),
    ("origins lost by their answer", [15, 3, 5, 1]),
    ("second logs told", [8_385, 9_544, 18_380, 28_323]),
    ("a pair between two changes", [245, 637, 92, 10]),
    ("one master and an arbiter", [377, 8, 1, 0]),
    ("promotions of an arbiter", [45, 367, 390, 438]),
    ("cuts of an arbiter", [730, 184, 180, 142]),
    ("jumps of an arbiter", [47, 37, 17, 8]),
    ("refused: an arbiter begins too high", [151, 32, 77, 73]),
    ("refused: another voter hears it", [27, 78, 211, 313]),
    ("installs", [581, 1_057, 764, 553]),
    ("installs above the own promotion", [2, 6, 6, 6]),
    ("installs with a pending ring", [7, 27, 37, 29]),
    ("installs during a leave", [0, 3, 6, 4]),
    ("two disks before a promotion", [710, 887, 900, 902]),
    ("second processes of a voter", [2_503, 2_256, 2_504, 2_624]),
    ("a new node lost Birth", [142, 154, 159, 162]),
    ("a new node lost Said", [340, 396, 594, 756]),
    ("a new node lost Born", [149, 178, 177, 172]),
    ("a new node lost Joined", [34, 42, 52, 48]),
    ("crashes", [9_751, 10_839, 13_443, 15_546]),
    ("stops", [2_837, 2_786, 2_919, 3_050]),
    ("cuts", [2_417, 2_555, 3_090, 3_421]),
    ("refused: no majority", [584, 877, 759, 504]),
    ("refused: behind", [44, 108, 153, 179]),
    ("links up to a removed learner", [367, 629, 1_050, 1_545]),
    (BESIDE_A_LEARNER, [7_096, 9_196, 11_013, 12_592]),
    ("at rest", [965, 963, 985, 994]),
    (BESIDE_A_LOST, [1_400, 797, 1_107, 1_178]),
    ("closed, a majority of a ring has no log", [34, 37, 15, 5]),
    ("closed", [3_671, 4_456, 11_243, 18_520]),
    (
        "hellos between two histories",
        [20_960, 24_272, 47_708, 69_184],
    ),
    (STARTS, [4_217, 5_805, 7_957, 9_899]),
    (OPENED, [318, 577, 1_285, 1_914]),
    (LIGHT, [1_325, 2_465, 3_155, 3_644]),
    (INSTALLS, [96, 226, 48, 12]),
    (SIGN_INS, [497, 762, 983, 911]),
    (NEWER, [5_953, 6_631, 6_597, 6_435]),
    (STRAY_VOTES, [21_887, 31_137, 50_803, 59_207]),
    (
        "messages of another history on a link",
        [45_198, 43_827, 61_032, 69_385],
    ),
];

/// how often they may end shut: 1, 1, 0 and 0 of 9,900 walks did. the rule of the bound is that of growth.rs
const MOST: [(&str, [u64; 4]); 2] = [(SHUT, [8; 4]), (RACED, [8; 4])];

pub fn walks(size: u8, index: u64) {
    crate::walk_seeds("promotions", size, index, walk, &FLOORS, &MOST);
}

/// a learner kept its link to another process of the id of the only master, and got no base file
#[test]
fn fixed_red_seeds_of_promotions() {
    walk(4876, DUAL);
    // an answer that a loss is borne, and nobody else has the log
    walk(117, DUAL);
}

mod simulation_seeds_promotions {
    crate::grown_sizes!();
}
