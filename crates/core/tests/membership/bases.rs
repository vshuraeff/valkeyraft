//! rotations, cuts and base files of the processes. the oracle: the table of each process is the one that the
//! decided values give, and no two of them ever name two rings for a slot
use super::{Process, Record, World};
use crate::common::OLDER_ANSWER;
use crate::common::changes::{
    bears_a_loss, counts, judge_reply, open_rings, reported, table_at, with_wals,
};
use crate::common::targets::{is_witness, last_accept};
use std::collections::{BTreeMap, BTreeSet};
use valkeyraft_core::config::{ConfigBase, ConfigState, Member, Role};
use valkeyraft_core::peers::{PeerRecord, Wait};
use valkeyraft_core::{
    CheckpointGroup, Core, CoreConfig, Msg, WalRecord, hold, removable_segments,
};
use valkeyraft_proto::{Kind, Lineage, NodeId, Op, Slot, Value};

/// the first records of a segment but for the history, the birth list and what was said, which follow
#[derive(Clone, Debug)]
pub(super) struct Segment {
    /// how many the log had before it
    pub(super) votes: u64,
    /// the highest slot of an entry that the log had accepted before it, by its records
    accepted: Option<Slot>,
    group: CheckpointGroup,
    /// where the last offline recovery before it began a history
    recovery_next: Option<Slot>,
}

type Group = (valkeyraft_core::Checkpoint, Vec<ConfigState>);

impl Segment {
    /// whether it says joined, and born
    fn says(&self) -> (bool, bool) {
        let (head, _, open) = &self.group;
        let joined = |r: &WalRecord| matches!(r, WalRecord::Joined { .. });
        (open.iter().any(joined), head.born)
    }

    /// of the states that it names
    pub(super) fn epochs(&self) -> impl Iterator<Item = u32> {
        self.group.1.iter().map(|state| state.epoch)
    }

    /// the first one of the log gives the state, and of a later one the names are checked (c5)
    pub(super) fn read(
        self,
        first: bool,
        cfg: &mut CoreConfig,
        wal: &mut Vec<WalRecord>,
    ) -> Option<Group> {
        if first {
            cfg.recovery_next = self.recovery_next;
        }
        let (head, states, open) = self.group;
        let named = |r: &WalRecord| first || matches!(r, WalRecord::Named { .. });
        wal.extend(open.into_iter().filter(named));
        first.then_some((head, states))
    }
}

#[derive(Clone)]
struct File {
    config: ConfigBase,
    t_eff: Option<u64>,
}

#[derive(Default)]
pub(super) struct Bases {
    files: BTreeMap<usize, File>,
    /// the lowest slot of a file that helps, and who said that it has one
    wants: BTreeMap<usize, (Slot, Vec<(NodeId, Slot)>)>,
    rings: BTreeMap<(Lineage, Slot), u32>,
    /// the highest slot below which all is on a disk, as a process has heard it from the one with that disk
    pub(super) durable: BTreeMap<(usize, usize), Slot>,
    /// the voters that each process knew last, with the removed ones that it did not let go, and those that it did
    voters: BTreeMap<usize, (BTreeSet<NodeId>, BTreeSet<NodeId>)>,
    /// how many times a process let one go
    closed: usize,
    pub(super) installs: usize,
    cuts: usize,
    arbiter_cuts: usize,
    jumps: usize,
    /// how many answers to an arbiter were older than one before
    pub(super) older: usize,
    removed: usize,
}

impl Bases {
    /// what it has heard and concluded ends with the run
    pub(super) fn forget(&mut self, i: usize) {
        self.durable.retain(|(to, _), _| *to != i);
        self.voters.remove(&i);
    }

    /// a log that begins above slot 0 has a base file and begins with a group, as a restore writes it
    pub(super) fn first_records(&mut self, i: usize, cfg: &CoreConfig) -> Vec<Record> {
        self.files.remove(&i);
        if cfg.base.at == 0 {
            return Vec::new();
        }
        let mut group = Core::new(cfg.clone()).checkpoint();
        group.0.base_t_eff = Some(0);
        let (config, t_eff) = (cfg.base.clone(), Some(0));
        self.files.insert(i, File { config, t_eff });
        vec![Record::Segment(Box::new(Segment {
            votes: 0,
            accepted: None,
            group,
            recovery_next: None,
        }))]
    }

    pub(super) fn show(&self, i: usize, core: &mut Core) {
        // a crash can lose the record of the install that brought the file, and then the file waits
        let file = self.files.get(&i).map(|file| file.config.at);
        // a file from before a recovery is of the older history, and only its own node may use it
        let first = core.birth().map_or(0, |birth| birth.first.start);
        core.set_have(file.filter(|at| (first..=core.cursor()).contains(at)));
    }

    pub(super) fn want(&mut self, i: usize, lowest: Slot, donors: Vec<(NodeId, Slot)>) {
        self.wants.insert(i, (lowest, donors));
    }

    pub(super) fn heard(&mut self, by_from: (usize, usize), durable: Slot) {
        let known = self.durable.entry(by_from).or_default();
        *known = durable.max(*known);
    }

    /// what the process i has heard of the disk of j
    pub(super) fn told(&self, i: usize, j: usize) -> Slot {
        self.durable.get(&(i, j)).copied().unwrap_or(0)
    }

    pub(super) fn seen(&self) -> [(&'static str, usize); 7] {
        [
            ("closed", self.closed),
            ("installs", self.installs),
            ("cuts", self.cuts),
            ("cuts of an arbiter", self.arbiter_cuts),
            ("jumps of an arbiter", self.jumps),
            (OLDER_ANSWER, self.older),
            ("segments removed", self.removed),
        ]
    }
}

/// whether the first group of a log or a record behind it says joined, and born
pub(super) fn on_disk(dir: &[Record]) -> (bool, bool) {
    let (mut joined, mut born) = match dir.first() {
        Some(Record::Segment(segment)) => segment.says(),
        _ => (false, false),
    };
    for record in dir {
        joined |= matches!(record, Record::Wal(WalRecord::Joined { .. }));
        born |= matches!(
            record,
            Record::Wal(WalRecord::Born | WalRecord::Recovery(_))
        );
    }
    (joined, born)
}

/// the last base that this log names. it never goes back
pub(super) fn base_on_disk(dir: &[Record]) -> Slot {
    let bases = dir.iter().filter_map(|record| match record {
        Record::Segment(segment) => Some(segment.group.0.base),
        Record::Wal(WalRecord::Base { base, .. }) => Some(*base),
        _ => None,
    });
    bases.max().unwrap_or(0)
}

/// the records of a log, and the highest entry that the part before them accepted
fn log(dir: &[Record]) -> (impl Iterator<Item = &WalRecord>, Option<Slot>) {
    let (open, cut) = match dir.first() {
        Some(Record::Segment(segment)) => (&segment.group.2[..], segment.accepted),
        _ => (&[][..], None),
    };
    let behind = dir.iter().filter_map(|record| match record {
        Record::Wal(record) => Some(record),
        _ => None,
    });
    (open.iter().chain(behind), cut)
}

/// the highest slot of an entry that a process with this log has ever accepted
pub(super) fn accepted(dir: &[Record]) -> Option<Slot> {
    let (log, cut) = log(dir);
    last_accept(log).max(cut)
}

fn fence(dir: &[Record]) -> Option<Slot> {
    let fences = log(dir).0.filter_map(|record| match record {
        WalRecord::Joined { fence, .. } => Some(*fence),
        _ => None,
    });
    fences.last()
}

/// a8: whether a process with this log that has delivered all below `next` is a witness
pub(super) fn witnesses(dir: &[Record], next: Slot) -> bool {
    is_witness(fence(dir), next, || accepted(dir))
}

/// the last offline recovery that this log holds, or that its first group knows of
fn recovery(dir: &[Record]) -> Option<(usize, Slot)> {
    let mut records = dir.iter().enumerate().rev();
    records.find_map(|(at, record)| match record {
        Record::Wal(WalRecord::Recovery(recovery)) => Some((at, recovery.next)),
        Record::Segment(segment) if at == 0 => Some((0, segment.recovery_next?)),
        _ => None,
    })
}

fn recovered(cfg: &CoreConfig, dir: &[Record]) -> CheckpointGroup {
    let mut core = Process::core(cfg, dir);
    core.drain();
    core.checkpoint()
}

impl World {
    /// by the values that any process of the history delivered, all states of the changes below the slot
    /// what the changes below this slot give
    fn states(&self, lineage: Lineage, below: Slot) -> &[ConfigState] {
        let states = &self.histories[&lineage].states;
        let known = table_at(states, below).newest().epoch - states[0].epoch;
        &states[..=known as usize]
    }

    /// "configuration at a base": right after a start, an install, a cut or a rotation
    pub(super) fn check_table(&mut self, i: usize) {
        let core = &self.procs[i].core;
        let (base, cursor) = (core.base(), core.cursor());
        let Some(lineage) = core.life().lineage else {
            return;
        };
        if !self.procs[i].running || core.table_wait().is_some() {
            return;
        }
        let states = self.states(lineage, cursor).to_vec();
        let core = &self.procs[i].core;
        for at in [base, cursor] {
            assert_eq!(core.config_at(at), table_at(&states, at), "process {i}");
        }
        self.check_recovered(i, lineage);
        let core = &self.procs[i].core;
        let kept = core.checkpoint().1;
        assert!(
            kept.iter().all(|s| states.contains(s)),
            "process {i} keeps {kept:?}"
        );
        // an install leaves out states below its base, and none above it
        let first = kept
            .iter()
            .rfind(|s| s.start <= base)
            .expect("one in force");
        let newest = kept[kept.len() - 1].epoch;
        let above = |s: &&ConfigState| (first.epoch..=newest).contains(&s.epoch);
        assert!(kept.iter().filter(above).eq(states.iter().filter(above)));
    }

    /// a history that an offline recovery began: below its first slot no other log is proof of it, and a voter of an
    /// older ring is no concern of it
    fn check_recovered(&self, i: usize, lineage: Lineage) {
        let (core, birth) = (&self.procs[i].core, &self.births[&lineage]);
        let first = birth.first.start;
        let survivor = birth
            .uids
            .iter()
            .any(|(_, uid)| *uid == self.procs[i].cfg.uid);
        assert!(
            survivor || core.base() >= first,
            "process {i} has a table at {}, and its history begins at {first}",
            core.base()
        );
        if self.recovered.contains(&lineage) {
            let states = &self.histories[&lineage].states;
            for (id, _) in core.retiring() {
                let votes = |s: &ConfigState| s.voters().any(|m| m.id == id);
                let last = states.iter().rposition(votes).expect("it had a vote");
                assert!(
                    states[last + 1].start > first,
                    "process {i} still knows voter {id} of the older history"
                );
            }
        }
    }

    /// 6.6: a process lets a removed voter go when each voter of the newest ring has told it that all slots below the
    /// end of the old ring are on its disk. the voter is the wal that the history names, and no other one of its id
    pub(super) fn check_retired(&mut self, i: usize) {
        let core = &self.procs[i].core;
        if !self.procs[i].running || core.table_wait().is_some() {
            return;
        }
        let (current, pending) = core.table();
        let voters = [Some(current), pending].into_iter().flatten();
        let voters = voters.flat_map(ConfigState::voters).map(|m| m.id);
        let (closed, open): (Vec<_>, Vec<_>) = core.retiring().into_iter().partition(|r| r.1);
        let ids = |of: Vec<(NodeId, bool)>| of.into_iter().map(|(id, _)| id);
        let now: BTreeSet<NodeId> = voters.chain(ids(open)).collect();
        let closed: BTreeSet<NodeId> = ids(closed).collect();
        let before = self.bases.voters.insert(i, (now.clone(), closed.clone()));
        let before = before.unwrap_or_default();
        // at once, also when it is a voter of the ring in force yet, or when no list named it here before
        let gone = &(&before.0 | &closed) - &(&(&now - &closed) | &before.1);
        let Some(lineage) = core.life().lineage.filter(|_| !gone.is_empty()) else {
            return;
        };
        let cursor = core.cursor();
        let first = core.birth().expect("a birth list").uids.clone();
        let states = self.states(lineage, cursor).to_vec();
        let newest = table_at(&states, cursor).newest().clone();
        for id in gone {
            let votes = |s: &ConfigState| s.voters().any(|m| m.id == id);
            // an older copy of the directory begins before its promotion
            let Some(last) = states.iter().rposition(votes) else {
                continue;
            };
            let end = states[last + 1].start;
            let me = self.procs[i].cfg.me;
            for voter in newest.voters().filter(|m| m.id != me) {
                let listed = first.iter().find(|(id, _)| *id == voter.id);
                let uid = voter.uid.or(listed.map(|(_, uid)| *uid));
                let named = self.procs.iter().position(|p| Some(p.cfg.uid) == uid);
                let held = named.and_then(|j| self.bases.durable.get(&(i, j))).copied();
                assert!(
                    held >= Some(end),
                    "process {i} let node {id} go, and {uid:?} holds {held:?} of {end}"
                );
            }
            self.bases.closed += 1;
        }
    }

    /// r14: two nodes that hold the same slot never use two tables for it
    pub(super) fn name_rings(&mut self, i: usize, msg: &Msg) {
        let (from, to, ring) = match msg {
            Msg::Propose { slot, ring, .. } => (*slot, slot + 1, *ring),
            Msg::Prepare { from, to, ring, .. } | Msg::Accept { from, to, ring, .. } => {
                (*from, *to, *ring)
            }
            _ => return,
        };
        let lineage = self.procs[i].core.life().lineage.expect("a history");
        for slot in from..to {
            let known = self.bases.rings.entry((lineage, slot)).or_insert(ring);
            assert_eq!(*known, ring, "process {i} at slot {slot}");
        }
    }

    pub(super) fn check_rings(&mut self) {
        let logs = self.procs.iter().filter_map(|p| p.core.life().lineage);
        for lineage in logs.collect::<BTreeSet<_>>() {
            let same = self.procs.iter().map(|p| &p.core);
            let same = same.filter(|core| core.life().lineage == Some(lineage));
            let top = same.map(Core::cursor).max().expect("one of them");
            let states = self.states(lineage, top).to_vec();
            let all = (lineage, 0)..(lineage, top);
            for ((_, slot), ring) in self.bases.rings.range(all) {
                assert_eq!(table_at(&states, *slot).current.ring, *ring, "slot {slot}");
            }
        }
    }

    /// the slot below which the log of a wal has all, read again from its directory
    fn whole(&self, uid: u64) -> Slot {
        let disk = self.procs.iter().find(|p| p.cfg.uid == uid);
        let disk = disk.expect("the wal of a voter");
        Process::core(&disk.cfg, &disk.dir).cursor()
    }

    /// arbiter i is about to write a base above its first one. each master of the open rings holds all below it on its
    /// disk (common/changes.rs). a jump goes by the answer that it waited for: a report of each master of the newest state
    /// there came to it, of the wal that this state or the birth names
    pub(super) fn check_forgotten(&mut self, i: usize, base: Slot, jump: bool) {
        let answer = self.procs[i].answer.take_if(|_| jump);
        let p = &self.procs[i];
        let lineage = p.core.life().lineage.expect("a history");
        // a recovery keeps the states before it, and closes their rings
        let (states, first) = (
            &self.histories[&lineage].states,
            &self.births[&lineage].first,
        );
        let states = &states[states.partition_point(|s| s.epoch < first.epoch)..];
        let named = |id| self.named(lineage, id).expect("the wal of a voter");
        let of = |m: &Member| m.uid.or_else(|| self.births[&lineage].uid(m.id));
        let mut hold = Vec::new();
        if jump {
            let answer = answer.expect("no jump without an answer");
            assert_eq!(
                answer.log.at, base,
                "arbiter {i} jumps to no base of an answer"
            );
            // the newest state in hand: an answer can come from a node that is behind
            let own = table_at(states, p.next).newest().epoch;
            let known = own.max(p.told).max(answer.now.newest().epoch);
            let now = &states[(known - states[0].epoch) as usize];
            for master in now.owners() {
                let uid = of(master).expect("the wal of a voter");
                // a voter there passes a report on, and no other wal of its id. one that this state removes does so too, while
                // the state before it is in force at the base
                let before = states.iter().filter(|s| s.epoch + 1 == now.epoch);
                let before = before.filter(|_| now.start > base);
                let givers = now.voters().chain(before.flat_map(ConfigState::voters));
                let words = givers.filter_map(|m| {
                    let word = self.word(i, lineage, m.id)?;
                    (word.is_heard(false) && Some(word.uid) == of(m)).then_some(word)
                });
                let said = p.said.get(&master.id).copied();
                assert!(
                    reported(said, words, (master.id, base), |of| of == uid),
                    "arbiter {i} jumps to {base} without a report of wal {uid}"
                );
                hold.push((master.id, uid));
            }
        } else {
            let open = open_rings(states, p.next, |id, end| self.whole(named(id)) >= end);
            let votes = |ring: &ConfigState| ring.voters().any(|m| m.id == p.cfg.me);
            let voted = open.iter().any(votes);
            for ring in &open {
                for m in ring.members.iter().filter(|m| m.kind == Kind::Data) {
                    let word = self.word(i, lineage, m.id).filter(|w| w.is_heard(true));
                    if !counts(m, voted, word.as_ref(), p.next, ring.lead) {
                        continue;
                    }
                    let uid = m.voting.then(|| named(m.id));
                    let uid = uid.or(word.map(|w| w.uid));
                    hold.push((m.id, uid.expect("a voter, or it is heard")));
                }
            }
        }
        for (id, uid) in hold {
            let has = self.whole(uid);
            assert!(
                has >= base,
                "arbiter {i} forgets its votes below {base}, and {id} has all below {has}"
            );
        }
        self.bases.jumps += usize::from(jump);
        self.bases.arbiter_cuts += usize::from(!jump);
    }

    /// section 12, the answer to a promotion: process i would give it now for the first time, and it is right
    pub(super) fn check_reply(&mut self, i: usize) {
        let p = &self.procs[i];
        let Some(lineage) = p.core.life().lineage.filter(|_| p.serves()) else {
            return;
        };
        let history = &self.histories[&lineage];
        let waits = |m: &Member| m.uid.is_some_and(|uid| !self.replied.contains(&uid));
        if self.arbiter(i) || !history.last().voters().any(waits) {
            return;
        }
        let table = table_at(&history.states, p.next);
        let named = with_wals(table.clone(), |id| self.births[&lineage].uid(id));
        let mut replied = Vec::new();
        for new in table.newest().voters().filter(|m| waits(m)) {
            if table.newest().owners().all(|m| m.id != p.cfg.me)
                || p.core.promote_covered(new.id).is_err()
            {
                continue;
            }
            let uid = new.uid.expect("it waits");
            let (_, state) = history.promotion(new.id, uid).expect("a voter");
            let own = (p.cfg.me, p.next, state.start);
            let word = |id| self.word(i, lineage, id);
            let said = |id| p.said.get(&id).copied();
            for (of, at) in judge_reply(&named, own, word, said, new.id) {
                let has = self.whole(self.named(lineage, of).expect("the wal of a voter"));
                assert!(
                    has >= at,
                    "{i} answers for {}, and {of} has all below {has}",
                    new.id
                );
            }
            let on_disk = |id| self.whole(self.named(lineage, id).expect("the wal of a voter"));
            assert!(
                bears_a_loss(table.newest(), (p.cfg.me, state.start), on_disk),
                "8.3: {i} answers for {}, and nobody else has all below {}",
                new.id,
                state.start
            );
            replied.push(uid);
        }
        *self.judged.entry("promotions answered").or_default() += replied.len();
        self.replied.extend(replied);
    }

    /// section 12: the first `+OK` without a warning that process i gives for the change that made the newest state, beside an
    /// arbiter, and it is right
    pub(super) fn check_covered(&mut self, i: usize) {
        let p = &self.procs[i];
        let Some(lineage) = p.core.life().lineage.filter(|_| p.serves()) else {
            return;
        };
        let last = self.histories[&lineage].last();
        let known = self.covered.as_ref();
        let known = known.filter(|(of, epoch, _)| (*of, *epoch) == (lineage, last.epoch));
        if last.epoch == self.births[&lineage].first.epoch
            || known.is_some_and(|(.., by)| by.contains(&i))
            || last.owners().all(|m| m.id != p.cfg.me)
        {
            return;
        }
        let mut arbiters = last.voters().filter(|m| m.kind == Kind::Arbiter);
        let word = arbiters.next().and_then(|m| self.word(i, lineage, m.id));
        let has_it = word.is_some_and(|w| w.is_heard(false) && w.beat.epoch >= last.epoch);
        if !has_it || p.core.table() != (last, None) || p.core.uncovered().is_some() {
            return;
        }
        let on_disk = |id| self.whole(self.named(lineage, id).expect("the wal of a voter"));
        // a ring of two bears no loss, whoever holds what
        let two = last.voters().count() == 2;
        assert!(
            two || bears_a_loss(last, (p.cfg.me, last.ring_start), on_disk),
            "8.3: {i} gives no warning, and nobody else has all below {}",
            last.ring_start
        );
        let mut by = known.map(|(.., by)| by.clone()).unwrap_or_default();
        by.push(i);
        self.covered = Some((lineage, last.epoch, by));
        *self.judged.entry("answers without a warning").or_default() += 1;
    }

    /// probe rollout says yes at process i only while another voter has all below the start of the ring at the cursor
    pub(super) fn check_only_log(&mut self, i: usize) {
        let p = &self.procs[i];
        let Some(lineage) = p.core.life().lineage.filter(|_| p.serves()) else {
            return;
        };
        let (me, ring) = (p.cfg.me, self.histories[&lineage].at(p.next));
        let known = self.second.get(&i) == Some(&(lineage, ring.ring_start));
        // the loss of a voter that is alone ends the cluster in any case
        let alone = ring.voters().count() == 1;
        if known || alone || ring.voters().all(|m| m.id != me) || p.core.only_log() {
            return;
        }
        let at = ring.ring_start;
        let on_disk = |id| self.whole(self.named(lineage, id).expect("the wal of a voter"));
        let mut others = ring.voters().map(|m| m.id).filter(|id| *id != me);
        assert!(
            others.any(|id| on_disk(id) >= at),
            "8.3: {i} says that another one has all below {at}"
        );
        self.second.insert(i, (lineage, at));
        *self.judged.entry("second logs told").or_default() += 1;
    }

    /// the logs of these processes begin at the slot, and they forget what they heard
    fn cut_at(&mut self, ids: &[usize], at: Slot) {
        for &i in ids {
            self.rotate(i);
            let core = &self.procs[i].core;
            let (config, t_eff) = (core.config_at(at), core.t_eff_at(at - 1));
            self.bases.files.insert(i, File { config, t_eff });
            self.cut_log(i);
            assert_eq!(self.procs[i].core.base(), at);
            self.restart(i);
        }
    }

    /// a base file of what this process has delivered
    pub(super) fn take(&mut self, i: usize) {
        if self.arbiter(i) {
            return;
        }
        let core = &mut self.procs[i].core;
        let (base, cursor) = (core.base(), core.cursor());
        if cursor > base {
            let (config, t_eff) = (core.config_at(cursor), core.t_eff_at(cursor - 1));
            core.set_have(Some(cursor));
            self.bases.files.insert(i, File { config, t_eff });
        }
    }

    pub(super) fn rotate(&mut self, i: usize) {
        let p = &mut self.procs[i];
        let (votes, group) = (p.votes(), p.core.checkpoint());
        assert!(recovered(&p.cfg, &p.dir) == group, "ll3 on process {i}");
        let accepted = accepted(&p.dir);
        assert_eq!(group.0.max_accepted, accepted, "the head of process {i}");
        let recovery = recovery(&p.dir);
        let mut notes: Vec<PeerRecord> = Vec::new();
        for record in &p.dir[recovery.map_or(0, |(at, _)| at)..] {
            match record {
                Record::Note(note) if !notes.contains(note) => notes.push(note.clone()),
                _ => {}
            }
        }
        // the record of a recovery stands for it, and that one can go with its segment
        let birth = p.core.birth().cloned().map(PeerRecord::Birth);
        notes.extend(birth.filter(|birth| !notes.contains(birth)));
        let segment = [Record::Segment(Box::new(Segment {
            votes,
            accepted,
            group,
            recovery_next: recovery.map(|(_, next)| next),
        }))];
        assert_eq!(fence(&segment), fence(&p.dir), "the head of process {i}");
        p.dir.extend(segment);
        p.dir.extend(p.core.life().lineage.map(Record::History));
        p.dir.extend(notes.into_iter().map(Record::Note));
    }

    /// the base goes up to the file, and the segments go that nothing needs any more
    pub(super) fn cut_log(&mut self, i: usize) {
        let arbiter = self.arbiter(i);
        let core = &mut self.procs[i].core;
        let old = core.base();
        let above = old + 1..=core.cursor();
        let file = self.bases.files.get(&i);
        if arbiter {
            core.trim_arbiter();
        } else if let Some(file) = file.filter(|file| above.contains(&file.config.at)) {
            core.trim(file.config.at, file.t_eff);
        }
        if core.base() == old {
            return;
        }
        self.bases.cuts += 1;
        self.flush(i);
        if !self.procs[i].running {
            return;
        }
        let p = &mut self.procs[i];
        let begins = |(at, r): (usize, &Record)| match r {
            Record::Segment(segment) => Some((at, segment.group.2.clone())),
            _ => None,
        };
        let begins: Vec<_> = p.dir.iter().enumerate().filter_map(begins).collect();
        // the first one has no group on a node that began with the cluster
        let first = begins.first().is_none_or(|(at, _)| *at > 0);
        let starts = first.then_some(0).into_iter();
        let starts: Vec<usize> = starts.chain(begins.iter().map(|(at, _)| *at)).collect();
        let holds = starts.windows(2).map(|ends| {
            let decided = p.dir[ends[0]..ends[1]].iter().filter_map(|r| match r {
                Record::Wal(WalRecord::Decided { values }) => values.iter().map(|(s, _)| *s).max(),
                Record::Wal(WalRecord::Noops { to, .. }) => to.checked_sub(1),
                _ => None,
            });
            let (_, open) = begins
                .iter()
                .find(|(at, _)| *at == ends[1])
                .expect("it begins there");
            hold(decided.max(), open)
        });
        let gone = removable_segments(holds, p.core.base());
        let whole = recovered(&p.cfg, &p.dir);
        p.dir.drain(..starts[gone]);
        assert!(recovered(&p.cfg, &p.dir) == whole, "ll3 on process {i}");
        self.bases.removed += gone;
        self.check_table(i);
    }

    pub(super) fn keep_house(&mut self, i: usize) {
        if self.procs[i].core.table_wait().is_some() {
            return;
        }
        if self.rng.below(2) == 0 {
            self.take(i);
        }
        if self.rng.below(2) == 0 {
            self.rotate(i);
        }
        if self.rng.below(2) == 0 {
            self.cut_log(i);
        }
    }

    /// each node that asked takes the file of one that has said that it has one
    pub(super) fn install_files(&mut self) {
        for (i, (lowest, donors)) in std::mem::take(&mut self.bases.wants) {
            let p = &self.procs[i];
            let linked = donors.iter().filter_map(|(id, _)| p.links.get(id));
            let files = linked.filter_map(|(from, _)| self.bases.files.get(from));
            let Some(file) = files.max_by_key(|file| file.config.at).cloned() else {
                self.offer(i, lowest);
                continue;
            };
            let at = file.config.at;
            assert!(
                at >= lowest,
                "process {i} asked for {lowest}, and {at} was there"
            );
            if !p.running || p.core.stopped().is_some() || at <= p.core.cursor() {
                continue;
            }
            self.install(i, file);
        }
    }

    /// a learner of a recovered history gets no table from the log. a member that it asks takes a file for it, as the
    /// server does
    fn offer(&mut self, i: usize, lowest: Slot) {
        let p = &self.procs[i];
        let ours = p.core.life().lineage;
        if ours.is_none_or(|of| !self.recovered.contains(&of)) {
            return;
        }
        let has = |j: &usize| {
            let core = &self.procs[*j].core;
            core.life().lineage == ours && core.role() == Role::Member && core.cursor() >= lowest
        };
        let donor = p.links.values().map(|(to, _)| *to).find(has);
        if let Some(donor) = donor {
            self.take(donor);
        }
    }

    fn install(&mut self, i: usize, file: File) {
        let at = file.config.at;
        let p = &self.procs[i];
        let history = &self.histories[&p.core.life().lineage.expect("a history")];
        let promotion = history.promotion(p.cfg.me, p.cfg.uid);
        let passes = promotion.is_some_and(|(slot, _)| (p.next..at).contains(&slot));
        for (what, met) in [
            ("installs above the own promotion", passes),
            (
                "installs with a pending ring",
                file.config.pending.is_some(),
            ),
            ("installs during a leave", p.leaving),
        ] {
            *self.judged.entry(what).or_default() += usize::from(met);
        }
        // no delivery: the lease counts nobody by a promotion that comes with the file
        if file.config.newest().decided_at() >= Some(p.next) {
            self.procs[i].promoted = None;
        }
        self.installs(i);
        let core = &mut self.procs[i].core;
        core.install(self.now, file.config.clone(), file.t_eff);
        core.set_have(Some(at));
        core.on_local_applied(at - 1);
        self.procs[i].next = at;
        self.bases.files.insert(i, file);
        self.bases.installs += 1;
        self.flush(i);
        self.installed(i);
        self.check_table(i);
        // before a message can bring what is missing
        self.check_retired(i);
    }

    /// the process stops, and starts with an empty log of this first state
    fn begin(&mut self, i: usize, first: &ConfigBase) {
        self.stop(i);
        let p = &mut self.procs[i];
        p.cfg.base = first.clone();
        p.dir = self.bases.first_records(i, &p.cfg);
        self.start(i);
    }
}

/// c5, a12: with one voter down each open slot needs both others. each of the two rotates, and the segment that
/// held its join, its birth and its list goes, while a slot is open between them
#[test]
fn an_open_slot_outlives_the_segment_that_held_the_birth() {
    let mut w = World::new(3);
    w.born(&[0, 1, 2]);
    w.write(0, &[0, 1, 2]);
    for i in [0, 1] {
        w.rotate(i);
    }
    w.write(2, &[0, 1, 2]);
    w.write(1, &[0, 1, 2]);
    w.stop(2);
    let vote: super::Lose = |msg| matches!(msg, Msg::Accepted { .. });
    w.mute.extend([(0, 1, vote), (1, 0, vote)]);
    let id = w.send(0);
    let open = |w: &World| w.accepted(1, |v| matches!(v, Value::Entry(e) if e.id == id));
    w.until("no vote", open);
    for i in [0, 1] {
        w.rotate(i);
        w.take(i);
        w.cut_log(i);
        let first =
            |r: &Record| matches!(r, Record::Wal(WalRecord::Joined { .. } | WalRecord::Born));
        assert!(
            !w.procs[i].dir.iter().any(first),
            "the first segment is there"
        );
        assert!(matches!(w.procs[i].dir[0], Record::Segment(_)));
    }
    assert!(!w.answered.contains_key(&id));
    for i in [0, 1] {
        w.stop(i);
    }
    w.heal();
    for i in [0, 1] {
        w.start(i);
        let p = &w.procs[i];
        let said = [0, 1, 2].map(|id| id == i as NodeId || p.core.said(id) == Some(true));
        assert!(p.serves() && p.list() == Some(vec![100, 101, 102]) && said == [true; 3]);
    }
    let of = |w: &World| {
        let entry = |v: &Value| matches!(v, Value::Entry(e) if e.id == id);
        [0, 1].iter().all(|i| w.procs[*i].known.values().any(entry))
    };
    w.until("the slot stays open", of);
    w.write(1, &[0, 1]);
}

/// 6.4 and 4.3: three changes lie below the base of every node. a new one is added, takes a file, learns, and
/// votes from its promotion on
#[test]
fn a_new_node_comes_to_a_cut_log() {
    let mut w = World::new(3);
    w.born(&[0, 1, 2]);
    for id in [0, 1, 2] {
        let addr = format!("m{id}:1");
        w.order(0, Op::SetAddr { id, addr }, &[0, 1, 2]);
    }
    w.write(0, &[0, 1, 2]);
    let d = w.process(3);
    w.add(0, d, &[0, 1, 2]);
    w.until("the learner is behind", |w| {
        w.procs[d].next == w.procs[0].next
    });
    for i in [0, 1, 2, d] {
        w.rotate(i);
        w.take(i);
        w.cut_log(i);
    }
    // one more that comes after the cut
    let e = w.process(4);
    w.add(0, e, &[0, 1, 2]);
    w.until("no file came", |w| w.procs[e].core.base() > 0);
    assert!(w.bases.installs > 0);
    assert_eq!(w.procs[e].core.role(), Role::Learner);
    let addr = "m0:2".to_owned();
    w.order(0, Op::SetAddr { id: 0, addr }, &[0, 1, 2, e]);
    assert!(!w.procs[e].joined);
    w.promote(0, e, &[0, 1, 2, e]);
    let start = w.table(0).ring_start;
    assert_eq!(w.procs[e].core.fence(), Some(start));
    // the ring of four needs it now
    w.stop(1);
    w.write(e, &[0, 2, e]);
    w.restart(e);
    w.write(e, &[0, 2, e]);
    w.check_rings();
}

/// a12: the log of the cluster is cut, so a new node has the birth list before it has a table. the list does not name a
/// voter of a promotion, and a second process of that one has the link. it is empty, or it was a guest of a member
/// before the promotion: then it has the history too, and waits for a table for ever
#[test]
fn a_new_node_with_a_birth_list_finds_a_promoted_voter() {
    for (kind, history) in [Kind::Data, Kind::Arbiter]
        .into_iter()
        .flat_map(|kind| [(kind, false), (kind, true)])
    {
        let mut w = World::new(2);
        w.born(&[0, 1]);
        w.write(0, &[0, 1]);
        for i in [0, 1] {
            w.rotate(i);
            w.take(i);
            w.cut_log(i);
            assert!(w.procs[i].core.base() > 0);
        }
        let voter = w.process(2);
        let addr = "n2:1".into();
        w.order(0, Op::Add { id: 2, addr, kind }, &[0, 1]);
        w.until("no table", |w| w.procs[voter].core.table_wait().is_none());
        let second = w.process(2);
        w.part(second, 0);
        if history {
            w.part(voter, 1);
            w.until("no list", |w| w.has_list(second).is_some());
            w.together(voter, &[1]);
        }
        w.part_all(second, &[0, 1]);
        w.promote(0, voter, &[0, 1, voter]);

        let new = w.process(3);
        w.part_all(new, &[0, 1, voter]);
        let (addr, kind) = ("n3:1".into(), Kind::Data);
        w.order(0, Op::Add { id: 3, addr, kind }, &[0, 1, voter]);
        w.together(new, &[1]);
        w.until("no list", |w| w.has_list(new).is_some());
        w.part(new, 1);
        w.until("no link", |w| w.linked(new, second));
        assert_eq!(w.procs[second].core.life().lineage.is_some(), history);
        assert!(w.procs[new].core.table_wait().is_some());
        w.together(new, &[voter]);
        w.until("the second process keeps the link", |w| {
            w.linked(new, voter)
        });
        w.run(1_000);
        assert!(w.linked(new, voter));
        w.together(new, &[1]);
        w.until("no table", |w| w.procs[new].core.role() == Role::Learner);
    }
}

/// a12: a learner takes a file above its own promotion, and the power fails after so many of the records of the
/// install. what it says from then on is on its disk. the hello of a voter tells of the birth, so a log has `Born`
/// before that. here the record is taken out and no voter is linked, so the install has to write both
fn install_above_the_promotion(records: usize) {
    let mut w = World::new(3);
    let old = [0, 1, 2];
    w.born(&old);
    let e = w.process(3);
    w.part_all(e, &old);
    let (id, addr, kind) = (3, "n3:1".into(), Kind::Data);
    w.order(0, Op::Add { id, addr, kind }, &old);
    let cut = |w: &mut World| {
        w.write(0, &old);
        for i in old {
            w.rotate(i);
            w.take(i);
            w.cut_log(i);
        }
    };
    cut(&mut w);
    // its base lies above the change that added it
    w.heal();
    w.until("no file", |w| w.procs[e].core.role() == Role::Learner);
    w.run(100);
    w.mute.extend(old.map(|i| (i, e, super::ALL)));
    w.order(0, w.promotion(e), &old);
    w.part_all(e, &old);
    w.stop(e);
    let born = |r: &mut Record| matches!(r, Record::Wal(WalRecord::Born));
    assert_eq!(w.procs[e].dir.extract_if(.., born).count(), 1);
    w.start(e);
    assert_eq!((w.procs[e].joined, w.procs[e].born), (false, false));
    cut(&mut w);
    let file = w.bases.files[&0].clone();
    assert!(file.config.at > w.table(0).ring_start);
    w.procs[e].crash = Some(records);
    w.install(e, file);
    w.stop(e);
    let wrote = (w.procs[e].joined, w.procs[e].born);
    w.start(e);
    w.run(100);
    w.heal();
    w.until("no vote", |w| w.procs[e].serves());
    // the ring of four needs it
    w.stop(1);
    w.write(e, &[0, 2, e]);
    w.check_rings();
    assert_eq!(wrote, (false, records > 1));
}

#[test]
fn a_crash_between_a_base_and_born_is_made_good() {
    install_above_the_promotion(1);
}

#[test]
fn a_crash_between_born_and_joined_is_made_good() {
    install_above_the_promotion(2);
}

/// 6.6: node 1 has heard from a learner that all of the old ring is on its disk. then a promotion names another wal
/// of that id. node 1 knows nothing of the disk of that one, so the removed node 2 may not go yet
#[test]
fn a_removed_voter_waits_for_the_disk_that_a_promotion_names() {
    let mut w = World::new(3);
    w.born(&[0, 1, 2]);
    let c = w.process(3);
    w.add(0, c, &[0, 1, 2]);
    // what node 0 holds is not heard for some time, so the ring stays open that long
    w.mute.push((0, 1, super::WORD));
    w.order(0, Op::Remove { id: 2 }, &[0, 1]);
    let end = w.table(0).ring_start;
    w.until("the learner is behind", |w| {
        w.bases.durable.get(&(1, c)) >= Some(&end)
    });
    w.stop(c);
    let d = w.process(3);
    w.part(1, d);
    w.until("no table", |w| w.procs[d].core.role() == Role::Learner);
    w.promote(0, d, &[0, 1]);
    w.mute.clear();
    w.until("no word", |w| w.bases.durable[&(1, 0)] >= end);
    w.run(300);
    assert_eq!(w.procs[1].core.retiring(), [(2, false)]);
    w.heal();
    w.until("it stays open", |w| {
        w.procs[1].core.retiring() == [(2, true)]
    });
    assert!(w.bases.closed > 0);
}

/// section 12, the jump of an arbiter: it has heard one wal of a learner say that its disk has all below the later base. a second wal
/// of that id gets the vote, and its disk is known to nobody. so the arbiter waits for the word of that one
#[test]
fn a_jump_waits_for_the_wal_that_the_answer_names() {
    let mut w = World::new(super::DUAL);
    let (masters, arbiter) = ([0, 1], 2);
    w.born(&[0, 1, 2]);
    assert!(w.arbiter(arbiter));
    let old = w.process(3);
    w.add(0, old, &[0, 1, 2]);
    // it gets the heartbeats alone
    let all = [0, 1, old].map(|from| (from, arbiter, super::NO_WORD));
    w.mute.extend(all);
    for _ in 0..8 {
        w.write(0, &masters);
    }
    w.run(100);
    let new = w.process(3);
    w.part(arbiter, new);
    w.stop(old);
    w.until("no table", |w| w.procs[new].core.role() == Role::Learner);
    w.promote(0, new, &masters);
    // the ring begins above the word of the old wal, and the logs of the masters below it
    let heard = w.procs[arbiter].said[&3].1;
    w.part_all(new, &masters);
    w.cut_at(&[0, 1, new], heard);
    assert!(w.procs[arbiter].next < heard);
    w.mute.clear();
    w.run(1_000);
    assert_eq!(w.bases.jumps, 0);
    w.heal();
    w.until("no jump", |w| w.bases.jumps == 1);
    w.write(0, &[0, 1, new]);
}

/// the first wal of a learner is the only one that still knows what the disk of master 1 held. the state of the answer names
/// the second one, so the list of the first does not count
#[test]
fn a_list_counts_only_from_the_wal_that_the_answer_names() {
    let mut w = World::new(super::DUAL);
    let (masters, arbiter) = ([0, 1], 2);
    w.born(&[0, 1, 2]);
    let old = w.process(3);
    w.add(0, old, &[0, 1, 2]);
    let all = [0, 1, old].map(|from| (from, arbiter, super::NO_WORD));
    w.mute.extend(all);
    for _ in 0..8 {
        w.write(0, &masters);
    }
    w.run(100);
    w.part_all(old, &masters);
    let new = w.process(3);
    w.part(arbiter, new);
    w.part(old, new);
    w.until("no table", |w| w.procs[new].core.role() == Role::Learner);
    w.promote(0, new, &masters);
    let heard = w.procs[arbiter].said[&3].1;
    w.cut_at(&[0, 1, new], heard);
    w.stop(1);
    for i in [0, arbiter] {
        w.restart(i);
    }
    // the slots of the first wal would do too
    w.mute.retain(|(from, ..)| *from == old);
    w.run(1_000);
    let word = &w.procs[arbiter].words[&3].beat;
    assert_eq!(word.uid, w.procs[old].cfg.uid);
    assert!(
        word.durables
            .iter()
            .any(|(id, _, at)| *id == 1 && *at >= heard)
    );
    assert_eq!(w.bases.jumps, 0);
    w.start(1);
    w.until("no jump", |w| w.bases.jumps == 1);
    w.write(0, &[0, 1, new]);
}

/// what a process heard ends with the link, and its word on its own disk with the next hello
#[test]
fn a_word_ends_with_its_link() {
    let mut w = World::new(super::DUAL);
    w.born(&[0, 1, 2]);
    w.write(0, &[0, 1]);
    w.run(100);
    let lineage = w.procs[2].core.life().lineage.expect("a history");
    let known = |w: &World| {
        let word = w
            .word(2, lineage, 0)
            .is_some_and(|word| word.is_heard(false));
        (word, w.procs[2].said.contains_key(&0))
    };
    assert_eq!(known(&w), (true, true));
    w.part(2, 0);
    assert_eq!(known(&w), (false, true), "the link has ended");
    w.heal();
    w.mute.push((0, 2, super::ALL));
    w.until("no link", |w| w.linked(0, 2));
    assert_eq!(known(&w), (false, false), "a hello and no heartbeat");
    w.mute.clear();
    w.run(100);
    assert_eq!(known(&w), (true, true), "the first heartbeat");
}

/// the state after a backup of the process, which begins a history at a slot above all that it knows
fn restored(w: &World, i: usize, voters: &[NodeId]) -> ConfigBase {
    let at = w.procs[i].core.cursor() + 40;
    ConfigBase {
        at,
        current: w.table(i).restored(at, voters).expect("voters of it"),
        pending: None,
    }
}

/// log-lifecycle 5.7: the backup holds a removal that is decided and not in effect
#[test]
fn a_restore_ends_a_pending_ring_change_and_begins_a_history() {
    let mut old = World::new(4);
    old.born(&[0, 1, 2, 3]);
    old.write(0, &[0, 1, 2, 3]);
    old.try_order(0, Op::Remove { id: 1 }).expect("ordered");
    old.until("not pending", |w| w.procs[0].core.table().1.is_some());
    let first = restored(&old, 0, &[0, 2, 3]);
    let mut w = World::of(first.clone());
    let all = [0, 1, 2];
    w.born(&all);
    let slot = w.write(0, &all);
    assert!(slot >= first.at && w.write(2, &all) > slot);
    for p in &w.procs {
        assert_eq!(p.core.fence(), Some(first.at));
        assert_eq!(p.core.table(), (&first.current, None));
        assert_ne!(p.core.life().lineage, old.procs[0].core.life().lineage);
    }
    w.check_rings();
    // a rotation and a cut go on from there
    w.rotate(0);
    w.take(0);
    w.cut_log(0);
    w.restart(0);
    w.write(0, &all);
}

/// 5.7: the voters that have the restored state see that the others begin elsewhere, and nobody is born until
/// all of the list begin at one state
#[test]
fn a_part_of_the_voters_with_the_restored_state_is_not_born() {
    let mut old = World::new(3);
    old.born(&[0, 1, 2]);
    old.write(0, &[0, 1, 2]);
    for ids in [&[0, 1, 2][..], &[0, 2]] {
        let first = restored(&old, 0, ids);
        let all: Vec<usize> = (0..ids.len()).collect();
        for count in 1..ids.len() {
            let mut w = World::of(first.clone());
            for i in count..ids.len() {
                w.begin(i, &ConfigBase::genesis(3));
            }
            w.run(1_000);
            for (i, p) in w.procs.iter().enumerate() {
                let same = |j: &usize| (*j < count) == (i < count);
                let others = all.iter().filter(|j| !same(j)).map(|j| ids[*j]);
                let Some(Wait::NotHeard(silent)) = p.core.join_wait() else {
                    panic!("{}", w.describe());
                };
                assert!(!p.joined && others.into_iter().all(|id| silent.contains(&id)));
            }
            for i in count..ids.len() {
                w.begin(i, &first);
            }
            w.born(&all);
            assert!(w.write(0, &all) >= first.at);
            // the ids of the backup stay used
            let new = w.process(first.current.next_id);
            w.add(0, new, &all);
            w.promote(0, new, &all);
            w.write(new, &all);
            w.check_rings();
        }
    }
}
