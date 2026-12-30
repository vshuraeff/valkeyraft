//! several wals for one id, and copies of a directory. a process that lost its place keeps its log, runs on, dials
//! and accepts, and every oracle goes by the history and not by the id
mod alone;
mod bases;
mod promotions;
mod rings;
mod serving;

use super::common::changes::{self, History, judge_order, owner_in, table_at, voters, with_wals};
use super::common::targets::{INSTALLS, LIGHT, OPENED, STARTS};
use super::common::{DUAL, first_table, nodes};
use super::{Rng, entry, selected_seeds};
use bases::{Bases, Segment};
use serving::{NEWER, Serving};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use valkeyraft_core::config::{Base, Birth, ConfigBase, ConfigState, Role, Void};
use valkeyraft_core::peers::{Dial, Life, Links, PeerRecord, Refusal, Side, Wait, Why};
use valkeyraft_core::{Ballot, ConfigRefusal, Core, CoreConfig, Heartbeat, Msg, Output, WalRecord};
use valkeyraft_proto::{ChangeId, ConfigChange, EntryId, Kind, Lineage, NodeId, Op, Slot, Value};

/// one way of a message, in ms
const DT: u64 = 2;

#[derive(Clone, Debug)]
enum Record {
    Wal(WalRecord),
    Note(PeerRecord),
    History(Lineage),
    /// begins a segment
    Segment(Box<Segment>),
}

enum Wire {
    Msg(Box<Msg>),
    Refused(Refusal),
    End,
}

/// a hello on its way: what the log of the dialing process said when it was made
#[derive(Clone, Copy)]
struct Hello {
    from: usize,
    to: usize,
    life: Life,
    dial: Dial,
}

/// the last heartbeat of an id that a process has read
#[derive(Clone)]
struct Word {
    from: usize,
    at: u64,
    /// the link that it came on
    serial: u64,
    lineage: Option<Lineage>,
    beat: Heartbeat,
}

struct Process {
    cfg: CoreConfig,
    core: Core,
    /// what its disk holds, in the order of the writes
    dir: Vec<Record>,
    links: BTreeMap<NodeId, (usize, u64)>,
    /// the numbers of its newest hello and of its newest dial, by the id at the other end
    newest: BTreeMap<NodeId, u64>,
    dials: BTreeMap<NodeId, u64>,
    judge: Links,
    run: u64,
    running: bool,
    /// the power goes after so many more records, and the next one is lost with all that rests on it
    crash: Option<usize>,
    /// by its records
    joined: bool,
    born: bool,
    /// its directory was replaced by an older copy of it
    old: bool,
    seq: u64,
    known: BTreeMap<Slot, Value>,
    /// the claims of others that its disk holds, by the owner: its slots from here to there are empty
    skips: Vec<(NodeId, Slot, Slot)>,
    /// its disk has a proposal or its own claim for each own slot below
    claimed: Slot,
    /// this run has delivered every slot from its base to here
    next: Slot,
    words: BTreeMap<NodeId, Word>,
    /// when the last message of an id came
    heard: BTreeMap<NodeId, u64>,
    /// when a peer first named a change at this slot
    told_of: BTreeMap<Slot, u64>,
    /// it goes on with its own removal
    leaving: bool,
    /// its last list of participants
    list: BTreeSet<NodeId>,
    /// when this run delivered the newest change, if that is a promotion, and whom it names. none for one that its
    /// log held
    promoted: Option<(u64, NodeId, u64)>,
    /// the open question for the table of a peer, and the link that it went over
    asked: Option<(NodeId, u64)>,
    /// the last answer to one, and the newest epoch that any told of
    answer: Option<Base>,
    told: u32,
    /// the last `durable` of an id, and the wal that it speaks of
    said: BTreeMap<NodeId, (u64, Slot)>,
}

impl Process {
    /// it takes part: its log names it a voter that may vote
    fn serves(&self) -> bool {
        self.running && self.core.stopped().is_none() && self.joined && self.born
    }

    /// the uids of its birth list
    fn list(&self) -> Option<Vec<u64>> {
        let birth = self.core.birth()?;
        Some(birth.uids.iter().map(|(_, uid)| *uid).collect())
    }

    fn votes(&self) -> u64 {
        self.dir.iter().fold(0, |votes, r| match r {
            Record::Segment(segment) => segment.votes,
            Record::Wal(r) if !r.learned() => votes + 1,
            _ => votes,
        })
    }

    fn dial(&self, dial: u64) -> Dial {
        Dial {
            run: self.run,
            dial,
            votes: self.votes(),
        }
    }

    fn core(cfg: &CoreConfig, dir: &[Record]) -> Core {
        let mut cfg = cfg.clone();
        let (mut wal, mut notes, mut group) = (Vec::new(), Vec::new(), None);
        for (i, record) in dir.iter().enumerate() {
            match record.clone() {
                Record::Segment(segment) => {
                    group = segment.read(i == 0, &mut cfg, &mut wal).or(group);
                }
                Record::Wal(record) => {
                    // what it said and heard before belongs to the older history
                    if matches!(record, WalRecord::Recovery(_)) {
                        notes.clear();
                    }
                    wal.push(record);
                }
                Record::Note(record) => notes.push(record),
                // the oldest one. a recovery behind it leads the core to the next history
                Record::History(lineage) => cfg.lineage = cfg.lineage.or(Some(lineage)),
            }
        }
        let mut core = Core::recover(cfg, group, wal);
        core.restore_birth(notes);
        core
    }
}

type Lose = fn(&Msg) -> bool;

/// the voters of each value that was accepted with one ballot. a ballot has two values from a copy of a log alone
type Votes = Vec<(Value, BTreeSet<NodeId>)>;

struct World {
    voters: u8,
    /// where the history of its voters begins
    first: ConfigBase,
    bases: Bases,
    serving: Serving,
    now: u64,
    serial: u64,
    procs: Vec<Process>,
    /// no link between these two
    apart: BTreeSet<(usize, usize)>,
    /// from, to, and what does not arrive
    mute: Vec<(usize, usize, Lose)>,
    wire: BTreeMap<(u64, usize, usize), VecDeque<Wire>>,
    late: Vec<(u64, Hello)>,
    /// the ends of links that come long after the last word
    ends: Vec<(u64, (u64, usize, usize))>,
    dialed: BTreeMap<(usize, usize), u64>,
    /// what is chosen: by the votes on the disks, before anybody has heard of it, and by each log
    values: BTreeMap<(Lineage, Slot), Value>,
    votes: BTreeMap<(Lineage, Slot, Ballot), Votes>,
    births: BTreeMap<Lineage, Birth>,
    /// what the chosen changes give
    histories: BTreeMap<Lineage, History>,
    /// those that an offline recovery began
    recovered: BTreeSet<Lineage>,
    /// for each recovery: the process, the number of the last link until then, and the history of these links
    before: Vec<(usize, u64, Lineage)>,
    /// the entries of which their origin said that they are chosen
    answered: BTreeMap<EntryId, (Lineage, Slot)>,
    rejected: BTreeSet<EntryId>,
    judged: BTreeMap<&'static str, usize>,
    /// the wals whose promotion an operator could have got the answer to
    replied: BTreeSet<u64>,
    /// the state whose change could get `+OK` without a warning beside an arbiter, and by whom. the last one is new
    covered: Option<(Lineage, u32, Vec<usize>)>,
    /// the start of the last ring for which this process said that it has not the only log
    second: BTreeMap<usize, (Lineage, Slot)>,
    /// none: a second value of a slot is a fault. a schedule of the limit notes such slots here
    twice: Option<BTreeSet<Slot>>,
    /// the owners that proposed a second value, by the voter that saw it
    proposed_twice: BTreeSet<(usize, NodeId, Slot)>,
    rng: Rng,
    /// a hello takes up to so many ms
    slow: u64,
}

fn uid(i: usize) -> u64 {
    100 + i as u64
}

fn order(a: usize, b: usize) -> (usize, usize) {
    (a.min(b), a.max(b))
}

impl World {
    /// a process with an empty directory for each voter: its number is its id
    fn new(voters: u8) -> World {
        World::of(first_table(voters, 2))
    }

    fn of(first: ConfigBase) -> World {
        let ids: Vec<NodeId> = first.current.voters().map(|m| m.id).collect();
        let mut w = World {
            voters: ids.len() as u8,
            first,
            bases: Bases::default(),
            serving: Serving::default(),
            now: 0,
            serial: 0,
            procs: Vec::new(),
            apart: BTreeSet::new(),
            mute: Vec::new(),
            wire: BTreeMap::new(),
            late: Vec::new(),
            ends: Vec::new(),
            dialed: BTreeMap::new(),
            values: BTreeMap::new(),
            votes: BTreeMap::new(),
            births: BTreeMap::new(),
            histories: BTreeMap::new(),
            recovered: BTreeSet::new(),
            before: Vec::new(),
            answered: BTreeMap::new(),
            rejected: BTreeSet::new(),
            judged: BTreeMap::new(),
            replied: BTreeSet::new(),
            covered: None,
            second: BTreeMap::new(),
            twice: None,
            proposed_twice: BTreeSet::new(),
            rng: Rng::new(1),
            slow: 0,
        };
        for id in ids {
            w.process(id);
        }
        w
    }

    /// one more process with an empty directory
    fn process(&mut self, id: NodeId) -> usize {
        let i = self.procs.len();
        let base = if self.first.current.voters().any(|m| m.id == id) {
            CoreConfig {
                base: self.first.clone(),
                ..CoreConfig::new(id, self.voters)
            }
        } else {
            CoreConfig::candidate(id, 0)
        };
        let cfg = CoreConfig {
            uid: uid(i),
            cluster: "c".into(),
            heartbeat_ms: 10,
            suspect_ms: 80,
            lease_ms: 200,
            lead_override: Some(16),
            pair_first: true,
            revoke_window: Some(self.voters.into()),
            ..base
        };
        self.procs.push(Process {
            core: Process::core(&cfg, &[]),
            dir: self.bases.first_records(i, &cfg),
            cfg,
            links: BTreeMap::new(),
            newest: BTreeMap::new(),
            dials: BTreeMap::new(),
            judge: Links::new(id),
            run: 0,
            running: false,
            crash: None,
            joined: false,
            born: false,
            old: false,
            seq: 0,
            known: BTreeMap::new(),
            skips: Vec::new(),
            claimed: 0,
            next: 0,
            words: BTreeMap::new(),
            heard: BTreeMap::new(),
            told_of: BTreeMap::new(),
            leaving: false,
            list: BTreeSet::new(),
            promoted: None,
            asked: None,
            answer: None,
            told: 0,
            said: BTreeMap::new(),
        });
        self.start(i);
        i
    }

    fn id(&self, i: usize) -> NodeId {
        self.procs[i].cfg.me
    }

    fn arbiter(&self, i: usize) -> bool {
        let id = self.id(i);
        // after a recovery an id can be an arbiter in the old history and a master in the new one
        let own = self.procs[i].core.life().lineage;
        if let Some(history) = own.and_then(|of| self.histories.get(&of)) {
            return history.is_arbiter(id);
        }
        let mut first = self.first.current.members.iter();
        first.any(|m| m.id == id && m.kind == Kind::Arbiter)
            || self.histories.values().any(|h| h.is_arbiter(id))
    }

    /// what is in memory is lost. from now on its core knows what the disk says, and no more
    pub(super) fn load(&mut self, i: usize) {
        let p = &mut self.procs[i];
        p.core = Process::core(&p.cfg, &p.dir);
        let base = bases::base_on_disk(&p.dir);
        assert_eq!(p.core.base(), base, "process {i} begins at another base");
    }

    fn start(&mut self, i: usize) {
        self.serial += 1;
        self.load(i);
        let arbiter = self.arbiter(i);
        let p = &mut self.procs[i];
        p.run = self.serial;
        p.judge = Links::new(p.cfg.me);
        // by the disk alone: the core knows already what it is about to write
        (p.joined, p.born) = bases::on_disk(&p.dir);
        p.running = true;
        p.crash = None;
        p.next = p.core.base();
        // its store has all below (contract c9)
        if let Some(below) = p.next.checked_sub(1).filter(|_| !arbiter) {
            p.core.on_local_applied(below);
        }
        p.words.clear();
        p.heard.clear();
        p.told_of.clear();
        p.said.clear();
        (p.asked, p.answer, p.told) = (None, None, 0);
        p.leaving = false;
        p.list.clear();
        self.bases.forget(i);
        self.dialed.retain(|(a, b), _| *a != i && *b != i);
        self.bases.show(i, &mut self.procs[i].core);
        self.forget_run(i);
        self.flush(i);
        self.procs[i].promoted = None;
        self.starts(i);
        self.check_table(i);
        self.check_retired(i);
    }

    fn stop(&mut self, i: usize) {
        self.cut_off(i);
        self.procs[i].running = false;
        self.load(i);
    }

    /// a planned stop: `Leaving` is the last word on each link, and it can come twice, or never,
    /// or behind the end of the link, or long before it
    fn leave(&mut self, i: usize, rng: &mut Rng) {
        let links = std::mem::take(&mut self.procs[i].links);
        for (to, serial) in links.into_values() {
            let way = (serial, i, to);
            let leaving = || Wire::Msg(Box::new(Msg::Leaving));
            let last = match rng.below(5) {
                0 => vec![Wire::End],
                1 => vec![Wire::End, leaving()],
                2 => vec![leaving(), Wire::End],
                3 => vec![leaving(), leaving(), Wire::End],
                _ => {
                    let at = self.now + 1 + rng.below(300);
                    self.ends.push((at, way));
                    vec![leaving(), leaving()]
                }
            };
            self.wire.entry(way).or_default().extend(last);
        }
        self.procs[i].running = false;
        self.load(i);
    }

    fn restart(&mut self, i: usize) {
        self.stop(i);
        self.start(i);
    }

    /// the process stops, the older copy takes the place of its directory, and it starts again
    fn put_back(&mut self, i: usize, copy: Vec<Record>) {
        self.stop(i);
        assert!(copy.len() < self.procs[i].dir.len(), "it is no older copy");
        self.procs[i].dir = copy;
        self.procs[i].old = true;
        self.procs[i].known.clear();
        self.start(i);
    }

    fn part(&mut self, a: usize, b: usize) {
        self.apart.insert(order(a, b));
        let id = self.id(b);
        if self.procs[a].links.get(&id).is_some_and(|(to, _)| *to == b) {
            self.cut(a, id);
        }
    }

    fn part_all(&mut self, a: usize, others: &[usize]) {
        for &b in others {
            self.part(a, b);
        }
    }

    fn has_quorum(&self, i: usize) -> bool {
        self.procs[i].core.has_quorum(self.now)
    }

    fn together(&mut self, a: usize, others: &[usize]) {
        for &b in others {
            self.apart.remove(&order(a, b));
        }
    }

    fn heal(&mut self) {
        self.apart.clear();
        self.mute.clear();
        self.dialed.clear();
    }

    /// this side ends the link. the other one reads what is on its way, and then the end
    fn cut(&mut self, i: usize, id: NodeId) {
        self.end(i, id, Wire::End);
    }

    fn end(&mut self, i: usize, id: NodeId, last: Wire) {
        if let Some((to, serial)) = self.procs[i].links.remove(&id) {
            self.procs[i].judge.ended(id);
            self.procs[i].core.on_link_down(id);
            self.wire
                .entry((serial, i, to))
                .or_default()
                .push_back(last);
        }
    }

    fn cut_off(&mut self, i: usize) {
        for id in self.procs[i].links.keys().copied().collect::<Vec<_>>() {
            self.cut(i, id);
        }
    }

    /// a new dial ends what the process still had with the id
    fn dial(&mut self, from: usize, to: usize) -> Hello {
        let id = self.id(to);
        self.cut(from, id);
        self.serial += 1;
        let p = &mut self.procs[from];
        p.judge.dialing(id);
        p.newest.insert(id, self.serial);
        p.dials.insert(id, self.serial);
        Hello {
            from,
            to,
            life: p.core.life(),
            dial: p.dial(self.serial),
        }
    }

    /// both sides judge the hello of the other one. the link is open when neither refuses, and the one that
    /// was refused hears why
    fn accept(&mut self, hello: Hello) -> Result<(), Refusal> {
        let Hello {
            from,
            to,
            life,
            dial,
        } = hello;
        let (own, id) = (self.id(from), self.id(to));
        // else the dialing process has gone, or it has dialed again
        let p = &mut self.procs[from];
        let alive = p.running && p.run == dial.run && p.dials.get(&id) == Some(&dial.dial);
        if alive {
            p.judge.gave_up(id);
        }
        if !self.procs[to].running {
            return Err(Refusal::HaveLink);
        }
        let refused = |w: &mut World, i: usize, by: usize, refusal: Refusal| {
            let p = &mut w.procs[i];
            // on the stamp of its present connection alone
            let peer = if i == to { own } else { id };
            if i == to || p.running && p.run == dial.run && p.newest[&id] == dial.dial {
                p.core.on_refused(w.now, peer, refusal);
            }
            w.flush(i);
            w.flush(by);
            Err(refusal)
        };
        let two = life
            .lineage
            .zip(self.procs[to].core.life().lineage)
            .is_some_and(|(a, b)| a != b);
        // the server refuses the hello of another history before it looks at the open link
        let gives_way = !two && self.procs[to].core.gives_way(own);
        let verdict = self.procs[to]
            .judge
            .judge(own, Side::Accepted, life, dial, gives_way);
        if let Err(refusal) = verdict {
            return refused(self, from, to, refusal);
        }
        if !alive {
            return Err(Refusal::HaveLink);
        }
        // each process counts its own hellos to the other one, the answers too
        self.serial += 1;
        let q = &self.procs[to];
        let (answer, stamp) = (q.core.life(), q.dial(self.serial));
        *self
            .judged
            .entry("hellos between two histories")
            .or_default() += usize::from(two);
        let gives_way = !two && self.procs[from].core.gives_way(id);
        let verdict = self.procs[from]
            .judge
            .judge(id, Side::Dialed, answer, stamp, gives_way);
        if verdict.is_err() {
            return Err(Refusal::HaveLink);
        }
        self.cut(to, own);
        self.cut(from, id);
        if let Err(refusal) = self.procs[to].core.on_hello(self.now, own, life) {
            let refused = refused(self, from, to, refusal);
            if two {
                self.strays(to, own, "messages of another history without a link");
            }
            return refused;
        }
        self.forget_report(to, from);
        if let Err(refusal) = self.procs[from].core.on_hello(self.now, id, answer) {
            self.procs[to].core.on_link_down(own);
            return refused(self, to, from, refusal);
        }
        assert!(!two, "{from} and {to} have a link between two histories");
        self.forget_report(from, to);
        self.procs[to].newest.insert(own, stamp.dial);
        for (x, y, peer, life, dial) in [(from, to, id, answer, stamp), (to, from, own, life, dial)]
        {
            self.procs[x].links.insert(peer, (y, stamp.dial));
            self.procs[x].judge.opened(peer, life, dial);
        }
        self.flush(from);
        self.flush(to);
        Ok(())
    }

    /// a hello takes back what the other one said of its disk. a link that ends does not
    fn forget_report(&mut self, i: usize, of: usize) {
        // what has closed until now rests on the words of before
        self.check_retired(i);
        let id = self.id(of);
        self.procs[i].said.remove(&id);
        self.bases.durable.remove(&(i, of));
    }

    fn open(&mut self, from: usize, to: usize) -> Result<(), Refusal> {
        let hello = self.dial(from, to);
        self.accept(hello)
    }

    fn linked(&self, a: usize, b: usize) -> bool {
        let to = |x: usize, y: usize| self.procs[x].links.get(&self.id(y));
        matches!((to(a, b), to(b, a)), (Some(x), Some(y)) if x.0 == b && y.0 == a && x.1 == y.1)
    }

    /// each two processes that may have a link and have none dial, the one or the other
    fn mesh(&mut self) {
        for a in 0..self.procs.len() {
            for b in a + 1..self.procs.len() {
                let up = self.procs[a].running && self.procs[b].running;
                let gone = |i: usize| self.procs[i].core.stopped().is_some();
                let never = self.id(a) == self.id(b) || gone(a) || gone(b);
                if never || !up || self.apart.contains(&(a, b)) || self.linked(a, b) {
                    continue;
                }
                // a try that was refused waits
                let at = self.dialed.entry((a, b)).or_default();
                if *at > self.now {
                    continue;
                }
                *at = self.now + 20;
                let (from, to) = if self.rng.below(2) == 0 {
                    (a, b)
                } else {
                    (b, a)
                };
                // its other process has the link
                let taken = |w: &World, x: usize, y: usize| w.procs[x].links.contains_key(&w.id(y));
                if taken(self, from, to) {
                    continue;
                }
                let hello = self.dial(from, to);
                let wait = self.rng.below(self.slow + 1);
                self.late.push((self.now + wait, hello));
            }
        }
        let (now, late) = (self.now, std::mem::take(&mut self.late));
        let (come, wait): (Vec<_>, Vec<_>) = late.into_iter().partition(|(at, _)| *at <= now);
        self.late = wait;
        for (_, hello) in come {
            if !self.apart.contains(&order(hello.from, hello.to)) {
                let _ = self.accept(hello);
            }
        }
    }

    fn deliver(&mut self, (serial, from, to): (u64, usize, usize), wire: Wire) {
        let id = self.id(from);
        let lost = |msg: &Msg| {
            let mut rules = self.mute.iter();
            rules.any(|(a, b, lose)| (*a, *b) == (from, to) && lose(msg))
        };
        let lost = matches!(&wire, Wire::Msg(msg) if lost(msg));
        // what is still on its way from before a recovery is of the older history
        let mut before = self.before.iter();
        let before = before.find(|(i, last, _)| *i == from && serial <= *last);
        let lineage = match before {
            Some((.., lineage)) => Some(*lineage),
            None => self.procs[from].core.life().lineage,
        };
        let p = &mut self.procs[to];
        if p.links.get(&id) != Some(&(from, serial)) || lost {
            return;
        }
        match wire {
            Wire::Msg(msg) => {
                let beats = matches!(&*msg, Msg::Heartbeat(_));
                let answers = matches!(&*msg, Msg::Base(_));
                match &*msg {
                    Msg::Base(base) => self.told_table(to, id, lineage, &base.now),
                    Msg::Heartbeat(beat) => {
                        self.bases.heard((to, from), beat.durable);
                        self.note_closed(to);
                    }
                    _ => {}
                }
                let p = &mut self.procs[to];
                if let Msg::Heartbeat(beat) = &*msg {
                    p.said.insert(id, (beat.uid, beat.durable));
                    p.judge.heard(id, beat.joined, beat.votes);
                    if lineage == p.core.life().lineage
                        && let Some(slot) = beat.config_seen
                    {
                        p.told_of.entry(slot).or_insert(self.now);
                    }
                    let word = Word {
                        from,
                        at: self.now,
                        serial,
                        lineage,
                        beat: beat.clone(),
                    };
                    p.words.insert(id, word);
                }
                let mut late = None;
                if let Msg::Base(base) = &*msg {
                    match p.asked.take_if(|asked| *asked == (id, serial)) {
                        Some(_) => {
                            let now = base.now.newest();
                            let mut arbiters =
                                now.members.iter().filter(|m| m.kind == Kind::Arbiter);
                            let older = now.epoch < p.told && arbiters.any(|m| m.id == p.cfg.me);
                            self.bases.older += usize::from(older);
                            p.told = p.told.max(base.now.newest().epoch);
                            p.answer = Some((**base).clone());
                        }
                        None => late = Some(p.core.base()),
                    }
                }
                p.heard.insert(id, self.now);
                let leaves = *msg == Msg::Leaving;
                p.core.on_message(self.now, id, *msg);
                assert!(
                    late.is_none_or(|base| p.core.base() == base),
                    "{to} jumps by an answer of {from} that it does not wait for"
                );
                // r6, r7: from now on it is in no view and in no lease
                if leaves && p.core.stopped().is_none() {
                    p.words.remove(&id);
                    assert!(!p.core.view().contains(&id), "{to} still sees {id}");
                }
                if beats {
                    self.flush(to);
                    self.beat_counts(to, id, serial);
                }
                if answers {
                    self.flush(to);
                    self.check_told(to);
                }
            }
            Wire::Refused(refusal) => p.core.on_refused(self.now, id, refusal),
            Wire::End => {
                p.links.remove(&id);
                p.judge.ended(id);
                p.core.on_link_down(id);
            }
        }
        self.flush(to);
        self.check_retired(to);
    }

    fn flush(&mut self, i: usize) {
        while self.procs[i].running {
            let outs = self.procs[i].core.drain();
            let opens = outs.iter().any(|out| matches!(out, Output::Lineage(_)));
            for out in &outs {
                self.record(i, out);
                if !self.procs[i].running {
                    return;
                }
            }
            for out in &outs {
                self.check_verdict(i, out);
            }
            let changed = |out: &Output| matches!(out, Output::ConfigChanged { .. });
            let changed = outs.iter().any(changed);
            for out in outs {
                self.effect(i, out);
            }
            if changed {
                self.check_told(i);
            }
            let more = self.procs[i].core.synced();
            self.procs[i].core.wal_durable();
            if opens {
                self.cut_off(i);
                self.procs[i].dials.clear();
                self.dialed.retain(|(a, b), _| *a != i && *b != i);
            } else if !more {
                return;
            }
        }
    }

    fn decided(&mut self, i: usize, slot: Slot, value: &Value) {
        let p = &mut self.procs[i];
        let lineage = p
            .core
            .life()
            .lineage
            .expect("a log with values has a history");
        let known = p.known.entry(slot).or_insert_with(|| value.clone());
        assert_eq!(known, value, "process {i} has two values at slot {slot}");
        // o6: a skipped slot has no votes
        let voted = self.values.contains_key(&(lineage, slot)) || self.twice.is_some();
        assert!(
            *value == Value::Noop || voted,
            "no majority voted for slot {slot}, says {i}"
        );
        self.chosen(lineage, slot, value, i);
    }

    fn chosen(&mut self, lineage: Lineage, slot: Slot, value: &Value, i: usize) {
        let histories = &mut self.histories;
        let known = self.values.entry((lineage, slot)).or_insert_with(|| {
            if let Value::Config(change) = value {
                let history = histories.get_mut(&lineage).expect("a birth");
                history.decided(slot, change);
            }
            value.clone()
        });
        if known == value {
            return;
        }
        let twice = self.twice.as_mut();
        let twice =
            twice.unwrap_or_else(|| panic!("a second value at slot {slot}, on process {i}"));
        twice.insert(slot);
    }

    /// 5.2: what a process says of a change is what the votes on the disks give
    fn check_verdict(&mut self, i: usize, out: &Output) {
        if let Output::ConfigDecided { id, slot, verdict } = out
            && *slot < Slot::MAX
        {
            let history = &self.histories[&self.procs[i].core.life().lineage.expect("a history")];
            let change = history.change_at(*slot).filter(|change| change.id == *id);
            let revoked = Err(Void::Revoked);
            let right = change.map_or(Some(&revoked), |_| history.verdicts.get(slot));
            assert_eq!(Some(verdict), right, "process {i} at slot {slot}");
            let change = change.map(|change| &change.op);
            if verdict.is_ok() {
                self.procs[i].promoted = match change {
                    Some(&Op::Promote { id, uid }) => Some((self.now, id, uid)),
                    _ => None,
                };
            }
        }
    }

    /// of the history, and not of a process
    fn ring(&self, lineage: Lineage, slot: Slot) -> &ConfigState {
        self.histories[&lineage].at(slot)
    }

    /// the wal that may vote for the id in this history
    fn named(&self, lineage: Lineage, id: NodeId) -> Option<u64> {
        let members = self.histories.get(&lineage)?.states.iter();
        let mut members = members.flat_map(|state| &state.members);
        let promoted = members.find_map(|m| m.uid.filter(|_| m.id == id));
        let mut first = self.births[&lineage].uids.iter();
        promoted.or_else(|| Some(first.find(|(voter, _)| *voter == id)?.1))
    }

    /// a value is chosen when a majority of the ring has its accept of one ballot on their disks. a vote is of an
    /// id, whichever copy of its log gave it
    fn vote(&mut self, i: usize, record: &WalRecord) {
        let WalRecord::Accept {
            ballot,
            owner,
            from,
            to,
            values,
        } = record
        else {
            return;
        };
        let id = self.id(i);
        let lineage = self.procs[i].core.life().lineage.expect("a history");
        for slot in *from..*to {
            let ring = self.ring(lineage, slot);
            let voters: Vec<NodeId> = voters(ring).map(|m| m.id).collect();
            if owner_in(ring, slot) != *owner || !voters.contains(&id) {
                continue;
            }
            let value = values.iter().find(|(s, _)| *s == slot);
            let value = value.map_or(Value::Noop, |(_, value)| value.clone());
            let votes = self.votes.entry((lineage, slot, *ballot)).or_default();
            let at = votes.iter().position(|(known, _)| *known == value);
            let at = at.unwrap_or_else(|| {
                votes.push((value.clone(), BTreeSet::new()));
                votes.len() - 1
            });
            let votes = &mut votes[at].1;
            if votes.insert(id) && votes.len() == voters.len() / 2 + 1 {
                self.chosen(lineage, slot, &value, i);
            }
        }
    }

    fn record(&mut self, i: usize, out: &Output) {
        let record = match out {
            Output::Persist(record) => Record::Wal(record.clone()),
            Output::Remember(record) => Record::Note(record.clone()),
            Output::Lineage(lineage) => Record::History(*lineage),
            _ => return,
        };
        let arbiter = self.arbiter(i);
        let p = &mut self.procs[i];
        let own = match &record {
            Record::Wal(WalRecord::Accept { owner, .. }) => *owner == p.cfg.me,
            Record::Wal(WalRecord::NextOwnSlot(_) | WalRecord::Reserved(_)) => true,
            _ => false,
        };
        assert!(!own || !arbiter, "arbiter {i} has no slot: {record:?}");
        if let Record::Wal(WalRecord::Base { base, config, .. }) = &record {
            // a new arbiter begins at the table that it takes
            let known =
                |r: &Record| matches!(r, Record::Wal(WalRecord::Base { .. }) | Record::Segment(_));
            let first = p.cfg.base.current.members.is_empty() && !p.dir.iter().any(known);
            if arbiter && !first {
                let jump = config.as_ref().is_some_and(|config| config.at == *base);
                self.check_forgotten(i, *base, jump);
            }
        }
        let p = &mut self.procs[i];
        match &record {
            Record::Note(PeerRecord::RolledBack { .. }) => {
                assert!(p.old, "process {i} is whole and gave itself up: {record:?}");
            }
            Record::Note(PeerRecord::Lost { .. }) => {
                assert!(p.old || !p.joined, "process {i} has a place: {record:?}");
            }
            Record::Wal(WalRecord::Accept { .. } | WalRecord::Promise { .. }) => {
                assert!(p.joined && p.born, "z9: process {i} votes too early");
                let (id, uid) = (p.cfg.me, p.cfg.uid);
                let lineage = p.core.life().lineage.expect("a history");
                let named = self.named(lineage, id);
                assert_eq!(named, Some(uid), "process {i} votes, and no table names it");
            }
            Record::Note(PeerRecord::Birth(birth)) => {
                let (lineage, first) = (birth.lineage(&p.cfg.cluster), p.cfg.first_state());
                self.births.insert(lineage, birth.clone());
                // a node that was added has no first state
                if !first.members.is_empty() {
                    let new = || History::new(first);
                    self.histories.entry(lineage).or_insert_with(new);
                }
            }
            Record::Wal(WalRecord::Joined { fence, .. })
                if p.cfg.base.current.members.is_empty() =>
            {
                let history = &self.histories[&p.core.life().lineage.expect("a history")];
                let promotion = history.promotion(p.cfg.me, p.cfg.uid);
                let (_, ring) = promotion.expect("6.4: no promotion names this wal");
                // the state in a base file can be a later one. the file can be of this batch
                let file = bases::base_on_disk(&p.dir);
                let right = ring.start..=ring.start.max(p.next).max(file);
                assert!(
                    right.contains(fence),
                    "6.4: process {i} has the fence {fence}, not {right:?}"
                );
            }
            _ => {}
        }
        let p = &mut self.procs[i];
        match &mut p.crash {
            Some(0) => {
                let lost = match &record {
                    Record::Note(PeerRecord::Birth(_)) => "a new node lost Birth",
                    Record::Note(PeerRecord::Said { .. }) => "a new node lost Said",
                    Record::Wal(WalRecord::Born) => "a new node lost Born",
                    Record::Wal(WalRecord::Joined { .. }) => "a new node lost Joined",
                    _ => "a new node lost another record",
                };
                let new = p.cfg.base.current.members.is_empty();
                *self.judged.entry(lost).or_default() += usize::from(new);
                return self.stop(i);
            }
            Some(left) => *left -= 1,
            None => {}
        }
        match out {
            Output::Persist(WalRecord::Noops { owner, from, to }) => {
                p.skips.push((*owner, *from, *to));
            }
            Output::Persist(WalRecord::NextOwnSlot(to)) => p.claimed = p.claimed.max(*to),
            Output::Persist(WalRecord::Accept { ballot, values, .. })
                if *ballot == Ballot::implicit(p.cfg.me) =>
            {
                let last = values.iter().map(|(slot, _)| slot + 1).max();
                p.claimed = p.claimed.max(last.unwrap_or(0));
            }
            _ => {}
        }
        p.joined |= matches!(out, Output::Persist(WalRecord::Joined { .. }));
        p.born |= matches!(out, Output::Persist(WalRecord::Born));
        p.dir.push(record);
        if let Output::Persist(record) = out {
            self.vote(i, record);
        }
        if let Output::Persist(WalRecord::Decided { values }) = out {
            for (slot, value) in values {
                self.decided(i, *slot, value);
            }
        }
    }

    fn effect(&mut self, i: usize, out: Output) {
        match out {
            Output::NeedBase { lowest, donors } => {
                assert!(!self.arbiter(i), "arbiter {i} asks for a file");
                self.bases.want(i, lowest, donors);
            }
            Output::Send { to, mut msg, .. } => {
                self.name_rings(i, &msg);
                self.keeps(i, to, &msg);
                if let Msg::Heartbeat(beat) = &mut msg {
                    let p = &self.procs[i];
                    beat.votes = p.votes();
                    let disk = (p.joined, p.born, p.cfg.uid);
                    assert_eq!((beat.joined, beat.born, beat.uid), disk, "process {i}");
                    let witness = !beat.witness || bases::witnesses(&p.dir, p.next);
                    assert!(witness, "a8: process {i} is no witness at {}", p.next);
                    assert!(beat.durable <= p.next, "process {i} is at {}", p.next);
                }
                if let Some((to, serial)) = self.procs[i].links.get(&to).copied() {
                    if msg == Msg::BaseReq {
                        self.procs[i].asked = Some((self.id(to), serial));
                    }
                    let queue = self.wire.entry((serial, i, to)).or_default();
                    queue.push_back(Wire::Msg(Box::new(msg)));
                }
            }
            Output::Refused { peer, refusal } => self.end(i, peer, Wire::Refused(refusal)),
            Output::Deliver { slot, value, .. } => {
                self.decided(i, slot, &value);
                let arbiter = self.arbiter(i);
                let p = &mut self.procs[i];
                assert_eq!(slot, p.next, "process {i} delivers with a hole");
                p.next += 1;
                let lineage = p.core.life().lineage.expect("a history");
                let states = &self.histories[&lineage].states;
                p.asked
                    .take_if(|_| changes::settles(states, p.told, slot, slot + 1));
                if !arbiter {
                    p.core.on_local_applied(slot);
                }
            }
            Output::Chosen { id, slot, .. } => {
                assert!(!self.arbiter(i), "arbiter {i} answers a client");
                self.decided(i, slot, &Value::Entry(entry(id).into()));
                let lineage = self.procs[i].core.life().lineage.expect("a history");
                self.answered.insert(id, (lineage, slot));
                self.answers(lineage, slot);
            }
            Output::ProposeRejected { id, .. } => drop(self.rejected.insert(id)),
            // what comes before it in the batch speaks of the time before
            Output::Persist(WalRecord::Base { base, .. }) => {
                let p = &mut self.procs[i];
                p.next = p.next.max(base);
            }
            Output::Leaving => self.procs[i].leaving = true,
            Output::LeaveEnded => self.procs[i].leaving = false,
            // as the server: a guest is in no list, and keeps its link until the ids pass it
            Output::ConfigChanged {
                current,
                pending,
                participants,
            } => {
                let list: BTreeSet<NodeId> = participants.iter().map(|(id, _)| *id).collect();
                self.table_changed(i, (&current, pending.as_ref()), &list);
                let next_id = pending.unwrap_or(current).next_id;
                let p = &mut self.procs[i];
                let before = std::mem::replace(&mut p.list, list);
                let links = p.links.keys().copied();
                let ended = |id: &NodeId| before.contains(id) || *id < next_id;
                let ends = links.filter(|id| !p.list.contains(id) && ended(id));
                let ends: Vec<NodeId> = ends.collect();
                let lineage = p.core.life().lineage;
                let voted = |id| {
                    let states = lineage.map(|of| &self.histories[&of].states);
                    states.is_some_and(|all| all.iter().flat_map(voters).any(|m| m.id == id))
                };
                let left = ends.iter().filter(|id| before.contains(*id));
                let learners = left.filter(|id| !voted(**id)).count();
                *self
                    .judged
                    .entry("links up to a removed learner")
                    .or_default() += learners;
                for id in ends {
                    self.cut(i, id);
                }
            }
            Output::TwoValues { peer, slot } => {
                assert!(self.twice.is_some(), "{peer} proposed two values at {slot}");
                self.proposed_twice.insert((i, peer, slot));
            }
            Output::OtherTable { peer, epoch } => panic!("{i} and {peer} differ at epoch {epoch}"),
            _ => {}
        }
    }

    fn step(&mut self) {
        self.now += DT;
        let now = self.now;
        for (_, way) in self.ends.extract_if(.., |(at, _)| *at <= now) {
            self.wire.entry(way).or_default().push_back(Wire::End);
        }
        self.mesh();
        let ways = self.wire.iter().map(|(way, queue)| (*way, queue.len()));
        for (way, count) in ways.collect::<Vec<_>>() {
            for _ in 0..count {
                let wire = self.wire.get_mut(&way).and_then(VecDeque::pop_front);
                self.deliver(way, wire.expect("counted"));
            }
        }
        self.wire.retain(|_, queue| !queue.is_empty());
        for i in 0..self.procs.len() {
            if self.procs[i].running {
                for id in self.procs[i].links.keys().copied().collect::<Vec<_>>() {
                    self.procs[i].core.set_queued(id, 0);
                }
                // each turn, as the server: a file that waited after a crash is one for others when the log gets there
                self.bases.show(i, &mut self.procs[i].core);
                self.procs[i].core.tick(self.now);
                self.flush(i);
                self.check_lease(i);
                self.check_retired(i);
                self.turn(i);
                self.check_reply(i);
                self.check_covered(i);
                self.check_only_log(i);
            }
        }
        self.install_files();
    }

    /// r3, r7: a lease needs a majority of each open ring. a voter counts by a word of the last lease_ms that came
    /// from the wal which this history names for the id, also when the link has ended since. it says that the
    /// wal gives votes there. the one that a promotion names counts without that for lease_ms after its delivery
    fn check_lease(&self, i: usize) {
        let p = &self.procs[i];
        if p.running && p.core.role() == Role::Member && p.core.has_quorum(self.now) {
            let lease = self.lease(i);
            assert_eq!(lease, Ok(()), "{i} has a lease\n{}", self.describe());
        }
    }

    /// the ring without a majority, with the voters that count in it
    fn lease(&self, i: usize) -> Result<(), (Slot, Vec<NodeId>)> {
        let p = &self.procs[i];
        let lineage = p.core.life().lineage.expect("a history");
        let fresh = |at: u64| self.now - at <= p.cfg.lease_ms;
        let states = &self.histories[&lineage].states;
        let (cursor, known) = (p.next, table_at(states, p.next));
        // o10: a change that this node does not get
        let late = |(_, at): (&Slot, &u64)| !fresh(*at);
        if let Some((slot, _)) = p.told_of.range(cursor..).find(|told| late(*told)) {
            return Err((*slot, Vec::new()));
        }
        let votes = |id: NodeId, c: Slot| {
            let from =
                |fence: Option<Slot>, cursor: Slot| fence.is_some_and(|f| f <= c.max(cursor));
            if id == p.cfg.me {
                let promotion = self.histories[&lineage].promotion(id, p.cfg.uid);
                let fence = promotion.map_or(0, |(_, ring)| ring.start);
                return p.serves() && from(Some(fence), cursor);
            }
            let Some(word) = p.words.get(&id).filter(|word| fresh(word.at)) else {
                return false;
            };
            let wal = self.procs[word.from].cfg.uid;
            let named = word.lineage == Some(lineage) && self.named(lineage, id) == Some(wal);
            let names = |(at, new, uid): (u64, NodeId, u64)| fresh(at) && (new, uid) == (id, wal);
            let promoted = c > cursor && p.promoted.is_some_and(names);
            let beat = &word.beat;
            named && (beat.joined && beat.born && from(beat.fence, beat.cursor) || promoted)
        };
        let later = known.pending.iter().map(|table| table.ring_start);
        for c in later.filter(|start| *start > cursor).chain([cursor]) {
            let ring = self.ring(lineage, c);
            let count = voters(ring).map(|m| m.id).filter(|id| votes(*id, c));
            let count: Vec<NodeId> = count.collect();
            if count.len() <= voters(ring).count() / 2 {
                return Err((c, count));
            }
        }
        Ok(())
    }

    fn run(&mut self, ms: u64) {
        let end = self.now + ms;
        while self.now < end {
            self.step();
        }
    }

    fn until(&mut self, what: &str, done: impl Fn(&World) -> bool) {
        let end = self.now + 6_000;
        while !done(self) {
            assert!(self.now < end, "{what}\n{}", self.describe());
            self.step();
        }
    }

    fn describe(&self) -> String {
        let of = |(i, p): (usize, &Process)| {
            format!(
                "{i}: id {}, running {}, links {:?}, list {:?}, joined {}, born {}, stopped {:?}, waits {:?}, cursor {}, fence {:?}, view {:?}, quorum {}\n",
                p.cfg.me,
                p.running,
                p.links,
                p.list(),
                p.joined,
                p.born,
                p.core.stopped(),
                p.core.join_wait(),
                p.core.cursor(),
                p.core.fence(),
                p.core.view(),
                p.core.has_quorum(self.now),
            )
        };
        self.procs.iter().enumerate().map(of).collect()
    }

    fn has_list(&self, i: usize) -> Option<Vec<u64>> {
        self.procs[i].list()
    }

    /// what the offline command judges before a first start may run again, over the directories at hand (r2)
    fn begin_again(&self, at_hand: &[usize]) -> bool {
        let voters = usize::from(self.voters);
        let blocks = voters - (voters / 2 + 1) + 1;
        let lists: Vec<Vec<u64>> = at_hand.iter().filter_map(|i| self.has_list(*i)).collect();
        let named = |list: &Vec<u64>| {
            let here = at_hand.iter().map(|i| &self.procs[*i]);
            here.filter(|p| list.contains(&p.cfg.uid))
                .collect::<Vec<_>>()
        };
        let dead = |list: &Vec<u64>| {
            let here = named(list);
            here.iter()
                .any(|p| !p.joined || p.list().as_ref() != Some(list))
                || here.iter().filter(|p| !p.born).count() >= blocks
        };
        let ids: BTreeSet<NodeId> = lists.iter().flat_map(named).map(|p| p.cfg.me).collect();
        let born = at_hand.iter().any(|i| self.procs[*i].born);
        !born && lists.iter().all(dead) && ids.len() >= blocks
    }

    /// the process alone writes the list of these links, and nobody hears its questions
    fn write_list(&mut self, i: usize, others: &[usize]) {
        for &other in others {
            self.open(i, other).expect("a link");
        }
        self.procs[i].core.tick(self.now);
        self.flush(i);
        self.wire.retain(|(_, from, _), _| *from != i);
        self.cut_off(i);
        assert!(self.has_list(i).is_some(), "{}", self.describe());
    }

    /// the directory as it was before the first of these records
    fn copy(&self, i: usize, end: fn(&WalRecord) -> bool) -> Vec<Record> {
        let dir = &self.procs[i].dir;
        let at = dir
            .iter()
            .position(|r| matches!(r, Record::Wal(r) if end(r)));
        dir[..at.expect("the record")].to_vec()
    }

    fn born(&mut self, who: &[usize]) {
        self.until("not born", |w| who.iter().all(|i| w.procs[*i].born));
    }

    /// proposes an entry there
    fn send(&mut self, i: usize) -> EntryId {
        let p = &mut self.procs[i];
        p.seq += 1;
        let id = EntryId {
            origin: p.cfg.me,
            incarnation: p.run,
            seq: p.seq,
        };
        p.core.propose(self.now, entry(id));
        self.flush(i);
        id
    }

    /// an entry of the process gets its answer, and each of these has it
    fn write(&mut self, i: usize, who: &[usize]) -> Slot {
        self.until("no majority", |w| {
            w.procs[i].serves() && w.procs[i].core.has_quorum(w.now)
        });
        let id = loop {
            let (id, installs) = (self.send(i), self.bases.installs);
            self.until("no answer to a write", |w| {
                let answered = w.answered.contains_key(&id) || w.rejected.contains(&id);
                // an install that passes the slot tells nobody what became of the entry
                answered || w.bases.installs > installs
            });
            if self.answered.contains_key(&id) {
                break id;
            }
            // it settles what the process before it left open
            self.run(20);
        };
        self.until("a node is behind", |w| who.iter().all(|i| w.has(*i, id)));
        self.answered[&id].1
    }

    /// it has delivered this answered entry, in the same history and at the same slot, or has a base file above it
    fn has(&self, i: usize, id: EntryId) -> bool {
        let (lineage, slot) = self.answered[&id];
        let p = &self.procs[i];
        let entry = |value: &Value| matches!(value, Value::Entry(entry) if entry.id == id);
        p.core.life().lineage == Some(lineage)
            && p.next > slot
            && p.known.get(&slot).map_or(slot < p.core.base(), entry)
    }

    /// the slot at which each of these has written an accept of one order of the same change
    fn voted(&self, who: &[usize], op: &Op) -> Option<(Slot, Value)> {
        let orders = |i: usize| -> Vec<(Slot, Value)> {
            let accepts = self.procs[i].dir.iter().filter_map(|r| match r {
                Record::Wal(WalRecord::Accept { values, .. }) => Some(values),
                _ => None,
            });
            let is = |value: &Value| matches!(value, Value::Config(change) if change.op == *op);
            accepts.flatten().filter(|(_, v)| is(v)).cloned().collect()
        };
        let mut first = orders(who[0]).into_iter();
        first.find(|order| who.iter().all(|i| orders(*i).contains(order)))
    }

    /// the change is chosen by these logs, and no process knows that
    fn unheard(&mut self, who: &[usize], op: &Op) -> Slot {
        self.until("no votes", |w| w.voted(who, op).is_some());
        let (slot, change) = self.voted(who, op).expect("found");
        let lineage = self.procs[who[0]].core.life().lineage.expect("a history");
        assert_eq!(self.values.get(&(lineage, slot)), Some(&change));
        assert!(self.procs.iter().all(|p| !p.known.contains_key(&slot)));
        slot
    }

    /// it has written an accept of such a value
    fn accepted(&self, i: usize, is: impl Fn(&Value) -> bool) -> bool {
        self.procs[i].dir.iter().any(|r| match r {
            Record::Wal(WalRecord::Accept { values, .. }) => values.iter().any(|(_, v)| is(v)),
            _ => false,
        })
    }

    fn table(&self, i: usize) -> &ConfigState {
        let (current, pending) = self.procs[i].core.table();
        pending.unwrap_or(current)
    }

    fn try_order(&mut self, i: usize, op: Op) -> Result<ChangeId, ConfigRefusal> {
        let expects = self.table(i).epoch;
        let p = &mut self.procs[i];
        p.seq += 1;
        let id = ChangeId {
            origin: p.cfg.me,
            incarnation: p.run,
            seq: p.seq,
        };
        let change = op.clone();
        let change = ConfigChange {
            id,
            expects,
            op: change,
        };
        let result = p.core.propose_config(self.now, change);
        self.check_order(i, (id, &op), result);
        self.flush(i);
        result.map(|()| id)
    }

    /// what process i last heard of an id
    fn word(&self, i: usize, lineage: Lineage, id: NodeId) -> Option<changes::Word> {
        let p = &self.procs[i];
        let (word, last) = (p.words.get(&id)?, p.heard.get(&id)?);
        let link = p
            .links
            .get(&id)
            .is_some_and(|(_, serial)| *serial == word.serial);
        // what comes from another history, or from a node without one, says nothing
        let link = link && word.lineage == Some(lineage);
        let (beat, silent) = (&word.beat, self.now - last);
        let suspect = p.cfg.suspect_ms;
        Some(changes::Word {
            heard: (
                link && silent + DT < suspect,
                link && silent <= suspect + DT,
            ),
            votes: beat.joined && beat.born && word.lineage == Some(lineage),
            cursor: beat.cursor,
            applied: (beat.applied, beat.applied),
            uid: beat.uid,
            beat: beat.clone(),
        })
    }

    /// 8.3 by the words that came to it
    fn check_order(
        &mut self,
        i: usize,
        (id, op): (ChangeId, &Op),
        result: Result<(), ConfigRefusal>,
    ) {
        let p = &self.procs[i];
        let Some(lineage) = p.core.life().lineage.filter(|_| p.serves()) else {
            assert!(result.is_err(), "process {i} orders without a vote");
            return;
        };
        let decided = &self.histories[&lineage].states;
        let known = table_at(decided, p.next);
        let known = with_wals(known, |id| self.births[&lineage].uid(id));
        let word = |id| self.word(i, lineage, id);
        let said = |id| p.said.get(&id).copied();
        let gone = |id| {
            let last = p.heard.get(&id);
            let late = last.is_some_and(|last| self.now - last > p.cfg.suspect_ms + DT);
            late && !p.links.contains_key(&id)
        };
        let judged = judge_order(
            (&known, decided),
            (p.cfg.me, true, p.next, p.core.base()),
            word,
            said,
            gone,
            op,
            result,
        );
        let own = (p.cfg.me, p.next, p.core.base());
        let met: Vec<_> = changes::met(&known, own, word, op).collect();
        for what in met.into_iter().chain([judged]) {
            *self.judged.entry(what).or_default() += 1;
        }
        if judged == changes::BY_A_LOG {
            let history = self.histories.get_mut(&lineage).expect("its history");
            history.by_a_log.push((id, BTreeSet::new()));
        }
    }

    /// orders the change until these have it, and its ring is in effect
    fn order(&mut self, i: usize, op: Op, who: &[usize]) {
        let epoch = self.table(i).epoch;
        let end = self.now + 6_000;
        let mut last = Ok(());
        while self.table(i).epoch == epoch {
            assert!(
                self.now < end,
                "{op:?} is not delivered: {last:?}\n{}",
                self.describe()
            );
            last = self.try_order(i, op.clone()).map(|_| ());
            self.run(100);
        }
        self.until("a change has no end", |w| {
            who.iter().all(|i| {
                let (current, pending) = w.procs[*i].core.table();
                current.epoch > epoch && pending.is_none()
            })
        });
    }

    fn add(&mut self, at: usize, i: usize, who: &[usize]) {
        let id = self.id(i);
        let (addr, kind) = (format!("n{id}:1"), Kind::Data);
        self.order(at, Op::Add { id, addr, kind }, who);
        self.until("no table", |w| w.procs[i].core.role() == Role::Learner);
    }

    fn promotion(&self, i: usize) -> Op {
        Op::Promote {
            id: self.id(i),
            uid: uid(i),
        }
    }

    fn promote(&mut self, at: usize, i: usize, who: &[usize]) {
        self.order(at, self.promotion(i), who);
        self.until("no vote", |w| w.procs[i].serves());
    }

    /// nothing but time comes, and none of these gives a vote
    fn closed(&mut self, who: &[usize]) {
        let before: Vec<bool> = who.iter().map(|i| self.procs[*i].serves()).collect();
        for i in who {
            self.send(*i);
        }
        self.run(1_000);
        for (i, before) in who.iter().zip(before) {
            assert!(
                !before && !self.procs[*i].serves(),
                "{i}\n{}",
                self.describe()
            );
        }
    }

    /// it gives itself up, and that holds after a restart too
    fn gives_up(&mut self, i: usize) -> PeerRecord {
        self.until("it goes on", |w| w.procs[i].core.stopped().is_some());
        self.restart(i);
        let dir = self.procs[i].dir.len();
        self.run(300);
        assert_eq!(self.procs[i].dir.len(), dir);
        self.procs[i].core.stopped().expect("for ever").clone()
    }

    fn goes_on(&self, who: &[usize]) {
        for i in who {
            assert_eq!(self.procs[*i].core.stopped(), None, "{i}");
        }
    }
}

// ---- schedules. voters 0, 1 and 2 are a1, b1 and c1 of the model, and later processes get the next numbers

const ANSWER: Lose = |msg| matches!(msg, Msg::JoinAck { .. });
const WORD: Lose = |msg| matches!(msg, Msg::Heartbeat(_));
const NO_WORD: Lose = |msg| !matches!(msg, Msg::Heartbeat(_));
const NO_PROPOSAL: Lose = |msg| !matches!(msg, Msg::Propose { .. });
const ALL: Lose = |_| true;

fn is_entry(value: &Value) -> bool {
    matches!(value, Value::Entry(_))
}

fn is_joined(record: &WalRecord) -> bool {
    matches!(record, WalRecord::Joined { .. })
}

fn is_born(record: &WalRecord) -> bool {
    *record == WalRecord::Born
}

fn remove(id: NodeId) -> Op {
    Op::Remove { id }
}

fn cluster(voters: u8) -> World {
    let mut w = World::new(voters);
    w.born(&(0..voters.into()).collect::<Vec<_>>());
    w
}

fn less(peer: NodeId) -> PeerRecord {
    let why = Why::SaidLess;
    PeerRecord::RolledBack { peer, why }
}

/// all three have joined, 0 and 1 are born, and 2 does not know it and has no link
fn unborn_third() -> World {
    let mut w = World::new(3);
    for i in [0, 1] {
        w.mute.push((2, i, ANSWER));
        w.mute.push((i, 2, WORD));
    }
    w.until("2 has not joined", |w| w.procs[2].joined);
    w.mute.retain(|(from, ..)| *from != 2);
    for i in [0, 1] {
        w.until("not joined", |w| w.procs[i].joined);
        w.part(i, 2);
    }
    w.born(&[0, 1]);
    w.mute.clear();
    assert!(!w.procs[2].born);
    w
}

/// each side of a split first start has its own list. nobody joins, and the command may begin again
#[test]
fn a_split_first_start_joins_nobody() {
    let mut w = World::new(3);
    let c2 = w.process(2);
    w.part(1, 2);
    w.part(0, c2);
    w.run(300);
    assert_eq!(w.has_list(0), Some(vec![100, 101, 102]));
    assert_eq!(w.has_list(1), Some(vec![100, 101, 103]));
    w.heal();
    let all = [0, 1, 2, c2];
    w.closed(&all);
    w.goes_on(&all);
    assert!(all.iter().all(|i| !w.procs[*i].joined));
    assert!(w.begin_again(&all) && w.begin_again(&[0, 1, 2]));
}

/// the list outlives the links on which it was formed
#[test]
fn a_list_outlives_the_links_that_showed_it() {
    let mut w = World::new(3);
    w.write_list(0, &[1, 2]);
    let c2 = w.process(2);
    w.part_all(2, &[0, 1]);
    w.closed(&[0, 1, c2]);
    assert_eq!(w.has_list(0), Some(vec![100, 101, 102]));
    assert!([0, 1, c2].iter().all(|i| !w.procs[*i].joined));
    assert_eq!(w.has_list(1), Some(vec![100, 101, 103]));
    assert!(w.begin_again(&[0, 1, 2, c2]));
}

/// a learner says no word that a loss of power takes back. after its promotion it completes a majority beside
/// a lost voter
#[test]
fn a_learner_is_the_same_after_a_crash_at_each_record() {
    for records in 0.. {
        let mut w = cluster(3);
        let d = w.process(3);
        w.procs[d].crash = Some(records);
        let (addr, kind) = ("n3:1".into(), Kind::Data);
        w.order(0, Op::Add { id: 3, addr, kind }, &[0, 1, 2]);
        w.write(0, &[0, 1, 2]);
        w.run(100);
        let learned = w.procs[d].running;
        if !learned {
            w.start(d);
        }
        w.order(0, w.promotion(d), &[0, 1, 2]);
        w.run(200);
        let ended = w.procs[d].running;
        if !ended {
            w.start(d);
        }
        w.until("no vote", |w| w.procs[d].serves());
        w.stop(1);
        w.procs[d].crash = None;
        w.write(0, &[0, 2, d]);
        w.goes_on(&[0, 2, d]);
        if learned && ended {
            assert!(records > 8, "{records}");
            break;
        }
    }
}

/// a list that nothing came of, beside a cluster that has answered a write
#[test]
fn an_unused_list_of_one_directory_proves_nothing() {
    let mut w = World::new(3);
    w.write_list(2, &[0, 1]);
    let c2 = w.process(2);
    w.part_all(2, &[0, 1]);
    w.born(&[0, 1, c2]);
    w.write(0, &[0, 1, c2]);
    assert!(!w.begin_again(&[2]));
    w.stop(c2);
    w.heal();
    w.run(500);
    assert!(!w.procs[2].joined);
    // it is bound to another history, so the word of this one does not end it
    w.goes_on(&[2]);
}

/// the bound of the command. a majority of the ids had a second process, and only those are at hand
#[test]
fn the_command_cannot_know_directories_that_nobody_brings() {
    let mut w = World::new(2);
    let a2 = w.process(0);
    w.write_list(a2, &[1]);
    w.part_all(a2, &[1]);
    w.born(&[0, 1]);
    w.write(0, &[0, 1]);
    assert!(w.begin_again(&[a2]));
    w.stop(0);
    w.heal();
    w.run(500);
    assert!(!w.procs[a2].joined);

    let mut w = World::new(3);
    w.write_list(1, &[0, 2]);
    let (b2, c2) = (w.process(1), w.process(2));
    w.part_all(1, &[0, 2, b2, c2]);
    w.part_all(2, &[0, 1, b2, c2]);
    w.born(&[0, b2, c2]);
    w.write(0, &[0, b2, c2]);
    assert!(w.begin_again(&[1, 2]));
    w.apart.remove(&(1, 2));
    w.closed(&[1, 2]);
}

/// an older copy hides an answered write from the command, and gives no vote itself
#[test]
fn a_copy_from_before_the_list_joins_nothing() {
    let mut w = unborn_third();
    w.write(0, &[0, 1]);
    w.stop(1);
    w.put_back(0, Vec::new());
    assert!(w.begin_again(&[0, 2]));
    w.process(1);
    w.heal();
    w.closed(&[0, 2, 3]);

    // the same with a write after a promotion, which the copy does not know
    let mut w = cluster(2);
    let c = w.process(2);
    w.add(0, c, &[0, 1]);
    w.promote(0, c, &[0, 1]);
    w.part_all(c, &[0, 1]);
    w.write(0, &[0, 1]);
    let copy = w.copy(0, is_born);
    w.put_back(0, copy);
    w.stop(1);
    assert!(w.begin_again(&[0]));
    w.closed(&[0]);
}

/// two disks of a first start are lost before anybody joined
#[test]
fn a_first_start_that_lost_its_directories_stays_closed() {
    let mut w = World::new(3);
    w.write_list(0, &[1, 2]);
    w.stop(1);
    w.stop(2);
    let (b2, c2) = (w.process(1), w.process(2));
    w.closed(&[0, b2, c2]);
    w.goes_on(&[0, b2, c2]);
    assert!(!w.begin_again(&[0, b2, c2]));
}

/// one voter alone knew of the birth, and it is lost. nothing was answered, and a directory of a second first
/// start keeps the command from saying so
#[test]
fn a_birth_that_only_a_lost_voter_knew_of_has_no_write() {
    let mut w = World::new(3);
    let second: Vec<usize> = (0..3).map(|id| w.process(id)).collect();
    for first in 0..3 {
        w.part_all(first, &second);
    }
    for from in second.iter().copied() {
        w.mute.push((from, second[0], ANSWER));
        w.mute.push((from, second[2], ANSWER));
    }
    for from in [0, 1] {
        w.mute.push((from, 2, ANSWER));
    }
    let b2 = second[1];
    w.until("no words", |w| {
        w.procs[b2].joined && [0, 1].iter().all(|id| w.procs[2].core.said(*id).is_some())
    });
    w.stop(second[0]);
    w.stop(second[2]);
    w.mute.clear();
    w.born(&[2]);
    w.stop(2);
    w.heal();
    w.closed(&[0, 1, b2]);
    assert!(w.procs[0].joined && w.procs[1].joined && w.answered.is_empty());
    assert!(!w.begin_again(&[0, 1, b2]) && w.begin_again(&[0, 1]));
}

/// a copy with `Born`. a voter that has heard of more votes knows it as old. after a restart of that one
/// nobody can, which is the limit that the runbook names
#[test]
fn a_copy_with_born_is_known_by_its_votes_alone() {
    for voters in [2, 3] {
        for forgets in [false, true] {
            let mut w = cluster(voters);
            for other in 2..voters.into() {
                w.stop(other);
            }
            let mut copy = w.copy(0, is_born);
            copy.push(Record::Wal(WalRecord::Born));
            w.write(0, &[0, 1]);
            w.put_back(0, copy);
            if forgets {
                w.restart(1);
                assert_eq!(w.open(0, 1), Ok(()));
                w.goes_on(&[0]);
            } else {
                let stop = w.gives_up(0);
                let votes = |why| matches!(why, Why::Votes { .. });
                assert!(matches!(stop, PeerRecord::RolledBack { why, .. } if votes(why)));
            }
        }
    }
}

/// nobody that runs knows that the change is chosen, so the losses count by the table before it. a pair, with
/// the lost log or an older copy in its place
#[test]
fn a_pair_that_loses_a_log_during_a_promotion_is_closed() {
    for copied in [false, true] {
        let mut w = cluster(2);
        let c = w.process(2);
        w.add(0, c, &[0, 1]);
        let copy = w.copy(0, is_born);
        w.mute.push((0, 1, NO_PROPOSAL));
        w.mute.push((0, c, ALL));
        w.try_order(0, w.promotion(c)).expect("an order");
        let slot = w.unheard(&[0, 1], &w.promotion(c));
        w.stop(0);
        w.run(20);
        if copied {
            w.put_back(0, copy);
        }
        w.heal();
        if copied {
            w.gives_up(0);
        }
        w.run(1_000);
        assert!(!w.procs[1].core.has_quorum(w.now) && !w.procs[c].joined);
        assert!(!w.procs[1].known.contains_key(&slot));
        assert_eq!(w.table(1).voters().count(), 2);
    }
}

/// four voters that lose two during a removal. three have voted for it, and each of the two that are left
/// knows two votes
#[test]
fn four_voters_that_lose_two_during_a_removal_are_closed() {
    let mut w = cluster(3);
    let d = w.process(3);
    w.add(0, d, &[0, 1, 2]);
    w.stop(1);
    w.promote(0, d, &[0, 2]);
    for (from, to) in [(0, 2), (0, d), (2, d), (d, 2), (2, 0), (d, 0)] {
        w.mute.push((from, to, NO_PROPOSAL));
    }
    w.try_order(0, remove(0)).expect("an order");
    let slot = w.unheard(&[0, 2, d], &remove(0));
    w.stop(0);
    w.heal();
    w.run(2_000);
    for i in [2, d] {
        assert!(!w.procs[i].core.has_quorum(w.now));
        assert_eq!(w.table(i).voters().count(), 4);
        assert!(!w.procs[i].known.contains_key(&slot));
    }
    // the disk of one of them was not lost
    w.start(1);
    w.write(1, &[1, 2, d]);
}

/// a refusal can answer a hello from before the join: the last answer came while the hello was on its way, and the
/// voter that reads it has heard of the birth from another one. the world drops that dial at the lineage, so the
/// refusal goes to the core by hand here, as from a server that still listens to it
#[test]
fn a_late_refusal_ends_no_log_that_has_joined() {
    let mut w = World::new(3);
    w.mute.push((2, 0, ANSWER));
    let waits = Some(Wait::Answers(vec![2]));
    w.until("no answer", |w| {
        w.procs[0].core.join_wait() == waits.as_ref()
    });
    let before = w.procs[0].core.life();
    assert!(!before.joined);
    w.part(0, 1);
    w.mute.clear();
    w.until("not born", |w| w.procs[0].joined && w.procs[1].born);
    assert_eq!(w.procs[1].core.said(0), None);
    let refusal = Refusal::RolledBack(Why::NoJoined);
    let now = w.now;
    assert_eq!(w.procs[1].core.on_hello(now, 0, before), Err(refusal));
    w.procs[0].core.on_refused(now, 1, refusal);
    w.flush(0);
    w.goes_on(&[0]);
    w.heal();
    w.write(0, &[0, 1, 2]);
}

/// a copy that nobody knows settles its old slot as a noop, which an owner may do
/// for a slot that it has not used. so a slot has two values, also when the entry was answered. a voter that has
/// passed the slot keeps the entry
#[test]
fn a_copy_that_nobody_knows_settles_its_old_slot() {
    for (voters, chosen) in [(2, true), (2, false), (3, true), (3, false)] {
        let mut w = cluster(voters);
        for other in 2..voters.into() {
            w.stop(other);
        }
        let mut copy = w.copy(0, is_born);
        copy.push(Record::Wal(WalRecord::Born));
        if chosen {
            w.write(0, &[0, 1]);
        } else {
            w.mute.push((0, 1, NO_PROPOSAL));
            w.send(0);
            w.until("no vote", |w| w.accepted(1, is_entry));
        }
        w.stop(0);
        w.restart(1);
        w.put_back(0, copy);
        w.twice = Some(BTreeSet::new());
        w.heal();
        w.run(1_000);
        w.goes_on(&[0, 1]);
        // both logs of the pair, or two of three, had the entry, also when nobody has heard so
        assert_eq!(w.twice, Some(BTreeSet::from([0])), "{voters} {chosen}");
        assert_eq!(w.procs[0].known[&0], Value::Noop);
        assert_eq!(is_entry(&w.procs[1].known[&0]), chosen, "{voters}");
        assert!(w.accepted(1, is_entry));
    }
}

/// a voter that has the first value of a ballot gives the second one no vote, and goes on.
/// those that never saw the first one choose the second. what stays of the limit too: a voter repeats its old vote
/// on a new link, and that names the slot and the ballot and no value, so the copy counts it for the second one
#[test]
fn a_second_value_of_a_ballot_gets_no_vote_and_stops_nobody() {
    for (voters, repeats) in [(3, false), (5, false), (3, true), (5, true)] {
        let mut w = cluster(voters);
        let seen: Vec<usize> = (1..usize::from(voters) / 2 + 1).collect();
        let unseen: Vec<usize> = (seen.len() + 1..voters.into()).collect();
        let mut copy = w.copy(0, is_born);
        copy.push(Record::Wal(WalRecord::Born));
        for &i in &unseen {
            w.stop(i);
        }
        w.mute.extend(seen.iter().map(|i| (*i, 0, ALL)));
        w.mute.extend(seen.iter().map(|i| (0, *i, NO_PROPOSAL)));
        for a in seen.iter().copied() {
            w.mute.extend(seen.iter().map(|b| (a, *b, ALL)));
        }
        let first = w.send(0);
        w.until("no vote", |w| seen.iter().all(|i| w.accepted(*i, is_entry)));
        w.stop(0);
        for &i in &seen {
            w.restart(i);
        }
        w.put_back(0, copy);
        w.twice = Some(BTreeSet::new());
        w.mute.clear();
        w.part_all(0, &seen);
        for &i in &unseen {
            w.start(i);
            w.part_all(i, &seen);
        }
        w.until("no lease", |w| w.procs[0].core.has_quorum(w.now));
        // the votes for the second value do not come back yet
        w.mute.extend(unseen.iter().map(|i| (*i, 0, NO_WORD)));
        if !repeats {
            w.mute.extend(seen.iter().map(|i| (*i, 0, NO_WORD)));
        }
        let second = w.send(0);
        assert_ne!(first, second);
        w.run(20);
        let before: Vec<usize> = seen.iter().map(|i| w.procs[*i].dir.len()).collect();
        for &i in &seen {
            w.apart.remove(&(0, i));
        }
        w.run(60);
        assert_eq!(w.answered.contains_key(&second), repeats, "{voters}");
        for (i, before) in seen.iter().zip(before) {
            assert!(repeats || w.proposed_twice.contains(&(*i, 0, 0)), "{i}");
            let new = &w.procs[*i].dir[before..];
            let vote = |r: &Record| matches!(r, Record::Wal(WalRecord::Accept { from: 0, .. }));
            assert!(w.procs[*i].running && !new.iter().any(vote), "{new:?}");
        }
        w.heal();
        w.until("no second value", |w| w.answered.contains_key(&second));
        w.write(1, &seen);
        w.goes_on(&(0..voters.into()).collect::<Vec<_>>());
    }
}

/// two voters have joined, and the third one never does. nobody has answered a write
#[test]
fn a_voter_that_has_joined_serves_nobody_before_the_birth() {
    for lost in [0, 1] {
        let mut w = World::new(3);
        w.mute.push((1, 2, ANSWER));
        if lost == 0 {
            w.mute.push((1, 0, ANSWER));
        }
        w.until("nobody joined", |w| {
            w.procs[1].joined && (lost == 0 || w.procs[0].joined)
        });
        w.run(300);
        w.stop(lost);
        w.heal();
        w.closed(&[1 - lost, 2]);
        assert!(w.answered.is_empty() && w.begin_again(&[1 - lost, 2]));
        // the disk was not lost
        w.start(lost);
        w.born(&[0, 1, 2]);
        w.write(0, &[0, 1, 2]);
    }
}

/// a copy from before `Born`. its peer knows it from the record alone, also when the power goes right
/// after the record
#[test]
fn a_record_of_the_birth_ends_an_older_copy() {
    let said = |r: &Record| matches!(r, Record::Note(PeerRecord::Said { born: true, .. }));
    let probe = cluster(2);
    let mut at = 0;
    for i in [0, 1] {
        at = at.max(
            probe.procs[i]
                .dir
                .iter()
                .position(said)
                .map_or(0, |at| at + 1),
        );
    }
    for crash in [None, Some(at)] {
        let mut w = World::new(2);
        w.procs[1].crash = crash;
        w.until("no word", |w| {
            w.procs[0].born && w.procs[1].dir.iter().any(said)
        });
        let copy = w.copy(0, is_born);
        w.send(0);
        if crash.is_none() {
            w.write(0, &[0, 1]);
        }
        w.stop(0);
        w.stop(1);
        w.put_back(0, copy);
        w.start(1);
        assert_eq!(w.gives_up(0), less(1), "{crash:?}");
    }
}

/// a copy from before `Joined` beside a birth. one voter has its word, and for
/// another one the missing record is enough
#[test]
fn a_copy_without_joined_beside_a_birth_ends() {
    let rolled = |stop| matches!(stop, PeerRecord::RolledBack { .. });
    let mut w = cluster(3);
    let copy = w.copy(0, is_joined);
    w.stop(1);
    w.write(0, &[0, 2]);
    w.stop(2);
    w.put_back(0, copy);
    w.start(1);
    assert!(rolled(w.gives_up(0)));
    w.start(2);
    w.write(1, &[1, 2]);

    for with_history in [false, true] {
        let mut w = World::new(3);
        w.mute.push((1, 0, ANSWER));
        w.until("no answer", |w| w.procs[1].joined && w.procs[2].joined);
        w.part(0, 2);
        w.mute.clear();
        w.born(&[0, 1, 2]);
        assert_eq!(w.procs[2].core.said(0), None);
        w.write(0, &[0, 1, 2]);
        let mut copy = w.copy(0, is_joined);
        copy.retain(|r| with_history || !matches!(r, Record::History(_)));
        w.stop(1);
        w.put_back(0, copy);
        w.heal();
        let why = Why::NoJoined;
        assert_eq!(w.gives_up(0), PeerRecord::RolledBack { peer: 2, why });
        w.start(1);
        w.write(1, &[1, 2]);
    }
}

/// a copy of a promoted voter from before its promotion. it has a part in a chosen value and does not know it
#[test]
fn a_copy_from_before_a_promotion_ends() {
    let mut w = cluster(2);
    let c = w.process(2);
    w.add(0, c, &[0, 1]);
    let copy = w.procs[c].dir.clone();
    w.promote(0, c, &[0, 1]);
    w.write(0, &[0, 1, c]);
    w.stop(1);
    w.write(0, &[0, c]);
    w.put_back(c, copy);
    w.stop(0);
    w.start(1);
    assert_eq!(w.gives_up(c), less(1));
    w.start(0);
    w.write(1, &[0, 1]);
}

/// a learner ends no log, for any host can be one. what it said counts from its vote on: the copy of voter 0 meets the
/// other old voter alone, which knows nothing, and gives itself up before it votes in the ring of node 2
#[test]
fn the_refusal_of_a_learner_counts_when_it_is_a_voter() {
    let mut w = cluster(2);
    let c = w.process(2);
    w.add(0, c, &[0, 1]);
    w.write(0, &[0, 1, c]);
    let copy = w.procs[0].dir.clone();
    w.promote(0, c, &[0, 1]);
    w.write(0, &[0, 1, c]);
    w.stop(1);
    w.write(0, &[0, c]);
    w.put_back(0, copy);
    assert!(!w.procs[0].core.may_judge(w.id(c)));
    w.run(1_000);
    w.goes_on(&[0]);
    w.part(0, c);
    w.start(1);
    let stop = w.gives_up(0);
    assert!(
        matches!(stop, PeerRecord::RolledBack { peer: 2, .. }),
        "{stop:?}"
    );
    w.write(1, &[1, c]);
}

/// RING ADD went to a wrong host, which says that this log is an old copy. what it said goes with its address, so the
/// vote of the right node ends no log
#[test]
fn the_word_of_a_wrong_host_goes_with_its_address() {
    let mut w = cluster(2);
    let c = w.process(2);
    w.add(0, c, &[0, 1]);
    let (id, now) = (w.id(c), w.now);
    for member in [0, 1] {
        let old = Refusal::RolledBack(Why::SaidLess);
        w.procs[member].core.on_refused(now, id, old);
    }
    let addr = "right:1".into();
    w.order(0, Op::SetAddr { id, addr }, &[0, 1]);
    w.promote(0, c, &[0, 1]);
    w.write(1, &[0, 1, c]);
    w.goes_on(&[0, 1, c]);
}

/// the word of a born voter ends an empty process for ever, so no second cluster comes of two of them
#[test]
fn an_empty_process_of_a_named_id_is_lost() {
    let mut w = cluster(2);
    w.write(0, &[0, 1]);
    w.stop(1);
    let b2 = w.process(1);
    let named = uid(1);
    assert_eq!(w.gives_up(b2), PeerRecord::Lost { peer: 0, named });
    w.stop(0);
    let a2 = w.process(0);
    w.closed(&[a2, b2]);
    assert_eq!(w.has_list(a2), None);
}

/// a12: a new node has met an empty second process of each voter, and with `born` these are a cluster of their own.
/// before the addition both processes of an id can have its link in turn, because here also a node dials that does not
/// name the new one. each keeps it for suspect_ms. the addition ends that: the voters take their links and keep them
#[test]
fn a_new_node_finds_the_voters_behind_their_second_processes() {
    const PAUSE: u64 = 80;
    let cases = [(false, true), (false, false), (true, true), (true, false)];
    for (wait, (born, lease)) in [0, 30, 60, 90]
        .iter()
        .flat_map(|ms| cases.map(|c| (*ms, c)))
    {
        let mut w = cluster(2);
        let c = w.process(2);
        let second = [w.process(0), w.process(1)];
        w.part_all(c, &[0, 1, second[0], second[1]]);
        for i in second {
            w.part_all(i, &[0, 1]);
        }
        if born {
            w.born(&second);
        }
        // without a lease they have a place for it, and later they keep it
        w.part(second[0], second[1]);
        w.until("a lease", |w| !second.iter().any(|i| w.has_quorum(*i)));
        w.together(c, &second);
        w.until("no link", |w| second.iter().all(|i| w.linked(c, *i)));
        if born {
            w.together(second[0], &[second[1]]);
            w.until("no lease", |w| second.iter().all(|i| w.has_quorum(*i)));
        }
        if !lease {
            w.part(0, 1);
            w.until("a lease", |w| !w.has_quorum(0) && !w.has_quorum(1));
        }
        w.together(c, &[0, 1]);
        let (mut came, mut turns) = (None, 0);
        let end = w.now + 2_000;
        while w.now < end {
            let had = w.procs[c].links.get(&0).map(|link| link.0);
            w.step();
            let has = w.procs[c].links.get(&0).map(|link| link.0);
            if has.is_some() && has != had {
                let before = came.replace(w.now);
                assert!(
                    before.is_none_or(|at| w.now - at >= PAUSE),
                    "{born} {lease}"
                );
                turns += 1;
            }
        }
        // an empty process takes no link back, and two leases both refuse the new node
        assert_eq!(turns > 1, born != lease, "{born} {lease}: {turns} turns");
        w.run(wait);
        w.together(0, &[1]);
        w.until("no lease", |w| w.has_quorum(0) && w.has_quorum(1));
        let (addr, kind) = ("n2:1".into(), Kind::Data);
        w.try_order(0, Op::Add { id: 2, addr, kind }).unwrap();
        // since when a voter that names the new node has no link to it
        let mut out = [None; 2];
        while w.procs[c].core.role() != Role::Learner {
            w.step();
            assert!(w.now < end + 1_000, "no table\n{}", w.describe());
            for i in [0, 1] {
                let names = w.procs[i]
                    .core
                    .participants()
                    .iter()
                    .any(|(id, _)| *id == 2);
                let since = out[i].filter(|_| names && !w.linked(i, c));
                out[i] = Some(since.unwrap_or(w.now));
                let ms = w.now - out[i].unwrap();
                assert!(
                    ms <= 2 * PAUSE,
                    "{born} {lease}: {i} is kept out for {ms} ms"
                );
            }
        }
        w.run(2_000);
        assert!(w.linked(0, c) && w.linked(1, c));
    }
}

/// a12: the same for a voter. it was away while each other one was replaced, so its table does not name the new ones, and
/// a second process of each of these has its link
#[test]
fn a_voter_that_was_away_finds_those_that_came_since() {
    let mut w = cluster(3);
    w.write(0, &[0, 1, 2]);
    let new = [w.process(3), w.process(4)];
    w.part_all(2, &[0, 1, new[0], new[1]]);
    for i in new {
        w.add(0, i, &[0, 1]);
        w.promote(0, i, &[0, 1, i]);
    }
    w.order(new[0], remove(0), &[1, new[0], new[1]]);
    w.order(new[0], remove(1), &new);
    // the removed ones have said their last words
    w.run(500);
    w.stop(0);
    w.stop(1);
    let second = [w.process(3), w.process(4)];
    for i in second {
        w.part_all(i, &new);
    }
    w.until("no link", |w| second.iter().all(|i| w.linked(2, *i)));
    w.together(2, &new);
    w.write(new[0], &[2, new[0], new[1]]);
    w.run(1_000);
    assert!(new.iter().all(|i| w.linked(2, *i)));
}

/// the disk of one of two born voters is lost. the third one, which has only joined, goes on with the first
#[test]
fn a_voter_that_only_joined_completes_the_majority() {
    let mut w = unborn_third();
    w.write(0, &[0, 1]);
    w.stop(1);
    let b2 = w.process(1);
    assert!(!w.begin_again(&[0, 2, b2]) && !w.begin_again(&[2, b2]));
    w.heal();
    w.gives_up(b2);
    w.write(0, &[0, 2]);
}

/// a directory that no list names does not count
#[test]
fn an_empty_directory_does_not_count_for_the_command() {
    let mut w = unborn_third();
    w.write(0, &[0, 1]);
    let c2 = w.process(2);
    assert!(!w.begin_again(&[0, 1, 2, c2]) && !w.begin_again(&[2, c2]));
    w.apart.insert((2, c2));
    w.gives_up(c2);
    w.heal();
    w.write(2, &[0, 1, 2]);
}

/// the first voters that were born have gone. a promoted one tells the birth, and before that no
/// lease counts the voter that has only joined (`check_lease`)
#[test]
fn a_promoted_voter_tells_the_birth() {
    for remove_first in [false, true] {
        let mut w = unborn_third();
        let (d, e) = (w.process(3), w.process(4));
        w.part_all(2, &[0, 1, d, e]);
        w.add(0, d, &[0, 1]);
        w.promote(0, d, &[0, 1]);
        if remove_first {
            w.stop(e);
            w.order(1, remove(0), &[1, d]);
        } else {
            w.add(0, e, &[0, 1, d]);
            w.promote(0, e, &[0, 1, d]);
        }
        let live: &[usize] = if remove_first { &[2, d] } else { &[2, d, e] };
        w.write(1, &live[1..]);
        w.stop(0);
        w.stop(1);
        w.run(500);
        assert!(!w.procs[d].core.has_quorum(w.now));
        w.heal();
        w.write(2, live);
        w.write(d, live);
    }
}

/// the hello of a connection that a newer one has overtaken says less than was heard since
#[test]
fn a_late_hello_ends_no_healthy_log() {
    for back in [false, true] {
        let mut w = World::new(3);
        let hello = if back { w.dial(0, 1) } else { w.dial(1, 0) };
        w.born(&[0, 1, 2]);
        w.until("no link", |w| w.linked(0, 1));
        assert_eq!(w.accept(hello), Err(Refusal::HaveLink));
        w.cut_off(0);
        w.cut_off(1);
        assert_eq!(w.accept(hello), Err(Refusal::HaveLink));
        w.goes_on(&[0, 1, 2]);
        w.write(0, &[0, 1, 2]);
    }
}

#[test]
fn an_only_voter_without_a_log_waits() {
    let mut w = World::new(1);
    let second = w.process(0);
    w.closed(&[0, second]);
    for i in [0, second] {
        assert_eq!(w.procs[i].core.join_wait(), Some(&Wait::OnlyVoter));
        assert!(w.procs[i].dir.is_empty());
    }
}

/// two pairs with other first states
#[test]
fn a_list_names_no_wal_of_another_first_state() {
    let mut w = World::new(2);
    let second = [w.process(0), w.process(1)];
    for i in second {
        w.stop(i);
        w.procs[i].cfg.lead_override = Some(8);
        w.start(i);
    }
    assert_eq!(w.open(0, second[1]), Err(Refusal::FirstState));
    assert_eq!(w.open(second[0], 1), Err(Refusal::FirstState));
    w.part(0, 1);
    w.stop(second[0]);
    w.closed(&[0, 1, second[1]]);
    w.heal();
    w.born(&[0, 1]);
    w.stop(0);
    w.closed(&[second[1]]);
    w.goes_on(&[0, 1, second[0], second[1]]);
}

/// the learner starts again with an empty directory while the promotion of the first one is under way
#[test]
fn a_learner_that_a_promotion_does_not_name_ends() {
    let mut w = cluster(2);
    let c = w.process(2);
    w.add(0, c, &[0, 1]);
    w.write(0, &[0, 1, c]);
    w.mute.push((0, 1, ALL));
    w.try_order(0, w.promotion(c)).expect("an order");
    w.stop(c);
    let c2 = w.process(2);
    w.until("no table", |w| w.procs[c2].core.role() == Role::Learner);
    w.mute.clear();
    let named = uid(c);
    let lost = w.gives_up(c2);
    assert!(
        matches!(lost, PeerRecord::Lost { named: n, .. } if n == named),
        "{lost:?}"
    );
    assert!(!w.procs[c2].joined);
    w.start(c);
    w.until("no vote", |w| w.procs[c].serves());
    w.stop(1);
    w.write(0, &[0, c]);
}

/// the log of the learner is lost between the order and `Joined`. the voters go on, and the id is removed
#[test]
fn a_learner_lost_during_its_promotion_is_removed() {
    for voters in [2, 3] {
        let mut w = cluster(voters);
        let old: Vec<usize> = (0..voters.into()).collect();
        let c = w.process(voters.into());
        w.add(0, c, &old);
        w.mute.extend(old.iter().map(|i| (*i, c, ALL)));
        w.order(0, w.promotion(c), &old);
        w.stop(c);
        assert!(!w.procs[c].joined);
        let c2 = w.process(voters.into());
        w.gives_up(c2);
        w.write(1, &old);
        w.order(0, remove(voters.into()), &old);
        w.write(1, &old);
    }
}

/// a dead voter is removed first and then replaced. its log comes back and gives no vote, and an empty process of
/// its id joins nothing
#[test]
fn a_dead_voter_is_replaced_and_a_removed_one_stays_out() {
    let mut w = cluster(3);
    w.write(0, &[0, 1, 2]);
    w.stop(2);
    w.order(0, remove(2), &[0, 1]);
    let d = w.process(3);
    w.add(1, d, &[0, 1]);
    w.promote(0, d, &[0, 1]);
    w.stop(0);
    w.write(1, &[1, d]);
    let slot = w.procs[1].core.cursor();
    w.start(2);
    w.run(500);
    let late = |r: &Record| match r {
        Record::Wal(WalRecord::Accept { from, .. } | WalRecord::Promise { from, .. }) => {
            *from >= slot
        }
        _ => false,
    };
    assert!(!w.procs[2].dir.iter().any(late) && !w.procs[2].core.has_quorum(w.now));
    w.stop(2);
    let c2 = w.process(2);
    w.closed(&[c2]);
    assert!(
        w.procs[c2]
            .dir
            .iter()
            .all(|r| matches!(r, Record::Note(PeerRecord::Lost { .. })))
    );
    w.start(0);
    w.write(d, &[0, 1, d]);
}

/// each voter stops after each of its records, also right after its list, and the first start still ends
#[test]
fn a_first_start_outlives_a_crash_after_each_record() {
    for (size, place) in [(2, 0), (3, 0), (DUAL, 0), (DUAL, 2)] {
        let all: Vec<usize> = (0..nodes(size).into()).collect();
        for &i in &all {
            for records in 0.. {
                let mut w = World::of(first_table(size, place));
                w.procs[i].crash = Some(records);
                w.run(200);
                let ended = w.procs[i].running;
                w.procs[i].crash = None;
                if !ended {
                    w.start(i);
                }
                w.born(&all);
                let at = if w.arbiter(i) { 1 } else { i };
                w.write(at, &all);
                if ended {
                    assert!(records > 4, "{records}");
                    break;
                }
            }
        }
    }
}

/// each id has two empty processes, and one has answered the voters of the
/// first set
#[test]
fn a_second_set_shares_no_directory_with_the_first() {
    let mut w = World::new(3);
    let (q2, r2, m2) = (w.process(0), w.process(1), w.process(2));
    // 1 and 2 join with the answers of 0, which does not join
    for from in [1, 2] {
        w.mute.push((from, 0, ANSWER));
    }
    w.part_all(0, &[r2, m2]);
    w.part_all(1, &[q2, m2]);
    w.part_all(2, &[q2, r2]);
    for (a, b) in [(q2, r2), (q2, m2), (r2, m2)] {
        w.part(a, b);
    }
    w.until("not joined", |w| w.procs[1].joined && w.procs[2].joined);
    // 0 with the second processes, and the second process of its id with 1
    w.heal();
    w.part_all(0, &[1, 2]);
    w.part_all(q2, &[2, r2]);
    w.part(1, m2);
    w.closed(&[0, 1, 2, q2, r2, m2]);
    assert!(!w.procs[0].joined && !w.procs[q2].joined);
    w.stop(q2);
    w.stop(r2);
    w.stop(m2);
    w.heal();
    w.born(&[0, 1, 2]);
    w.write(0, &[0, 1, 2]);
}

/// r6 in a first start: the link is between two histories, and `Leaving` passes. nobody waits for suspect_ms, and
/// nothing is written for it. the node comes back, and the start ends
#[test]
fn a_node_that_stops_in_a_first_start_is_missed_at_once() {
    let mut w = World::new(3);
    w.mute.extend([(0, 2, ANSWER), (1, 2, ANSWER)]);
    w.until("not joined", |w| {
        [0, 1].iter().all(|i| w.procs[*i].joined && w.linked(*i, 2))
    });
    let history = |w: &World, i: usize| w.procs[i].core.life().lineage;
    assert!(history(&w, 0).is_some() && history(&w, 2).is_none());
    w.run(20);
    let disks = [0, 1].map(|i| w.procs[i].dir.len());
    assert!([0, 1].iter().all(|i| w.procs[*i].core.view().contains(&2)));
    for (to, serial) in w.procs[2].links.clone().into_values() {
        let last = [Wire::Msg(Box::new(Msg::Leaving)), Wire::End];
        w.wire.entry((serial, 2, to)).or_default().extend(last);
    }
    w.procs[2].links.clear();
    w.procs[2].running = false;
    w.step();
    assert!([0, 1].iter().all(|i| !w.procs[*i].core.view().contains(&2)));
    w.run(20);
    assert_eq!([0, 1].map(|i| w.procs[i].dir.len()), disks);
    w.heal();
    w.start(2);
    w.born(&[0, 1, 2]);
    w.write(2, &[0, 1, 2]);
}

/// what the oracles of this file tell apart: another wal of the id, another history, an old word, a majority of the
/// old ring alone, and a value that is known but not delivered
#[test]
fn an_oracle_goes_by_the_wal_the_history_and_each_open_ring() {
    let mut w = cluster(3);
    let second: Vec<usize> = (0..3).map(|id| w.process(id)).collect();
    let d = w.process(3);
    for a in second.iter().copied() {
        w.part_all(a, &[0, 1, 2, d]);
    }
    w.born(&second);
    w.stop(2);
    w.run(300);
    assert_eq!(w.lease(0), Ok(()));
    let alone = Err((w.procs[0].core.cursor(), vec![0]));
    let word = |w: &mut World, change: fn(&mut Word)| {
        let kept = w.procs[0].words[&1].clone();
        change(w.procs[0].words.get_mut(&1).expect("a word"));
        let lease = w.lease(0);
        w.procs[0].words.insert(1, kept);
        lease
    };
    assert_eq!(word(&mut w, |_| ()), Ok(()));
    let changes: [fn(&mut Word); 4] = [
        |word| word.from = 4,
        |word| word.lineage = None,
        |word| word.at -= 201,
        |word| word.beat.born = false,
    ];
    for change in changes {
        assert_eq!(word(&mut w, change), alone);
    }

    let slot = w.write(0, &[0, 1]);
    while w.write(second[0], &second) < slot {}
    let of = |w: &World, at: Slot, i: usize| {
        let life = w.procs[i].core.life().lineage;
        let mut answered = w.answered.iter();
        let found = answered.find(|(_, (of, slot))| Some(*of) == life && *slot == at);
        *found.expect("an answer").0
    };
    let id = of(&w, slot, 0);
    assert!(
        second
            .iter()
            .all(|i| w.procs[*i].known.contains_key(&slot) && !w.has(*i, id))
    );
    let next = std::mem::replace(&mut w.procs[1].next, slot);
    assert!(!w.has(1, id));
    w.procs[1].next = next;
    assert!(w.has(1, id));

    // the learner is heard, and it does not get the change: it completes the new ring for lease_ms. the slots of
    // the silent voter stay open, so the new ring stays pending
    w.add(0, d, &[0, 1]);
    w.mute.extend([(0, d, NO_WORD), (1, d, NO_WORD)]);
    w.try_order(0, w.promotion(d)).expect("an order");
    w.until("no table", |w| w.procs[0].core.table().1.is_some());
    let start = w.table(0).ring_start;
    assert!(w.lease(0) == Ok(()) && w.procs[0].core.has_quorum(w.now));
    w.mute.extend([(0, 1, NO_WORD), (1, 0, NO_WORD)]);
    w.run(210);
    assert!(w.procs[0].core.view().contains(&3) && !w.procs[d].joined);
    assert!(w.procs[0].core.cursor() < start);
    assert_eq!(w.lease(0), Err((start, vec![0, 1])));
    assert!(!w.procs[0].core.has_quorum(w.now) && w.procs[0].core.quorum_votes(w.now) == 2);
}

// ---- walks

/// how often a walk met what it is for
type Seen = BTreeMap<&'static str, usize>;

struct Walk {
    w: World,
    /// of the cluster that was born first
    voters: Vec<usize>,
    lost: BTreeSet<usize>,
    seen: Seen,
    /// draws the planned stops alone
    stops: Rng,
}

impl Walk {
    fn rare(&mut self, one_in: u64) -> bool {
        self.w.rng.below(one_in) == 0
    }

    fn any(&mut self) -> usize {
        self.w.rng.below(self.w.procs.len() as u64) as usize
    }

    /// crashes after any record, links that end, pairs without a link, and writes
    fn fault(&mut self) -> usize {
        let (i, j) = (self.any(), self.any());
        if self.rare(40) && self.w.procs[i].running {
            let records = self.w.rng.below(8) as usize;
            self.w.procs[i].crash = Some(records);
        }
        if self.rare(400) && self.w.procs[i].running {
            self.w.stop(i);
        }
        let k = self.stops.below(self.w.procs.len() as u64) as usize;
        if self.stops.below(150) == 0 && self.w.procs[k].running {
            *self.seen.entry("stops").or_default() += 1;
            self.w.leave(k, &mut self.stops);
        }
        if self.rare(40) {
            let id = self.w.id(j);
            self.w.cut(i, id);
        }
        if self.rare(60) && i != j {
            self.w.part(i, j);
        }
        if self.rare(30) {
            self.w.apart.remove(&order(i, j));
        }
        if self.rare(10) && self.w.procs[i].serves() {
            self.w.send(i);
        }
        if self.rare(30) && self.w.procs[i].running {
            self.w.keep_house(i);
        }
        i
    }

    /// what stopped starts again after a while, but no lost directory
    fn revive(&mut self, down: &mut Vec<(u64, usize)>) {
        let now = self.w.now;
        for i in 0..self.w.procs.len() {
            let gone = self.w.procs[i].running || self.lost.contains(&i);
            if !gone && down.iter().all(|(_, d)| *d != i) {
                *self.seen.entry("crashes").or_default() += 1;
                down.push((now + self.w.rng.below(300), i));
            }
        }
        down.retain(|(_, i)| !self.lost.contains(i));
        let up: Vec<usize> = down
            .extract_if(.., |(at, _)| *at <= now)
            .map(|(_, i)| i)
            .collect();
        for i in up {
            self.w.start(i);
        }
    }

    fn end_faults(&mut self) {
        self.w.heal();
        for i in 0..self.w.procs.len() {
            self.w.procs[i].crash = None;
            if !self.w.procs[i].running && !self.lost.contains(&i) {
                self.w.start(i);
            }
        }
    }

    /// the faults of some time, with lost directories up to a limit
    fn faults(&mut self, ms: u64, mut may_lose: usize) {
        let end = self.w.now + ms;
        let mut down: Vec<(u64, usize)> = Vec::new();
        while self.w.now < end {
            let i = self.fault();
            if may_lose > 0 && self.rare(200) && !self.lost.contains(&i) {
                may_lose -= 1;
                self.lose(i);
            }
            self.w.step();
            self.revive(&mut down);
        }
        self.end_faults();
    }

    /// the directory is gone, and an empty one takes its place
    fn lose(&mut self, i: usize) {
        self.w.stop(i);
        self.lost.insert(i);
        *self.seen.entry("lost").or_default() += 1;
        let id = self.w.id(i);
        if self.rare(2) {
            self.w.process(id);
        }
    }

    /// how many voters can be lost more, so that a majority of the ring keeps its logs
    fn spare(&self) -> usize {
        (self.voters.len() - 1) / 2 - (self.voters.len() - self.live().len())
    }

    fn one_of(&mut self, all: &[usize]) -> usize {
        all[self.w.rng.below(all.len() as u64) as usize]
    }

    fn remove(&mut self, i: usize) {
        self.voters.retain(|v| *v != i);
        let live = self.live();
        let at = self.one_of(&live);
        let id = self.w.id(i);
        self.w.order(at, remove(id), &live);
        self.w.stop(i);
        self.lost.insert(i);
    }

    fn add(&mut self, new: usize) {
        let live = self.live();
        let at = self.one_of(&live);
        self.w.add(at, new, &live);
    }

    fn live(&self) -> Vec<usize> {
        let live = self.voters.iter().copied();
        live.filter(|i| !self.lost.contains(i)).collect()
    }

    /// each live voter gets an answer to a write, and each has every write of this history that was ever answered
    fn settle(&mut self) {
        let live = self.live();
        for &i in &live {
            if !self.w.arbiter(i) {
                self.w.write(i, &live);
            }
        }
        let lineage = self.w.procs[live[0]].core.life().lineage;
        let answered = self.w.answered.iter();
        let ours = answered.filter(|(_, (of, _))| Some(*of) == lineage);
        let ours: Vec<EntryId> = ours.map(|(id, _)| *id).collect();
        self.w.until("an answered write is missing", |w| {
            live.iter().all(|i| ours.iter().all(|id| w.has(*i, *id)))
        });
        self.w.until("a target stays open", |w| {
            live.iter().all(|i| w.is_open(*i))
        });
    }
}

fn walk(seed: u64, voters: u8) -> Seen {
    let mut w = World::new(voters);
    w.rng = Rng::new(seed);
    w.slow = [0, 10, 60][w.rng.below(3) as usize];
    for id in 0..voters.into() {
        if w.rng.below(2 * u64::from(voters)) == 0 {
            w.process(id);
        }
    }
    let count = w.procs.len();
    for a in 0..count {
        for b in a + 1..count {
            if w.rng.below(4) == 0 {
                w.part(a, b);
            }
        }
    }
    let (lost, seen) = (BTreeSet::new(), Seen::new());
    let mut walk = Walk {
        w,
        voters: Vec::new(),
        lost,
        seen,
        stops: Rng::new(!seed),
    };
    let early = usize::from(walk.rare(4));
    walk.faults(400, early);
    walk.w.run(1_000);
    let kept = |i: &usize| walk.w.procs[*i].born && !walk.lost.contains(i);
    let first = (0..walk.w.procs.len()).find(kept);
    let Some(first) = first else {
        // a split list, a lost directory, or one voter alone knew of the birth and is lost. nobody was answered
        let split = count > voters.into() || !walk.lost.is_empty();
        assert!(walk.w.answered.is_empty() && split, "{}", walk.w.describe());
        walk.seen.insert("not born", 1);
        return walk.seen;
    };
    let list = walk.w.has_list(first).expect("a birth");
    let (inside, outside): (Vec<_>, Vec<_>) =
        (0..walk.w.procs.len()).partition(|i| list.contains(&uid(*i)));
    walk.voters = inside;
    walk.settle();
    // a second whole set is another cluster, and it stays beside this one until here
    for i in outside {
        let stopped = walk.w.procs[i].core.stopped().is_some();
        *walk.seen.entry("given up").or_default() += usize::from(stopped);
        walk.w.stop(i);
        walk.lost.insert(i);
    }
    for round in 0..2 {
        let may_lose = walk.w.rng.below(walk.spare() as u64 + 1) as usize;
        walk.faults(600, may_lose);
        walk.settle();
        // a dead voter is removed before its replacement is promoted
        let voters_now = walk.voters.iter().copied();
        let mut out: Vec<_> = voters_now.filter(|i| walk.lost.contains(i)).collect();
        if out.is_empty() && walk.voters.len() > 2 && walk.rare(2) {
            out.push(walk.one_of(&walk.live()));
        }
        let new = walk.w.process(NodeId::from(voters) + round);
        let add_first = walk.rare(2);
        if add_first {
            walk.add(new);
        }
        for i in out {
            walk.remove(i);
            *walk.seen.entry("removed").or_default() += 1;
        }
        if !add_first {
            walk.add(new);
        }
        let live = walk.live();
        let at = walk.one_of(&live);
        walk.w.promote(at, new, &live);
        walk.voters.push(new);
        *walk.seen.entry("promoted").or_default() += 1;
        walk.settle();
    }
    let may_lose = walk.spare().min(1);
    walk.faults(600, may_lose);
    walk.settle();
    walk.w.check_rings();
    walk.seen.insert("writes", walk.w.answered.len());
    walk.seen.extend(std::mem::take(&mut walk.w.judged));
    walk.seen.extend(walk.w.bases.seen());
    walk.seen
}

fn walks(voters: u8, index: u64) {
    let (first, count) = selected_seeds(voters, 4, index);
    let mut all = crate::Reached::from([("walks", count)]);
    for seed in (0..count).map(|offset| first + offset) {
        let seen = std::panic::catch_unwind(|| walk(seed, voters)).unwrap_or_else(|panic| {
            eprintln!("processes n={voters} VR_SIM_SEED={seed}");
            std::panic::resume_unwind(panic)
        });
        for (what, times) in seen {
            *all.entry(what).or_default() += times as u64;
        }
    }
    eprintln!("processes n={voters} first={first} count={count}: {all:?}");
    crate::check_floors("processes", voters, &all, &FLOORS, &[]);
}

/// a tenth of what 10,000 walks of each size meet. no dual ring
const FLOORS: [(&str, [u64; 4]); 18] = [
    ("promoted", [0, 1_489, 1_149, 1_105]),
    ("removed", [0, 1_013, 972, 1_055]),
    ("lost", [0, 1_148, 1_252, 1_378]),
    ("ordered", [0, 3_992, 3_271, 3_266]),
    ("crashes", [0, 11_482, 10_872, 11_686]),
    ("stops", [0, 3_419, 3_360, 3_518]),
    ("cuts", [0, 3_391, 2_907, 3_044]),
    ("installs", [0, 1_156, 494, 315]),
    ("segments removed", [0, 3_117, 2_241, 1_947]),
    ("closed", [0, 6_271, 8_501, 11_623]),
    ("a new node lost Joined", [0, 33, 8, 1]),
    ("given up", [0, 174, 39, 13]),
    ("refused: behind", [0, 445, 140, 68]),
    (STARTS, [0, 9_545, 8_808, 9_756]),
    (OPENED, [0, 678, 760, 785]),
    (LIGHT, [0, 1_452, 1_073, 942]),
    (INSTALLS, [0, 342, 52, 8]),
    (NEWER, [0, 6_681, 4_092, 3_449]),
];

mod simulation_seeds_processes {
    macro_rules! ranges {
        ($($size:ident = $voters:literal),+) => {
            $(mod $size {
                #[test]
                fn range_0() { super::super::walks($voters, 0) }
                #[test]
                fn range_1() { super::super::walks($voters, 1) }
                #[test]
                fn range_2() { super::super::walks($voters, 2) }
                #[test]
                fn range_3() { super::super::walks($voters, 3) }
            })+
        };
    }
    ranges!(three_nodes = 3, five_nodes = 5, seven_nodes = 7);
}
