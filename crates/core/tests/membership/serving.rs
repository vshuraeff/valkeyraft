//! what stands beside each core of the world. the targets of its start and of the sign-ins (a8, b6), the list of
//! those that it works with, and messages that another history has sent
use super::bases::{accepted, witnesses};
use super::*;
use crate::common::changes::{check_participants, learns};
use crate::common::targets::{Answered, INSTALLS, STARTS, Target};
use valkeyraft_core::Skip;

pub(super) const SIGN_INS: &str = "sign-ins that open after an answer";
pub(super) const NEWER: &str = "lists beside an answer that is newer than the table";
const OPEN_RINGS: &str = "lists at rest with an open ring";
pub(super) const STRAY_VOTES: &str = "votes of another history for what was asked";

/// one run of a process
#[derive(Default)]
struct Run {
    start: Option<Target>,
    /// a target of the sign-ins, and the number of the last link before it
    sign_in: Option<(Target, u64)>,
    open: bool,
    /// it had the lease after its last turn
    held: bool,
    /// whom it has asked last for its table, and the newest one of which an answer has told: its epoch, the cursor of
    /// the one that answered, and the members
    asked: Option<NodeId>,
    told: ((u32, Slot), BTreeSet<NodeId>),
    /// a vote for the last message of each kind that asks for one
    votes: BTreeMap<&'static str, Msg>,
}

/// what a voter that has nothing of its own to tell says to this message of node `me`
fn vote_for(me: NodeId, msg: &Msg) -> Option<Msg> {
    match *msg {
        Msg::Propose { slot, .. } => Some(Msg::Accepted {
            slot,
            ballot: Ballot::implicit(me),
            skip: Skip::new(0, 0),
        }),
        Msg::Prepare {
            ballot,
            owner,
            from,
            to,
            ..
        } => Some(Msg::Promise {
            ballot,
            owner,
            from,
            to,
            accepted: Vec::new(),
            decided: Vec::new(),
            noops: Vec::new(),
        }),
        Msg::Accept {
            ballot,
            owner,
            from,
            to,
            ..
        } => Some(Msg::AcceptedRange {
            ballot,
            owner,
            from,
            to,
        }),
        _ => None,
    }
}

/// a message with votes or values that a process has really sent, the last one of each kind
type Sent = BTreeMap<(Lineage, NodeId, &'static str), Msg>;

#[derive(Default)]
pub(super) struct Serving {
    runs: BTreeMap<usize, Run>,
    answered: Answered,
    /// the ends of the rings of which each voter of the newest ring has told a process that it holds all below. what
    /// is on a disk stays there, so a restart takes none back
    closed: BTreeMap<(usize, Lineage), BTreeSet<Slot>>,
    /// the sign-ins get their targets too. each of them ends all links of its process
    pub(super) sign_ins: bool,
    sent: Sent,
}

impl World {
    /// by the votes on the disks, what is in force at this slot and what is pending
    fn known(&self, i: usize) -> Option<(Lineage, ConfigBase)> {
        let p = &self.procs[i];
        let lineage = p.core.life().lineage?;
        let states = &self.histories.get(&lineage)?.states;
        // a new node has the history before the table. after a restore that begins above slot 0
        (states[0].start <= p.next).then(|| (lineage, table_at(states, p.next)))
    }

    pub(super) fn starts(&mut self, i: usize) {
        let p = &self.procs[i];
        assert_eq!(p.core.max_accepted(), accepted(&p.dir), "process {i}");
        let target = Target::new(
            p.cfg.me,
            &p.core,
            witnesses(&p.dir, p.next),
            self.serving.answered.clone(),
        );
        self.serving.runs.entry(i).or_default().start = Some(target);
    }

    pub(super) fn forget_run(&mut self, i: usize) {
        self.serving.runs.insert(i, Run::default());
    }

    pub(super) fn answers(&mut self, lineage: Lineage, slot: Slot) {
        let last = self.serving.answered.entry(lineage).or_default();
        *last = slot.max(*last);
    }

    /// after the core has read it
    pub(super) fn beat_counts(&mut self, i: usize, id: NodeId, serial: u64) {
        let p = &self.procs[i];
        let linked = p.links.get(&id).is_some_and(|(_, open)| *open == serial);
        let word = p.words.get(&id).filter(|word| word.serial == serial);
        let (Some(word), Some(run)) = (word, self.serving.runs.get_mut(&i)) else {
            return;
        };
        // as the server does it
        if !linked || !p.running || !p.core.same_history(id) {
            return;
        }
        let own = p.core.life().lineage;
        assert!(
            own.is_some() && word.lineage == own,
            "a12: {i} counts {id} of another history"
        );
        if let Some(start) = &mut run.start {
            start.heard(id, &word.beat);
        }
        if let Some((target, _)) = run.sign_in.as_mut().filter(|(_, last)| serial > *last) {
            target.heard(id, &word.beat);
        }
    }

    /// a turn of the process has ended
    pub(super) fn turn(&mut self, i: usize) {
        let p = &self.procs[i];
        let old = self.procs.iter().any(|p| p.old);
        // an arbiter answers no client
        if !p.running || p.core.stopped().is_some() || old || self.arbiter(i) {
            let times = self.judged.entry("turns beside an older copy");
            *times.or_default() += usize::from(old);
            return;
        }
        let me = p.cfg.me;
        let table = self.known(i);
        let voter = table.is_some_and(|(_, now)| voters(&now.current).any(|m| m.id == me));
        let lease = p.core.has_quorum(self.now);
        let run = self.serving.runs.get_mut(&i).expect("it runs");
        if let Some(start) = &mut run.start
            && start.reached(&p.core, witnesses(&p.dir, p.next), p.next)
            && voter
            && p.serves()
            && lease
        {
            for (what, times) in start.counts(STARTS, &p.core) {
                *self.judged.entry(what).or_default() += times;
            }
            run.start = None;
            (run.open, run.held) = (true, true);
        }
        if run.start.is_some() || !self.serving.sign_ins {
            return;
        }
        if !lease {
            (run.open, run.sign_in) = (false, None);
            if std::mem::take(&mut run.held) {
                self.reopen(i);
            }
            return;
        }
        run.held = true;
        if !run.open && run.sign_in.is_none() {
            let target = Target::new(
                me,
                &p.core,
                witnesses(&p.dir, p.next),
                self.serving.answered.clone(),
            );
            run.sign_in = Some((target, self.serial));
            self.reopen(i);
            return;
        }
        if let Some((target, _)) = &mut run.sign_in
            && target.reached(&p.core, witnesses(&p.dir, p.next), p.next)
        {
            for (what, times) in target.counts(SIGN_INS, &p.core) {
                *self.judged.entry(what).or_default() += times;
            }
            (run.open, run.sign_in) = (true, None);
        }
    }

    fn reopen(&mut self, i: usize) {
        self.cut_off(i);
        self.dialed.retain(|(a, b), _| *a != i && *b != i);
        self.flush(i);
    }

    /// it serves, and its sign-ins are open. an arbiter has none, and nothing is judged beside an older copy
    pub(super) fn is_open(&self, i: usize) -> bool {
        let run = &self.serving.runs[&i];
        let open = run.start.is_none() && (run.open || !self.serving.sign_ins);
        open || self.arbiter(i) || self.procs.iter().any(|p| p.old)
    }

    /// the sign-ins of this process are open
    pub(super) fn signs_in(&self, i: usize) -> bool {
        self.serving.runs[&i].open
    }

    pub(super) fn start_target(&self, i: usize) -> Option<&Target> {
        self.serving.runs[&i].start.as_ref()
    }

    pub(super) fn sign_in_target(&self, i: usize) -> Option<&Target> {
        Some(&self.serving.runs[&i].sign_in.as_ref()?.0)
    }

    /// a file is about to come
    pub(super) fn installs(&mut self, i: usize) {
        let run = self.serving.runs.get_mut(&i).expect("it runs");
        // a target of the sign-ins goes with the install
        let fixed = run.start.as_mut().is_some_and(Target::installs);
        if let Some((target, _)) = &mut run.sign_in {
            target.installs();
        }
        *self.judged.entry(INSTALLS).or_default() += usize::from(fixed);
    }

    pub(super) fn installed(&mut self, i: usize) {
        let run = self.serving.runs.get_mut(&i).expect("it runs");
        if let Some(start) = &mut run.start {
            start.changed(self.procs[i].core.table(), true);
        }
        // c12: the sign-ins get a new target
        (run.open, run.sign_in) = (false, None);
    }

    /// a ring is closed once each voter of the newest one has told that it holds all below its end. it is
    /// the wal that the history names
    pub(super) fn note_closed(&mut self, i: usize) {
        let Some((lineage, table)) = self.known(i) else {
            return;
        };
        let (next, me) = (self.procs[i].next, self.procs[i].cfg.me);
        let closed = self.serving.closed.entry((i, lineage)).or_default();
        let states = self.histories[&lineage].states.iter();
        let ends = states
            .take_while(|state| state.epoch <= table.newest().epoch)
            .filter(|state| state.ring_start == state.start && state.start > 0)
            .map(|state| state.start)
            .filter(|end| *end <= next && !closed.contains(end));
        let ends: Vec<Slot> = ends.collect();
        if ends.is_empty() {
            return;
        }
        let told = voters(table.newest()).filter(|m| m.id != me).map(|m| {
            let uid = self.named(lineage, m.id);
            let wal = self.procs.iter().position(|p| Some(p.cfg.uid) == uid);
            wal.map_or(0, |j| self.bases.told(i, j))
        });
        let all = told.min().unwrap_or(Slot::MAX);
        let closed = self.serving.closed.entry((i, lineage)).or_default();
        closed.extend(ends.into_iter().filter(|end| *end <= all));
    }

    /// the epochs of all states that its log names. a new process that waits for a table has none
    fn knows(&self, i: usize) -> BTreeSet<u32> {
        let p = &self.procs[i];
        let mut knows = BTreeSet::new();
        if !p.cfg.base.current.members.is_empty() {
            knows.insert(p.cfg.base.current.epoch);
        }
        for record in &p.dir {
            match record {
                Record::Wal(record) => learns(&mut knows, record),
                Record::Segment(segment) => knows.extend(segment.epochs()),
                _ => {}
            }
        }
        knows
    }

    /// only the answer to the last question counts, and only over a link of one history. a new process can take its
    /// history with the table, and it takes a table that has it as a learner alone
    pub(super) fn told_table(
        &mut self,
        i: usize,
        id: NodeId,
        theirs: Option<Lineage>,
        now: &ConfigBase,
    ) {
        let own = self.procs[i].core.life().lineage;
        let me = self.id(i);
        let learns = now.newest().members.iter().any(|m| m.id == me && !m.voting);
        let new = self.knows(i).is_empty();
        let same = theirs.is_some() && (own == theirs || new && own.is_none());
        let fits = same && (learns || !new);
        let ids = now.newest().members.iter().chain(voters(&now.current));
        let run = self.serving.runs.get_mut(&i).expect("it runs");
        if run.asked.take_if(|asked| *asked == id).is_some() && fits {
            let age = (now.newest().epoch, now.at);
            if age >= run.told.0 {
                run.told = (age, ids.map(|m| m.id).collect());
            }
        }
    }

    /// a new list of those that the process works with: it is what the history, its log and its peers give
    pub(super) fn table_changed(
        &mut self,
        i: usize,
        table: (&ConfigState, Option<&ConfigState>),
        list: &BTreeSet<NodeId>,
    ) {
        // a voter of the first state has a table before there is a history, and a new node can have members to link
        // to before it has a table
        let known = self.known(i).filter(|_| !table.0.members.is_empty());
        if let Some((_, known)) = known {
            self.note_closed(i);
            let right = (&known.current, known.pending.as_ref());
            assert_eq!(table, right, "the table of process {i}");
            self.check_list(i, list, false);
        }
        let newest = table.1.unwrap_or(table.0).epoch;
        let arbiter = self.arbiter(i);
        let run = self.serving.runs.get_mut(&i).expect("it runs");
        if arbiter {
            // it answers no client, and a jump leaves its target as it is
            run.start = None;
        }
        if !run.told.1.is_empty() && newest >= run.told.0.0 {
            (run.asked, run.told) = Default::default();
        }
        let targets = [run.start.as_mut(), run.sign_in.as_mut().map(|(t, _)| t)];
        for target in targets.into_iter().flatten() {
            target.changed(table, false);
        }
    }

    /// it works with the members of a newer table too, once an answer has told of it. an arbiter that jumps says its
    /// own table first. the last list of a call counts, as in the server (`Node::flush`). of an answer that is not newer
    /// than its own table it keeps nothing
    pub(super) fn check_told(&mut self, i: usize) {
        let (p, told) = (&self.procs[i], &self.serving.runs[&i].told);
        let newest = self.known(i).filter(|_| !self.knows(i).is_empty());
        let newest = newest.map(|(_, now)| now.newest().epoch);
        let gone = !p.running || p.core.stopped().is_some();
        if gone || told.1.is_empty() || newest >= Some(told.0.0) {
            return;
        }
        *self.judged.entry(NEWER).or_default() += 1;
        let mut ids = told.1.iter();
        assert!(
            ids.all(|id| *id == p.cfg.me || p.list.contains(id)),
            "process {i} was told of {told:?} and links to {:?}",
            p.list
        );
    }

    /// exact: nothing is on its way. whether a removed voter stays in it. after an offline recovery none of the voters
    /// before does: the log of the survivor has each slot up to there
    pub(super) fn check_list(&self, i: usize, list: &BTreeSet<NodeId>, exact: bool) -> bool {
        let (lineage, table) = self.known(i).expect("a table has a history");
        let begins = self.births[&lineage].first.start;
        let (p, run) = (&self.procs[i], &self.serving.runs[&i]);
        let closed = self.serving.closed.get(&(i, lineage));
        let all = &self.histories[&lineage].states;
        let (first, newest) = (all[0].epoch, table.newest().epoch);
        let at = |epoch: u32| (epoch - first) as usize;
        let knows = self.knows(i);
        let mut reported = BTreeSet::new();
        if run.told.0.0 > newest {
            reported.extend(&run.told.1);
        }
        // a log can hold a state that is not delivered again yet
        for epoch in knows.range(newest + 1..) {
            reported.extend(all[at(*epoch)].members.iter().map(|m| m.id));
        }
        check_participants(
            p.cfg.me,
            (&all[..=at(newest)], at(table.current.epoch), &knows),
            |end| end <= begins || closed.is_some_and(|closed| closed.contains(&end)),
            &reported,
            list,
            exact,
        )
    }

    /// at rest: its table is the one of the history, and its list is exact. the first table comes without a list
    pub(super) fn check_rest(&mut self, i: usize) {
        self.check_table(i);
        let first = self.known(i).is_none_or(|(_, now)| now.newest().epoch == 0);
        let open = !first && self.check_list(i, &self.procs[i].list, true);
        *self.judged.entry(OPEN_RINGS).or_default() += usize::from(open);
    }

    /// while there are two histories, the last message of each kind that can bring a vote or a value stays
    pub(super) fn keeps(&mut self, i: usize, to: NodeId, msg: &Msg) {
        if *msg == Msg::BaseReq {
            self.serving.runs.get_mut(&i).expect("it runs").asked = Some(to);
        }
        if self.histories.len() < 2 {
            return;
        }
        let kind = match msg {
            Msg::Propose { .. } => "propose",
            Msg::Accepted { .. } => "accepted",
            Msg::Accept { .. } => "accept",
            Msg::Prepare { .. } => "prepare",
            Msg::Promise { .. } => "promise",
            Msg::Decide { .. } => "decide",
            Msg::Entries { entries, noops } if entries.len() + noops.len() > 0 => "entries",
            _ => return,
        };
        if let Some(vote) = vote_for(self.id(i), msg) {
            let run = self.serving.runs.get_mut(&i).expect("it runs");
            run.votes.insert(kind, vote);
        }
        if let Some(lineage) = self.procs[i].core.life().lineage {
            let key = (lineage, self.id(i), kind);
            self.serving.sent.insert(key, msg.clone());
        }
    }

    /// over a link between two histories, and over one that this process has refused, no vote and no
    /// value comes. what a process of the other history has sent reaches the core as a word of this peer, and then a
    /// vote for each thing that this process has asked last: the other history can have the same ballots
    pub(super) fn strays(&mut self, i: usize, peer: NodeId, what: &'static str) {
        let own = self.procs[i].core.life().lineage;
        let mut sent = self.serving.sent.clone();
        sent.retain(|(of, ..), _| own != Some(*of));
        if sent.keys().any(|(_, id, _)| *id == peer) {
            sent.retain(|(_, id, _), _| *id == peer);
        }
        if sent.is_empty() || !self.procs[i].running || self.procs[i].core.stopped().is_some() {
            return;
        }
        let link = |w: &World| w.procs[i].links.get(&peer).map(|(_, serial)| *serial);
        let before = link(self);
        // what the time alone brings comes before
        self.procs[i].core.tick(self.now);
        let holds = |w: &World| {
            let p = &w.procs[i];
            (p.dir.len(), p.next, p.core.cursor())
        };
        // and what it brings that the peer is heard at all: a revocation takes its next range in each call
        let (owner, from, to) = (0, 0, 0);
        for _ in 0..100 {
            let (values, before) = (Vec::new(), holds(self));
            let nothing = Msg::Decide {
                owner,
                from,
                to,
                values,
            };
            self.procs[i].core.on_message(self.now, peer, nothing);
            self.flush(i);
            if holds(self) == before {
                break;
            }
        }
        let votes = self.serving.runs[&i].votes.clone();
        let sent = sent.into_values().map(|msg| (msg, what));
        let votes = votes.into_values().map(|msg| (msg, STRAY_VOTES));
        for (msg, what) in sent.chain(votes) {
            // nothing comes over a link that has ended meanwhile
            if !self.procs[i].running || link(self) != before {
                return;
            }
            let before = holds(self);
            self.procs[i].core.on_message(self.now, peer, msg.clone());
            self.flush(i);
            assert!(
                self.procs[i].running && holds(self) == before,
                "process {i} takes {msg:?} of another history from {peer}"
            );
            *self.judged.entry(what).or_default() += 1;
        }
    }

    /// the same on each link whose ends have not one history. a peer that has ended its side sends nothing more
    pub(super) fn stray_links(&mut self) {
        let of = |w: &World, i: usize| w.procs[i].core.life().lineage;
        for i in 0..self.procs.len() {
            let ids: Vec<NodeId> = self.procs[i].links.keys().copied().collect();
            for id in ids {
                let to = self.procs[i].links.get(&id).map(|(j, _)| *j);
                if to.is_some_and(|j| self.linked(i, j) && of(self, j) != of(self, i)) {
                    self.strays(i, id, "messages of another history on a link");
                }
            }
        }
    }
}
