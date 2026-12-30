//! an exhaustive small model of the rule "one id, one log": how a first start makes one birth list and one
//! log for each voter, what an old copy of a directory may do, and which log a promotion is for. it is
//! written from the text of the rules and shares no code with the core. a breadth-first search visits every
//! state of a small cluster, so the first schedule that breaks a property is a shortest one.
//!
//! a directory has a uid: a1 and a2 are two directories of the id a. an output leaves only after the sync
//! of what it rests on, so a crash between a write and its sync is a crash before or after the step that
//! writes. the one record without a sync of its own is an entry that a learner has delivered.
//!
//! the words of the rules. the list (V): the uid of each voter of the first table. Joined: the log has the
//! answer of each other voter to its question. Born: a node knows that each log of the list has Joined
//! (a12). a record keeps what another voter said about its log
//!
//! readings, where the text is open. each one allows more than the other reading would:
//!  1. a process that has written its list has the lineage of that list, also before Joined (r1)
//!  2. once a node writes its list, it refuses any other uid for a voter on that list
//!  3. the refusal of an old copy can get lost, and the copy goes on with other peers (r1)
//!  4. a word counts only from its synced record (b4). born of a learner has no record, because a record
//!     belongs to a voter
//!  5. a crash can take an entry that a learner has delivered, until its Born is synced (a11, r3)
//!  6. a proposal, a promise and a vote can come at any later time, also from a process that is gone
//!  7. the model ignores the vote count in a hello because the count is volatile
//!  8. "begin again" is judged for each choice of the directories at hand (r2)
//!  9. an acceptor takes a second value of its ballot, which an owner sends that has forgotten the first one
//! 10. a change of the members and all slots below its start are one decision of the ring before it
//!
//! not in the model: time and leases, the window, an arbiter (r4), the retirement of a ring (r7), the
//! offline command, and an entry or a base file between two lineages

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Instant;

const IDS: usize = 5;
const DIRS: usize = 6;
/// what a wal holds and what a node says
const JOINED: u8 = 1;
const BORN: u8 = 2;
/// a directory whose process has given up its log for ever, and one whose disk is lost
const STOPPED: u8 = 1;
const DESTROYED: u8 = 2;
/// values of the slot. a vote is ballot * 3 + value
const NOOP: u8 = 2;
/// the claim of the owner at ballot 0. the votes hold the owner and the ids that have taken it
const CLAIM: usize = NOOP as usize;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Change {
    Promote,
    Remove(usize),
}

#[derive(Clone, Copy)]
struct Size {
    name: &'static str,
    /// directories of each id of the first table
    dirs: &'static [usize],
    /// directories of one more id, which follows the log
    learner: usize,
    changes: &'static [Change],
    /// ballots above 0 of the slot, or no slot
    ballots: Option<u8>,
    /// one copy of a directory is made at any time and put back at any later time
    copy: bool,
    losses: u8,
    /// the first state of each directory without uids (r5): empty when all have one
    identity: &'static [u8],
    /// links with two ends and with what was said on them. without it two running processes that accept
    /// each other can always exchange what they say at that moment
    links: bool,
    symmetry: bool,
}

const SIZE: Size = Size {
    name: "1 1 1",
    dirs: &[1, 1, 1],
    learner: 0,
    changes: &[],
    ballots: None,
    copy: false,
    losses: 3,
    identity: &[],
    links: false,
    symmetry: true,
};

#[derive(Clone, Copy, PartialEq)]
enum Again {
    /// each list at hand is dead, and enough ids have a directory that such a list names
    ByIds,
    /// each list at hand is dead
    ByList,
    /// enough directories with one list that names them have no Born
    OneList,
    /// enough directories have no Born
    Each,
}

/// each flag is one rule, and a mutant is a set without one of them
#[derive(Clone, Copy)]
struct Rules {
    /// a12: the list is written before the first question and the first answer, from the own links
    list_first: bool,
    /// a12: a vote needs Born
    born: bool,
    /// r1: a vote needs Joined too, and a wal of the list without Joined that hears born stops
    joined_too: bool,
    /// r1: a hello that says less than the record of its uid is refused
    hello_check: bool,
    /// a12: what a uid has said is written down, and it gets no second answer
    record: bool,
    /// r2: what permits to begin again
    again: Again,
    /// r3: a learner and a promoted voter say born too
    all_say_born: bool,
    /// r3: a majority counts born or a promotion
    count_born: bool,
    /// r6: a refused process without a lineage writes Lost
    lost: bool,
    /// r3: born is said from the synced record Born only, by a learner too
    born_recorded: bool,
    /// b4: the record is synced before the word counts
    record_synced: bool,
    /// b2: a process stops when its own table names another uid
    own_table: bool,
    /// b6: a table with one voter starts no cluster
    two_voters: bool,
    /// b8: the first state and the lineage are compared before the uid
    identity_first: bool,
    /// b9: only the hello of the present link is compared with the record
    link_only: bool,
    /// an answer counts only while its link has not ended. writing the list first makes this unnecessary
    answer_of_link: bool,
}

const RULES: Rules = Rules {
    list_first: true,
    born: true,
    joined_too: true,
    hello_check: true,
    record: true,
    again: Again::ByIds,
    all_say_born: true,
    count_born: true,
    lost: true,
    born_recorded: true,
    record_synced: true,
    own_table: true,
    two_voters: true,
    identity_first: true,
    link_only: true,
    answer_of_link: false,
};

/// what survives a crash
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Disk {
    /// the birth list: 0 for none, else 1 + the set of ids whose second directory it names
    list: u8,
    bits: u8,
    /// a12: what the directory of each other id in the own list has said
    heard: [u8; IDS],
    promised: u8,
    /// 0, or 1 + the vote
    accepted: u8,
    /// changes of the members that are delivered
    epoch: u8,
    /// a learner has delivered an entry that no sync covers
    entry: u8,
}

/// the end of a link at one process
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct End {
    open: u8,
    /// what the other side has said on this link. it can be gone by now
    said: u8,
    /// what a second hello of the same moment said, only without b9
    hello: u8,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Dir {
    disk: Disk,
    gone: u8,
    /// for the check: a node that says born has refused it while it had no list
    told: u8,
    up: u8,
    /// the ids whose record a loss of power has taken, only without b4
    unsynced: u8,
    /// the list of the open question, only if the node can ask before it writes its list
    ask: u8,
    /// the ids that have answered the open question
    answers: u8,
    ends: [End; DIRS],
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct State {
    dirs: [Dir; DIRS],
    /// the ids that have ever voted so. a message is never taken back
    votes: [u8; 9],
    /// for each ballot above 0 the promise of each id: 0, or 1 + what it had accepted
    promises: [[u8; IDS]; 2],
    /// 1 + the id that has begun the ballot
    revoker: [u8; 2],
    /// the ids that have ever voted for each change
    orders: [u8; 2],
    /// 1 + the directory that the promotion names
    promoted: u8,
    copy: Disk,
    /// 1 + the directory of the copy
    copied: u8,
    put_back: u8,
    /// the list and the bits of the directory that the copy has replaced: the copy takes no history away
    old_list: u8,
    old_bits: u8,
    losses: u8,
    /// for the check: the copy has exchanged something with a peer that can know it as old
    recognised: u8,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Step {
    Start(usize),
    Crash(usize),
    Link(usize, usize),
    Cut(usize, usize),
    Say(usize, usize),
    List(usize, u8),
    Ask(usize, u8),
    Answer(usize, usize),
    Joined(usize),
    Record(usize, usize),
    BornByAll(usize),
    BornByLog(usize),
    BornFrom(usize, usize),
    PowerLoss(usize),
    LateHello(usize, usize),
    OwnTable(usize),
    OldCopy(usize, usize),
    RolledBack(usize, usize),
    Refused(usize, usize),
    Destroy(usize),
    Copy(usize),
    PutBack(usize),
    Vote(usize, u8),
    Take(usize),
    Prepare(usize, u8),
    Promise(usize, u8),
    LatePromise(usize, u8),
    Order(usize, usize),
    Deliver(usize),
    DeliverLate(usize),
    Entry(usize, usize),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Broken {
    /// 1: two values of the slot, and a peer that knew the copy as old took part
    TwoValues,
    /// a limit of 1: with a copy that no peer it has met could know as old, by the synced words Joined and
    /// Born. the volatile count of votes in a hello is not judged
    TwoValuesUnseen,
    /// 2: begin again is permitted after an answered write
    BeginAgain,
    /// a limit of 2: n - m + 1 ids had a second directory, and those of the answered list are not at hand
    BeginAgainBound,
    /// a limit of 2: an old copy says yes where its own directory said no
    BeginAgainCopy,
    /// 2: a refused process begins a second cluster
    SecondStart,
    /// 3: a majority of the newest table is intact and nothing can be decided
    Closed,
    /// 3: the same, and a node admits writes
    ClosedAdmits,
    /// 3: the first start cannot end, and begin again is not permitted
    FirstStart,
    /// a limit of 3: nothing was answered, and begin again needs a directory that is lost
    ClosedLost,
    /// a limit of 3: two first starts side by side. the one with a majority at hand never answered and has
    /// no Born at hand. the other one has lost its majority and is not dead, which forbids to begin again
    ClosedBeside,
    /// a limit of 3: a change of the table is chosen, nobody who is heard knows it, and too few voters of
    /// the table before it are left
    ClosedUnknown,
    /// 4: Born, and a wal of the list has no Joined
    BornWithoutJoined,
    /// 3: a log that is the one of its id has given itself up
    GaveUp,
    /// 1: one lineage holds two first states
    TwoFirstStates,
    /// an empty process has begun a cluster alone
    Alone,
}

impl Broken {
    /// what the rules do not promise, for the output
    fn limit(self) -> &'static str {
        match self {
            Broken::TwoValuesUnseen => {
                " (limit: no peer that has exchanged with the copy knew by a synced Joined or Born that it is \
                 old. the volatile count of votes in a hello is not in the model)"
            }
            Broken::BeginAgainBound => " (limit: enough ids had a second directory)",
            Broken::BeginAgainCopy => {
                " (limit: the directory itself says no, its old copy says yes)"
            }
            Broken::ClosedLost => {
                " (limit: nothing was answered, and too many directories are lost)"
            }
            Broken::ClosedBeside => {
                " (limit: another first start has lost its majority, and it can have answered)"
            }
            Broken::ClosedUnknown => {
                " (limit: nobody who is heard knows that the change is chosen)"
            }
            _ => "",
        }
    }
}

struct Permutation {
    dirs: [usize; DIRS],
    ids: [usize; IDS],
    lists: [u8; 33],
    masks: [u8; 32],
}

struct Model {
    size: Size,
    rules: Rules,
    /// ids of the first table, and of all
    first: usize,
    ids: usize,
    dirs: usize,
    id: [usize; DIRS],
    /// the first directory of each id
    base: [usize; IDS],
    /// the voters of each ring
    tables: Vec<u8>,
    words: usize,
    permutations: Vec<Permutation>,
}

fn majority(mask: u8) -> u32 {
    mask.count_ones() / 2 + 1
}

impl Model {
    fn new(size: Size, rules: Rules) -> Self {
        let first = size.dirs.len();
        let ids = first + usize::from(size.learner > 0);
        let (mut id, mut base, mut dirs) = ([0; DIRS], [0; IDS], 0);
        for (i, base) in base.iter_mut().enumerate().take(ids) {
            *base = dirs;
            for _ in 0..size.dirs.get(i).copied().unwrap_or(size.learner) {
                id[dirs] = i;
                dirs += 1;
            }
        }
        let mut tables = vec![(1u8 << first) - 1];
        for change in size.changes {
            let table = tables[tables.len() - 1];
            tables.push(match change {
                Change::Promote => table | 1 << first,
                Change::Remove(id) => table & !(1 << id),
            });
        }
        let mut model = Model {
            size,
            rules,
            first,
            ids,
            dirs,
            id,
            base,
            tables,
            words: 0,
            permutations: Vec::new(),
        };
        let mut bits = 0;
        model.fields(&mut State::default(), &mut |_, width| bits += width);
        model.words = bits.div_ceil(64) as usize;
        model.permutations = model.permutations();
        model
    }

    fn start(&self) -> State {
        let mut s = State::default();
        for u in 0..self.dirs {
            s.dirs[u].up = u8::from(!self.size.links);
            // the learner is added and has taken the lineage
            s.dirs[u].disk.list = u8::from(self.id[u] == self.first);
        }
        s
    }

    /// every field of a state with its width. packing and unpacking use the same list
    fn fields(&self, s: &mut State, f: &mut impl FnMut(&mut u8, u32)) {
        let second = self.size.dirs.contains(&2);
        let list = if second { self.first as u32 + 1 } else { 1 };
        let log = self.size.ballots.is_some();
        let disk = |disk: &mut Disk, f: &mut dyn FnMut(&mut u8, u32)| {
            f(&mut disk.list, list);
            f(&mut disk.bits, 2);
            for heard in &mut disk.heard[..self.ids] {
                f(heard, 2);
            }
            if log {
                f(&mut disk.promised, 2);
                f(&mut disk.accepted, 4);
            }
            if !self.size.changes.is_empty() {
                f(&mut disk.epoch, 2);
            }
            if self.size.learner > 0 {
                f(&mut disk.entry, 1);
            }
        };
        for u in 0..self.dirs {
            let dir = &mut s.dirs[u];
            disk(&mut dir.disk, f);
            f(&mut dir.gone, 2);
            f(&mut dir.told, u32::from(second));
            f(&mut dir.up, 1);
            f(&mut dir.answers, self.first as u32);
            if !self.rules.list_first {
                f(&mut dir.ask, list);
            }
            if !self.rules.record_synced {
                f(&mut dir.unsynced, self.ids as u32);
            }
            if self.size.links {
                for (q, end) in dir.ends[..self.dirs].iter_mut().enumerate() {
                    if self.id[q] != self.id[u] {
                        f(&mut end.open, 1);
                        f(&mut end.said, 2);
                        if !self.rules.link_only {
                            f(&mut end.hello, 2);
                        }
                    }
                }
            }
        }
        if log {
            for votes in &mut s.votes {
                f(votes, self.ids as u32);
            }
            for ballot in 0..2 {
                f(&mut s.revoker[ballot], 3);
                for promise in &mut s.promises[ballot][..self.ids] {
                    f(promise, 4);
                }
            }
        }
        for orders in &mut s.orders[..self.size.changes.len()] {
            f(orders, self.ids as u32);
        }
        if self.size.learner == 2 {
            f(&mut s.promoted, 3);
        }
        if self.size.copy {
            disk(&mut s.copy, f);
            f(&mut s.copied, 3);
            f(&mut s.put_back, 1);
            f(&mut s.recognised, 1);
            f(&mut s.old_list, list);
            f(&mut s.old_bits, 2);
        }
        f(&mut s.losses, 3);
    }

    fn pack(&self, s: &State) -> [u64; 8] {
        let (mut key, mut at) = ([0; 8], 0);
        self.fields(&mut { *s }, &mut |value, width| {
            debug_assert!(u32::from(*value) < 1 << width || width == 0 && *value == 0);
            for bit in 0..width {
                key[(at / 64) as usize] |= u64::from(*value >> bit & 1) << (at % 64);
                at += 1;
            }
        });
        key
    }

    fn unpack(&self, key: &[u64]) -> State {
        let (mut s, mut at) = (State::default(), 0);
        self.fields(&mut s, &mut |value, width| {
            for bit in 0..width {
                *value |= ((key[(at / 64) as usize] >> (at % 64) & 1) as u8) << bit;
                at += 1;
            }
        });
        s
    }

    /// the renamings that change no rule: ids with the same part, and the two directories of an id. the
    /// owner of the slot, a removed voter and the learner have parts of their own, and the slot belongs to
    /// the lineage of the first directories
    fn permutations(&self) -> Vec<Permutation> {
        let part = |id: usize| {
            let removed = self.size.changes.contains(&Change::Remove(id));
            let owner = self.size.ballots.is_some() && id == self.owner();
            let own = |u| (u < self.dirs && self.id[u] == id).then(|| self.identity(u));
            (
                self.size.dirs.get(id),
                removed,
                owner,
                own(self.base[id]),
                own(self.base[id] + 1),
            )
        };
        let mut orders = vec![vec![]];
        for _ in 0..self.ids {
            orders = orders
                .into_iter()
                .flat_map(|order: Vec<usize>| {
                    (0..self.ids)
                        .filter(|id| !order.contains(id))
                        .map(|id| [&order[..], &[id]].concat())
                        .collect::<Vec<_>>()
                })
                .collect();
        }
        orders.retain(|order| {
            order
                .iter()
                .enumerate()
                .all(|(from, &to)| part(from) == part(to))
        });
        let swaps = match self.size.ballots {
            None => (0..1usize << self.first)
                .filter(|swap| {
                    (0..self.first).all(|i| {
                        let u = self.base[i];
                        swap >> i & 1 == 0
                            || self.size.dirs[i] == 2 && self.identity(u) == self.identity(u + 1)
                    })
                })
                .collect(),
            Some(_) => vec![0],
        };
        if !self.size.symmetry {
            orders.retain(|order| order.is_sorted());
        }
        let mut all = Vec::new();
        for order in &orders {
            for &swap in &swaps {
                if !self.size.symmetry && swap != 0 {
                    continue;
                }
                let mut p = Permutation {
                    dirs: [0; DIRS],
                    ids: [0; IDS],
                    lists: [0; 33],
                    masks: [0; 32],
                };
                p.ids[..self.ids].copy_from_slice(order);
                for u in 0..self.dirs {
                    let id = self.id[u];
                    let second = (u - self.base[id]) ^ (swap >> id & 1);
                    p.dirs[u] = self.base[order[id]] + second;
                }
                for (mask, new) in p.masks.iter_mut().enumerate().take(1 << self.ids) {
                    for (from, &to) in order.iter().enumerate() {
                        *new |= ((mask >> from & 1) << to) as u8;
                    }
                }
                for set in 0..1usize << self.first {
                    p.lists[1 + set] = 1 + p.masks[set ^ swap];
                }
                all.push(p);
            }
        }
        all
    }

    fn renamed(&self, s: &State, p: &Permutation) -> State {
        let disk = |disk: &Disk| {
            let mut new = *disk;
            new.list = p.lists[usize::from(disk.list)];
            for id in 0..self.ids {
                new.heard[p.ids[id]] = disk.heard[id];
            }
            new
        };
        let named = |one: u8, names: &[usize]| match one {
            0 => 0,
            one => 1 + names[usize::from(one) - 1] as u8,
        };
        let mut new = *s;
        for u in 0..self.dirs {
            let dir = &s.dirs[u];
            let to = &mut new.dirs[p.dirs[u]];
            *to = *dir;
            to.disk = disk(&dir.disk);
            to.ask = p.lists[usize::from(dir.ask)];
            to.answers = p.masks[usize::from(dir.answers)];
            to.unsynced = p.masks[usize::from(dir.unsynced)];
            for q in 0..self.dirs {
                to.ends[p.dirs[q]] = dir.ends[q];
            }
        }
        for (new, old) in new.votes.iter_mut().zip(s.votes) {
            *new = p.masks[usize::from(old)];
        }
        for ballot in 0..2 {
            new.revoker[ballot] = named(s.revoker[ballot], &p.ids);
            new.orders[ballot] = p.masks[usize::from(s.orders[ballot])];
            for id in 0..self.ids {
                new.promises[ballot][p.ids[id]] = s.promises[ballot][id];
            }
        }
        new.old_list = p.lists[usize::from(s.old_list)];
        new.copy = disk(&s.copy);
        new.copied = named(s.copied, &p.dirs);
        new.promoted = named(s.promoted, &p.dirs);
        new
    }

    /// the one name of all states that differ by a permutation only
    fn key(&self, s: &State) -> [u64; 8] {
        if self.permutations.len() == 1 {
            return self.pack(s);
        }
        self.permutations
            .iter()
            .map(|p| self.pack(&self.renamed(s, p)))
            .min()
            .unwrap()
    }

    /// the owner of the slot: the first voter of its ring
    fn owner(&self) -> usize {
        self.tables[self.tables.len() - 1].trailing_zeros() as usize
    }

    fn identity(&self, u: usize) -> u8 {
        self.size.identity.get(u).copied().unwrap_or(0)
    }

    /// the directory that a list names for an id. for a promoted one ask voter()
    fn named(&self, list: u8, id: usize) -> usize {
        self.base[id] + usize::from((list - 1) >> id & 1)
    }

    /// the uid of a voter: from the list, or from the promotion
    fn voter(&self, s: &State, list: u8, id: usize) -> usize {
        match id < self.first {
            true => self.named(list, id),
            false => self.base[id].max(usize::from(s.promoted).saturating_sub(1)),
        }
    }

    /// the synced record of p for an id
    fn record(&self, s: &State, p: usize, id: usize) -> u8 {
        let dir = &s.dirs[p];
        if self.rules.record && dir.unsynced >> id & 1 == 0 {
            dir.disk.heard[id]
        } else {
            0
        }
    }

    fn others(&self, u: usize) -> impl Iterator<Item = usize> + '_ {
        (0..self.dirs).filter(move |&q| self.id[q] != self.id[u])
    }

    fn is_voter(&self, u: usize) -> bool {
        self.id[u] < self.first
    }

    fn says(&self, s: &State, u: usize) -> u8 {
        let disk = &s.dirs[u].disk;
        let delivered = self.rules.all_say_born
            && !self.rules.born_recorded
            && (disk.epoch > 0 || disk.entry > 0);
        disk.bits | if delivered { BORN } else { 0 }
    }

    /// r1: p has a record that u was further than it says
    fn says_less(&self, s: &State, p: usize, u: usize) -> bool {
        self.record(s, p, self.id[u]) & !self.says(s, u) != 0 && self.is_named(s, p, u)
    }

    fn is_named(&self, s: &State, p: usize, u: usize) -> bool {
        let list = s.dirs[p].disk.list;
        list != 0 && self.voter(s, list, self.id[u]) == u
    }

    /// r1: u is in the list, has no Joined, and p says born
    fn before_joined(&self, s: &State, p: usize, u: usize) -> bool {
        self.is_voter(u)
            && s.dirs[u].disk.list != 0
            && s.dirs[u].disk.list == s.dirs[p].disk.list
            && s.dirs[u].disk.bits & JOINED == 0
            && self.says(s, p) & BORN != 0
    }

    /// p was told that u was further, also when it has no record of it any more
    fn knows_as_old(&self, s: &State, p: usize, u: usize) -> bool {
        self.is_named(s, p, u) && s.dirs[p].disk.heard[self.id[u]] & !self.says(s, u) != 0
            || self.before_joined(s, p, u)
    }

    /// a12: the table of p names another uid for the id of u. it judges an open link again when it
    /// delivers a promotion
    fn names_other(&self, s: &State, p: usize, u: usize) -> bool {
        let disk = &s.dirs[p].disk;
        let table = self.tables[usize::from(disk.epoch)];
        let voter = self.is_voter(u) || self.rules.own_table && table >> self.id[u] & 1 == 1;
        disk.list != 0 && voter && self.voter(s, disk.list, self.id[u]) != u
    }

    fn runs(&self, s: &State, u: usize) -> bool {
        s.dirs[u].gone == 0 && s.dirs[u].up == 1
    }

    /// two running processes accept each other's hello now
    fn accepts(&self, s: &State, p: usize, q: usize) -> bool {
        let one = |p, q| {
            !(self.names_other(s, p, q)
                || self.rules.hello_check && self.says_less(s, p, q)
                || self.rules.joined_too && self.before_joined(s, p, q))
        };
        let same = !self.rules.identity_first || self.identity(p) == self.identity(q);
        same && self.runs(s, p) && self.runs(s, q) && one(p, q) && one(q, p)
    }

    /// what p has from q on its present link
    fn hears(&self, s: &State, p: usize, q: usize) -> Option<u8> {
        if self.size.links {
            let end = s.dirs[p].ends[q];
            return (self.runs(s, p) && end.open == 1).then_some(end.said);
        }
        self.accepts(s, p, q).then(|| self.says(s, q))
    }

    fn is_copy(&self, s: &State, u: usize) -> bool {
        s.put_back == 1 && usize::from(s.copied) == u + 1
    }

    /// p and q have exchanged something
    fn met(&self, s: &mut State, p: usize, q: usize) {
        let old = |p, q| self.is_copy(s, q) && self.knows_as_old(s, p, q);
        if self.size.copy && (old(p, q) || old(q, p)) {
            s.recognised = 1;
        }
    }

    /// this wal may vote, propose and claim
    fn has_vote(&self, disk: &Disk, u: usize) -> bool {
        let need = match (self.is_voter(u), self.rules.born, self.rules.joined_too) {
            (false, ..) | (_, false, _) => JOINED,
            (.., false) => BORN,
            _ => JOINED | BORN,
        };
        disk.bits & need == need
    }

    fn votes_in(&self, s: &State, u: usize, ring: usize) -> bool {
        self.runs(s, u)
            && self.tables[ring] >> self.id[u] & 1 == 1
            && usize::from(s.dirs[u].disk.epoch) == ring
            && self.has_vote(&s.dirs[u].disk, u)
    }

    fn change_is_chosen(&self, s: &State, change: usize) -> bool {
        s.orders[change].count_ones() >= majority(self.tables[change])
    }

    /// the values of the slot that a majority has ever voted for in one ballot. a claim needs no vote, but
    /// it is a fact for the cluster only when another node has taken it
    fn chosen(&self, s: &State) -> u8 {
        let need = majority(self.tables[self.tables.len() - 1]);
        (0..9usize)
            .filter(|&vote| s.votes[vote].count_ones() >= if vote == CLAIM { 2 } else { need })
            .fold(0, |set, vote| set | 1 << (vote % 3))
    }

    /// the process ends: what it held in memory is gone, and the other ends of its links do not know yet
    fn stop(&self, s: &mut State, u: usize) {
        let dir = &mut s.dirs[u];
        dir.answers = 0;
        dir.ask = 0;
        dir.ends = Default::default();
        dir.up = u8::from(!self.size.links);
        dir.disk.entry = 0;
    }

    /// clears what no rule reads any more, so that equal situations are one state
    fn tidy(&self, s: &mut State) {
        let copied = usize::from(s.copied).checked_sub(1).map(|u| self.id[u]);
        for (u, dir) in s.dirs.iter_mut().enumerate().take(self.dirs) {
            let voter = self.is_voter(u);
            if dir.gone != 0 {
                dir.up = 0;
                if !self.size.copy {
                    dir.told = 0;
                }
                // what a process that is gone knew of an old copy, no other one counts any more
                for (id, heard) in dir.disk.heard.iter_mut().enumerate() {
                    if copied.map_or(!self.size.copy, |copied| copied != id) {
                        *heard = 0;
                    }
                }
                dir.disk.promised = 0;
                dir.disk.accepted = 0;
                dir.disk.entry = 0;
                if dir.gone == DESTROYED {
                    dir.disk.epoch = 0;
                }
            }
            if !voter && dir.disk.bits & BORN != 0 {
                dir.disk.entry = 0;
            }
            if !self.size.copy {
                // a record tells an old copy from the log, and before Born it leads to Born
                let keep = if voter && dir.disk.bits & BORN == 0 {
                    JOINED | BORN
                } else {
                    0
                };
                for heard in &mut dir.disk.heard[..self.first] {
                    *heard &= keep;
                }
            }
        }
    }

    fn steps(&self, s: &State, out: &mut Vec<(Step, State)>) {
        let mut push = |step, mut next: State| {
            self.tidy(&mut next);
            if next != *s {
                out.push((step, next));
            }
        };
        for u in 0..self.dirs {
            self.faults(s, u, &mut push);
            if self.runs(s, u) {
                if self.is_voter(u) {
                    self.birth(s, u, &mut push);
                }
                self.words(s, u, &mut push);
                self.members(s, u, &mut push);
                if self.size.ballots.is_some() {
                    self.slot(s, u, &mut push);
                }
            }
        }
    }

    fn faults(&self, s: &State, u: usize, push: &mut impl FnMut(Step, State)) {
        let dir = &s.dirs[u];
        if self.runs(s, u) {
            let mut next = *s;
            self.stop(&mut next, u);
            push(Step::Crash(u), next);
        }
        if dir.gone != DESTROYED && s.losses < self.size.losses {
            let mut next = *s;
            self.stop(&mut next, u);
            next.dirs[u].gone = DESTROYED;
            next.losses += 1;
            push(Step::Destroy(u), next);
        }
        if !self.rules.record_synced && dir.disk.heard != [0; IDS] {
            let mut next = *s;
            self.stop(&mut next, u);
            for (id, &heard) in dir.disk.heard.iter().enumerate() {
                next.dirs[u].unsynced |= u8::from(heard != 0) << id;
            }
            push(Step::PowerLoss(u), next);
        }
        if self.size.copy && dir.gone == 0 && s.copied == 0 {
            let mut next = *s;
            next.copy = dir.disk;
            next.copied = u as u8 + 1;
            push(Step::Copy(u), next);
        }
        if usize::from(s.copied) == u + 1 && s.put_back == 0 && s.copy != dir.disk {
            let mut next = *s;
            self.stop(&mut next, u);
            (next.old_list, next.old_bits) = (dir.disk.list, dir.disk.bits);
            next.dirs[u].disk = s.copy;
            next.dirs[u].unsynced = 0;
            next.dirs[u].gone = 0;
            next.dirs[u].up = u8::from(!self.size.links);
            next.copy = Disk::default();
            next.put_back = 1;
            push(Step::PutBack(u), next);
        }
        if !self.size.links {
            return;
        }
        if dir.gone == 0 && dir.up == 0 {
            let mut next = *s;
            next.dirs[u].up = 1;
            push(Step::Start(u), next);
        }
        for q in self.others(u) {
            if dir.ends[q].open == 1 {
                let mut next = *s;
                next.dirs[u].ends[q] = End::default();
                if self.rules.answer_of_link {
                    next.dirs[u].answers &= !(1 << self.id[q]);
                }
                push(Step::Cut(u, q), next);
                let less = self.record(s, u, self.id[q]) & !dir.ends[q].hello != 0;
                if !self.rules.link_only && less && self.runs(s, u) && self.runs(s, q) {
                    let mut next = *s;
                    self.stop(&mut next, q);
                    next.dirs[q].gone = STOPPED;
                    push(Step::LateHello(q, u), next);
                }
            }
            let free = |p: usize, id: usize| {
                (0..self.dirs).all(|x| self.id[x] != id || s.dirs[p].ends[x].open == 0)
            };
            if u < q && self.accepts(s, u, q) && free(u, self.id[q]) && free(q, self.id[u]) {
                let mut next = *s;
                for (p, q) in [(u, q), (q, u)] {
                    let said = self.says(s, q);
                    let hello = if self.rules.link_only { 0 } else { said };
                    next.dirs[p].ends[q] = End {
                        open: 1,
                        said,
                        hello,
                    };
                }
                self.met(&mut next, u, q);
                push(Step::Link(u, q), next);
            }
            // the heartbeat of u reaches the end at q, also while u stops right after it
            if self.runs(s, u) && dir.ends[q].open == 1 && s.dirs[q].ends[u].open == 1 {
                let mut next = *s;
                next.dirs[q].ends[u].said = self.says(s, u);
                push(Step::Say(u, q), next);
            }
        }
    }

    /// write the birth list, collect the answers and wait for every voter to join (a12)
    fn birth(&self, s: &State, u: usize, push: &mut impl FnMut(Step, State)) {
        let me = self.id[u];
        let disk = &s.dirs[u].disk;
        let on_links = |list: u8| {
            (0..self.first).all(|id| id == me || self.hears(s, u, self.named(list, id)).is_some())
        };
        if disk.bits & JOINED == 0 && (self.first > 1 || !self.rules.two_voters) {
            for list in 1..=1u8 << self.first {
                let real =
                    (0..self.first).all(|id| (list - 1) >> id & 1 == 0 || self.size.dirs[id] == 2);
                if !real || self.named(list, me) != u || !on_links(list) {
                    continue;
                }
                let mut next = *s;
                if self.rules.list_first && disk.list == 0 {
                    next.dirs[u].disk.list = list;
                    push(Step::List(u, list), next);
                } else if !self.rules.list_first
                    && s.dirs[u].ask == 0
                    && (disk.list == 0 || disk.list == list)
                {
                    next.dirs[u].ask = list;
                    push(Step::Ask(u, list), next);
                }
            }
        }
        // u answers the question of p
        for p in self.others(u).filter(|&p| self.is_voter(p)) {
            let ask = if self.rules.list_first {
                s.dirs[p].disk.list
            } else {
                s.dirs[p].ask
            };
            let linked = self.hears(s, u, p).is_some() && self.hears(s, p, u).is_some();
            if ask == 0
                || !linked
                || s.dirs[p].disk.bits & JOINED != 0
                || self.named(ask, self.id[p]) != p
                || self.named(ask, me) != u
                || self.record(s, u, self.id[p]) & JOINED != 0
            {
                continue;
            }
            // without a list on disk the request alone supplies the list
            if disk.list == ask || !self.rules.list_first && disk.list == 0 {
                let mut next = *s;
                next.dirs[u].disk.list = ask;
                next.dirs[p].answers |= 1 << me;
                self.met(&mut next, u, p);
                push(Step::Answer(u, p), next);
            }
        }
        let all = ((1 << self.first) - 1) & !(1 << me);
        if disk.bits & JOINED == 0 && s.dirs[u].answers == all && disk.list | s.dirs[u].ask != 0 {
            let mut next = *s;
            if !self.rules.list_first {
                next.dirs[u].disk.list = s.dirs[u].ask;
                next.dirs[u].ask = 0;
            }
            next.dirs[u].disk.bits |= JOINED;
            next.dirs[u].answers = 0;
            push(Step::Joined(u), next);
        }
        if self.rules.born && disk.bits == JOINED {
            let mut next = *s;
            next.dirs[u].disk.bits |= BORN;
            let known = (0..self.first).filter(|&id| id != me).all(|id| {
                let q = self.named(disk.list, id);
                // without a record on disk we have only what the peer said on the link
                let by_link = !self.rules.record
                    && self.hears(s, u, q).is_some_and(|said| said & JOINED != 0);
                if by_link {
                    self.met(&mut next, u, q);
                }
                by_link || self.record(s, u, id) & JOINED != 0
            });
            if known {
                push(Step::BornByAll(u), next);
            }
        }
    }

    /// what u does with a word of another process
    fn words(&self, s: &State, u: usize, push: &mut impl FnMut(Step, State)) {
        let disk = &s.dirs[u].disk;
        for q in self.others(u) {
            let same = disk.list != 0 && disk.list == s.dirs[q].disk.list;
            if let Some(said) = self.hears(s, u, q).filter(|_| same) {
                let mut next = *s;
                let id = self.id[q];
                let voter = self.tables[usize::from(disk.epoch)] >> id & 1 == 1;
                if voter && self.is_named(s, u, q) {
                    next.dirs[u].disk.heard[id] |= said;
                    if said != 0 {
                        next.dirs[u].unsynced &= !(1 << id);
                    }
                    self.met(&mut next, u, q);
                    push(Step::Record(u, q), next);
                }
                let known = !voter || !self.rules.record || self.record(s, u, id) & BORN != 0;
                let ready = match self.is_voter(u) {
                    true => disk.bits == JOINED || disk.bits == 0 && !self.rules.joined_too,
                    false => self.rules.all_say_born && self.rules.born_recorded,
                };
                if self.rules.born && said & BORN != 0 && ready && known {
                    let mut next = *s;
                    next.dirs[u].disk.bits |= BORN;
                    self.met(&mut next, u, q);
                    push(Step::BornFrom(u, q), next);
                }
            }
            if !self.runs(s, q) {
                continue;
            }
            let mut give_up = |step, told: bool| {
                let mut next = *s;
                next.dirs[u].told |= u8::from(told);
                if !told || self.rules.lost {
                    self.stop(&mut next, u);
                    next.dirs[u].gone = STOPPED;
                }
                push(step, next);
            };
            if self.rules.joined_too && self.before_joined(s, q, u) {
                give_up(Step::OldCopy(u, q), false);
            }
            if self.rules.hello_check && self.says_less(s, q, u) {
                give_up(Step::RolledBack(u, q), false);
            }
            let refused = self.names_other(s, q, u) && self.says(s, q) & BORN != 0;
            let ours = !self.rules.identity_first || self.identity(u) == self.identity(q);
            if refused && ours && (disk.list == 0 || same) {
                give_up(Step::Refused(u, q), true);
            }
        }
    }

    /// the changes of the members, and the entries that a learner takes
    fn members(&self, s: &State, u: usize, push: &mut impl FnMut(Step, State)) {
        let disk = &s.dirs[u].disk;
        let delivered = !self.is_voter(u) && (disk.epoch > 0 || disk.entry > 0);
        if delivered && self.rules.all_say_born && self.rules.born_recorded {
            let mut next = *s;
            next.dirs[u].disk.bits |= BORN;
            push(Step::BornByLog(u), next);
        }
        let ring = usize::from(disk.epoch);
        if ring < self.size.changes.len() {
            if self.votes_in(s, u, ring) && (s.orders[ring] != 0 || self.may_order(s, u, ring)) {
                let mut next = *s;
                next.orders[ring] |= 1 << self.id[u];
                if s.orders[ring] != 0 || self.size.changes[ring] != Change::Promote {
                    push(Step::Order(u, ring), next);
                } else {
                    // the origin names the uid that it hears
                    for q in self.others(u).filter(|&q| self.id[q] == self.first) {
                        if self.hears(s, u, q).is_some() {
                            next.promoted = if self.size.learner == 2 {
                                q as u8 + 1
                            } else {
                                0
                            };
                            push(Step::Order(u, ring), next);
                        }
                    }
                }
            }
            let learner = !self.is_voter(u);
            if self.change_is_chosen(s, ring) && (learner || disk.bits & JOINED != 0) {
                let mut next = *s;
                next.dirs[u].disk.epoch += 1;
                next.dirs[u].disk.entry = 0;
                if learner && self.size.changes[ring] == Change::Promote {
                    let own = self.voter(s, disk.list, self.id[u]) == u;
                    if own || !self.rules.own_table {
                        next.dirs[u].disk.bits |= JOINED;
                    } else {
                        self.stop(&mut next, u);
                        next.dirs[u].gone = STOPPED;
                        push(Step::OwnTable(u), next);
                        return;
                    }
                }
                // a peer that has it brings it, or a majority decides it again
                let brings = self
                    .others(u)
                    .any(|q| self.accepts(s, u, q) && s.dirs[q].disk.epoch > disk.epoch);
                let again = (0..self.dirs)
                    .filter(|&q| self.votes_in(s, q, ring) && (q == u || self.accepts(s, u, q)))
                    .count() as u32;
                let present = brings || again >= majority(self.tables[ring]);
                push(
                    if present {
                        Step::Deliver(u)
                    } else {
                        Step::DeliverLate(u)
                    },
                    next,
                );
            }
        }
        if self.is_voter(u) || disk.epoch != 0 || disk.bits & BORN != 0 {
            return;
        }
        if self.wrote(s, disk.list) {
            for q in self.others(u) {
                if self.hears(s, u, q).is_some_and(|said| said & BORN != 0) {
                    let mut next = *s;
                    next.dirs[u].disk.entry = 1;
                    push(Step::Entry(u, q), next);
                }
            }
        }
    }

    /// the voters of a ring that u counts for a lease or for a change
    fn counted(&self, s: &State, u: usize, ring: usize) -> u32 {
        (0..self.dirs)
            .filter(|&q| self.tables[ring] >> self.id[q] & 1 == 1)
            .filter(|&q| s.dirs[q].disk.list == s.dirs[u].disk.list)
            .filter(|&q| q == u || self.accepts(s, u, q))
            .filter(|&q| {
                let bits = s.dirs[q].disk.bits;
                let need = if self.is_voter(q) && self.rules.count_born {
                    BORN
                } else {
                    JOINED
                };
                bits & need != 0 || !self.is_voter(q) && ring > usize::from(s.dirs[u].disk.epoch)
            })
            .count() as u32
    }

    fn may_order(&self, s: &State, u: usize, ring: usize) -> bool {
        self.counted(s, u, ring + 1) >= majority(self.tables[ring + 1])
    }

    /// one slot of the last ring, in the lineage of the first directories
    fn slot(&self, s: &State, u: usize, push: &mut impl FnMut(Step, State)) {
        let me = self.id[u];
        let disk = s.dirs[u].disk;
        if disk.list != 1 || !self.votes_in(s, u, self.tables.len() - 1) {
            return;
        }
        let accepted = disk.accepted.checked_sub(1);
        let vote = |vote: u8| {
            let mut next = *s;
            next.dirs[u].disk.accepted = vote + 1;
            next.dirs[u].disk.promised = disk.promised.max(vote / 3);
            next.votes[usize::from(vote)] |= 1 << me;
            next
        };
        if me == self.owner() && accepted.is_none() {
            // an owner that has forgotten its first entry has another one for the slot
            let entry = u8::from(s.votes[0] != 0);
            if disk.promised == 0 {
                push(Step::Vote(u, entry), vote(entry));
            }
            let mut next = vote(NOOP);
            if disk.promised > 0 {
                next.dirs[u].disk.accepted = 0;
            }
            push(Step::Vote(u, NOOP), next);
        }
        // the message of a process that is gone can still be on its way
        let reached = |by: usize, next: &mut State| {
            let q = self.voter(s, 1, by);
            // two ends that refused each other had no link, and a word of an earlier life is not newer
            let known =
                self.rules.hello_check && (self.says_less(s, u, q) || self.says_less(s, q, u));
            let open = s.dirs[q].gone != 0 && !known || self.accepts(s, u, q);
            if open {
                self.met(next, u, q);
            }
            open
        };
        if s.votes[CLAIM] >> self.owner() & 1 == 1 && me != self.owner() {
            let mut next = *s;
            next.votes[CLAIM] |= 1 << me;
            if reached(self.owner(), &mut next) {
                push(Step::Take(u), next);
            }
        }
        for asked in (0..9u8).filter(|&vote| usize::from(vote) != CLAIM) {
            let ballot = asked / 3;
            let by = match ballot {
                0 => self.owner(),
                _ => usize::from(s.revoker[usize::from(ballot) - 1]).wrapping_sub(1),
            };
            let old = accepted.is_some_and(|a| a / 3 > ballot || a == asked);
            if s.votes[usize::from(asked)] == 0 || by == me || ballot < disk.promised || old {
                continue;
            }
            let mut next = vote(asked);
            if reached(by, &mut next) {
                push(Step::Vote(u, asked), next);
            }
        }
        for ballot in 1..=self.size.ballots.unwrap_or(0) {
            let at = usize::from(ballot) - 1;
            let own = usize::from(s.revoker[at]) == me + 1;
            if disk.promised < ballot {
                let mut next = *s;
                next.dirs[u].disk.promised = ballot;
                next.promises[at][me] = 1 + disk.accepted;
                if own || s.revoker[at] == 0 {
                    next.revoker[at] = me as u8 + 1;
                    push(Step::Prepare(u, ballot), next);
                } else if reached(usize::from(s.revoker[at]) - 1, &mut next) {
                    push(Step::Promise(u, ballot), next);
                    // the revoker has the promise of the earlier life
                    if s.promises[at][me] != 0 {
                        next.promises[at][me] = s.promises[at][me];
                        push(Step::LatePromise(u, ballot), next);
                    }
                }
            }
            if own && disk.promised == ballot && accepted.is_none_or(|a| a / 3 < ballot) {
                let mut values = 0u8;
                for quorum in 0..1u8 << self.ids {
                    let have =
                        (0..self.ids).all(|id| quorum >> id & 1 == 0 || s.promises[at][id] != 0);
                    if have && quorum.count_ones() >= majority(self.tables[self.tables.len() - 1]) {
                        let highest = (0..self.ids)
                            .filter(|id| quorum >> id & 1 == 1)
                            .map(|id| s.promises[at][id] - 1)
                            .max();
                        values |= 1
                            << highest
                                .and_then(|a| a.checked_sub(1))
                                .map_or(NOOP, |a| a % 3);
                    }
                }
                for value in (0..3).filter(|value| values >> value & 1 == 1) {
                    push(Step::Vote(u, ballot * 3 + value), vote(ballot * 3 + value));
                }
            }
        }
    }

    /// the state with the last content of the directory that the copy has replaced: its list and its bits
    fn without_copy(&self, s: &State) -> State {
        let mut old = *s;
        if s.put_back == 1 {
            let disk = &mut old.dirs[usize::from(s.copied) - 1].disk;
            (disk.list, disk.bits) = (s.old_list, s.old_bits);
        }
        old
    }

    /// the directory has ever had a vote in this lineage. a lost disk keeps its bits in the state
    fn has_served(&self, s: &State, list: u8, u: usize) -> bool {
        let served = |s: &State| {
            let disk = &s.dirs[u].disk;
            self.is_voter(u) && disk.list == list && self.has_vote(disk, u)
        };
        served(s) || self.is_copy(s, u) && served(&self.without_copy(s))
    }

    /// a quorum write can have been answered in this lineage, now or at any time before: a majority of the
    /// first table has had a vote. each later table rests on a change that such a majority has chosen
    fn wrote(&self, s: &State, list: u8) -> bool {
        let voted = (0..self.first).filter(|&id| self.has_served(s, list, self.named(list, id)));
        voted.count() as u32 >= majority(self.tables[0])
    }

    /// r2, judged from the directories at hand, a set of them that still exist
    fn begin_again(&self, s: &State, hand: u8) -> bool {
        let need = self.first - majority(self.tables[0]) as usize + 1;
        let bits = |u: usize| s.dirs[u].disk.bits;
        let served = if self.rules.born { BORN } else { JOINED };
        let hand: Vec<usize> = (0..self.dirs)
            .filter(|&u| self.is_voter(u) && hand >> u & 1 == 1)
            .collect();
        if self.rules.again == Again::Each {
            return hand.iter().filter(|&&u| bits(u) & served == 0).count() >= need;
        }
        if hand.iter().any(|&u| bits(u) & served != 0) {
            return false;
        }
        let mut lists: Vec<u8> = hand.iter().map(|&u| s.dirs[u].disk.list).collect();
        lists.sort_unstable();
        lists.dedup();
        lists.retain(|&list| list != 0);
        let held = |list: u8, u: usize| s.dirs[u].disk.list == list;
        let named = |list: u8| {
            hand.iter()
                .copied()
                .filter(move |&u| self.named(list, self.id[u]) == u)
        };
        if self.rules.again == Again::OneList {
            return lists
                .iter()
                .any(|&l| named(l).filter(|&u| held(l, u)).count() >= need);
        }
        let dead = |l: u8| {
            let joined = |u: usize| held(l, u) && bits(u) & JOINED != 0;
            named(l).any(|u| !joined(u)) || named(l).count() >= need
        };
        let ids = lists
            .iter()
            .flat_map(|&l| named(l))
            .fold(0u8, |ids, u| ids | 1 << self.id[u]);
        !lists.is_empty()
            && lists.iter().all(|&l| dead(l))
            && (self.rules.again == Again::ByList || ids.count_ones() as usize >= need)
    }

    fn at_hand(&self, s: &State) -> u8 {
        (0..self.dirs)
            .filter(|&u| s.dirs[u].gone != DESTROYED)
            .fold(0, |set, u| set | 1 << u)
    }

    fn lists(&self, s: &State) -> Vec<u8> {
        let mut lists: Vec<u8> = (0..self.dirs)
            .filter(|&u| self.is_voter(u))
            .map(|u| s.dirs[u].disk.list)
            .chain([s.old_list])
            .collect();
        lists.sort_unstable();
        lists.dedup();
        lists.retain(|&list| list != 0);
        lists
    }

    /// "begin again" is permitted for these directories at hand, and a write was answered under each of
    /// the lists: a break of property 2, or which limit of r2 explains it
    fn begins_again(&self, s: &State, hand: u8, written: &[u8]) -> Option<Broken> {
        if !self.begin_again(s, hand) {
            return None;
        }
        // the directory itself says no where its old copy says yes
        if s.put_back == 1 && !self.begin_again(&self.without_copy(s), hand) {
            return Some(Broken::BeginAgainCopy);
        }
        // the ids whose second directory is at hand, and the one of the answered list is not
        let need = self.first - majority(self.tables[0]) as usize + 1;
        let second = |list: u8| {
            let of = |id: usize| {
                let own = self.named(list, id);
                let other = |u: usize| self.id[u] == id && hand >> u & 1 == 1;
                hand >> own & 1 == 0 && (0..self.dirs).any(other)
            };
            (0..self.first).filter(|&id| of(id)).count() >= need
        };
        Some(match written.iter().all(|&list| second(list)) {
            true => Broken::BeginAgainBound,
            false => Broken::BeginAgain,
        })
    }

    /// nothing was answered, and "begin again" would be permitted if lost directories were at hand too
    fn lost_too_many(&self, s: &State) -> bool {
        let all = self.at_hand(s);
        !self.lists(s).into_iter().any(|list| self.wrote(s, list))
            && (0..1u8 << self.dirs)
                .any(|hand| hand & all == all && hand != all && self.begin_again(s, hand))
    }

    /// the properties that one state shows
    fn broken(&self, s: &State) -> Vec<Broken> {
        let mut broken = Vec::new();
        if self.size.ballots.is_some() && self.chosen(s).count_ones() > 1 {
            broken.push(match s.recognised | (1 - s.put_back) {
                1 => Broken::TwoValues,
                _ => Broken::TwoValuesUnseen,
            });
        }
        let mut written = self.lists(s);
        written.retain(|&list| self.wrote(s, list));
        if !written.is_empty() {
            let voters = (0..self.dirs).filter(|&u| self.is_voter(u));
            let all = self.at_hand(s) & voters.fold(0, |set, u| set | 1 << u);
            let hands = (1..=all).filter(|hand| hand & !all == 0);
            broken.extend(hands.filter_map(|hand| self.begins_again(s, hand, &written)));
        }
        let before = self.without_copy(s);
        for u in (0..self.dirs).filter(|&u| self.is_voter(u)) {
            let disk = &s.dirs[u].disk;
            if disk.bits & BORN == 0 {
                continue;
            }
            if s.dirs[u].told == 1 {
                broken.push(Broken::SecondStart);
            }
            let joined = (0..self.first)
                .map(|id| self.named(disk.list, id))
                .all(|q| {
                    // also of a lost disk, and of a directory before the copy has replaced it
                    [s, &before].into_iter().any(|s| {
                        let other = &s.dirs[q].disk;
                        other.bits & JOINED != 0 && other.list == disk.list
                    })
                });
            if !joined {
                broken.push(Broken::BornWithoutJoined);
            }
        }
        for u in 0..self.dirs {
            let disk = &s.dirs[u].disk;
            if self.is_voter(u) && disk.bits & JOINED != 0 {
                let mut named = (0..self.first).map(|id| self.named(disk.list, id));
                if named.any(|q| self.identity(q) != self.identity(u)) {
                    broken.push(Broken::TwoFirstStates);
                }
                if self.first == 1 {
                    broken.push(Broken::Alone);
                }
            }
            // another directory is the one of this id, in a cluster of the same first state
            let replaced = |s: &State| {
                (0..self.dirs).any(|q| {
                    self.identity(q) == self.identity(u)
                        && s.dirs[q].disk.list != 0
                        && (s.dirs[q].disk.bits & BORN != 0 || s.dirs[q].disk.epoch > 0)
                        && self.voter(s, s.dirs[q].disk.list, self.id[u]) != u
                })
            };
            let replaced = replaced(s) || replaced(&before);
            if s.dirs[u].gone == STOPPED && !self.is_copy(s, u) && !replaced {
                broken.push(Broken::GaveUp);
            }
        }
        broken.sort_unstable();
        broken.dedup();
        broken
    }

    /// the newest ring that somebody can still tell, for one lineage
    fn newest(&self, s: &State, list: u8) -> usize {
        (0..self.dirs)
            .filter(|&u| s.dirs[u].gone != DESTROYED && s.dirs[u].disk.list == list)
            // a process that the table does not name has stopped and tells nobody
            .filter(|&u| s.dirs[u].gone == 0 || self.voter(s, list, self.id[u]) == u)
            // nobody hears an old copy that has given up or that a peer refuses
            .filter(|&u| {
                let refused = |p: usize| s.dirs[p].gone == 0 && self.says_less(s, p, u);
                !self.is_copy(s, u) || s.dirs[u].gone == 0 && !(0..self.dirs).any(refused)
            })
            .map(|u| usize::from(s.dirs[u].disk.epoch))
            .max()
            .unwrap_or(0)
    }

    /// a new ballot can be won now, or the cluster can begin again
    fn can_decide(&self, s: &State) -> bool {
        self.begin_again(s, self.at_hand(s))
            || self.lists(s).into_iter().any(|list| {
                let ring = self.newest(s, list);
                let votes = |u: usize| s.dirs[u].disk.list == list && self.votes_in(s, u, ring);
                (0..self.dirs).filter(|&p| votes(p)).any(|p| {
                    let with =
                        (0..self.dirs).filter(|&q| votes(q) && (q == p || self.accepts(s, p, q)));
                    with.count() as u32 >= majority(self.tables[ring])
                })
            })
    }

    /// two first starts side by side, and one of them is closed. a list with a majority at hand has no Born at hand and never answered
    /// a write. another list has lost its majority, and by r2 it is not dead: it can have answered. this is
    /// the condition of "begin again", so it shows that the answer is no, not that each such no is necessary
    fn is_beside(&self, s: &State, lists: &[u8], closed: u8) -> bool {
        let named = |list: u8| {
            let named = (0..self.first).map(move |id| &s.dirs[self.named(list, id)]);
            named.filter(|dir| dir.gone != DESTROYED)
        };
        let majority_at_hand = |list: u8| named(list).count() as u32 >= majority(self.tables[0]);
        let born =
            |list: u8| named(list).any(|dir| dir.disk.list == list && dir.disk.bits & BORN != 0);
        let quiet = |&list: &u8| !majority_at_hand(list) || !born(list) && !self.wrote(s, list);
        // shown and not dead: too few of its directories are at hand, and each one has Joined
        let need = self.first - majority(self.tables[0]) as usize + 1;
        let joined = |list: u8, dir: &Dir| dir.disk.list == list && dir.disk.bits & JOINED != 0;
        let open = |list: u8| {
            let count = named(list).count();
            count > 0 && count < need && named(list).all(|dir| joined(list, dir))
        };
        let forbids =
            |&list: &u8| list != closed && !majority_at_hand(list) && (born(list) || open(list));
        majority_at_hand(closed) && lists.iter().all(quiet) && lists.iter().any(forbids)
    }

    /// how a state from which nothing can be decided breaks property 3, or which limit explains it
    fn closed(&self, s: &State) -> Vec<Broken> {
        let served = |list: u8| (0..self.dirs).any(|u| self.has_served(s, list, u));
        let lists = self.lists(s);
        if !lists.iter().any(|&list| served(list)) {
            // each id has a directory with the same first state whose process can run
            let whole = |of: usize| {
                let runs = |u: usize| s.dirs[u].gone == 0 && self.identity(u) == self.identity(of);
                (0..self.first).all(|id| (0..self.dirs).any(|u| self.id[u] == id && runs(u)))
            };
            return match (0..self.dirs).any(whole) {
                true if self.lost_too_many(s) => vec![Broken::ClosedLost],
                true => vec![Broken::FirstStart],
                false => vec![],
            };
        }
        let mut broken = Vec::new();
        for &list in lists.iter().filter(|&&list| served(list)) {
            let intact = |ring: usize| {
                let table = (0..self.ids).filter(|id| self.tables[ring] >> id & 1 == 1);
                let intact = table
                    .map(|id| self.voter(s, list, id))
                    .filter(|&u| s.dirs[u].gone != DESTROYED && !self.is_copy(s, u));
                intact.count() as u32 >= majority(self.tables[ring])
            };
            let ring = self.newest(s, list);
            let changes = 0..self.size.changes.len();
            let chosen = changes.take_while(|&c| self.change_is_chosen(s, c)).count();
            if intact(ring) {
                broken.push(match self.is_beside(s, &lists, list) {
                    _ if self.lost_too_many(s) => Broken::ClosedLost,
                    true => Broken::ClosedBeside,
                    false => Broken::Closed,
                });
                let admits = |u: usize| {
                    s.dirs[u].disk.list == list
                        && self.votes_in(s, u, ring)
                        && self.counted(s, u, ring) >= majority(self.tables[ring])
                };
                if (0..self.dirs).any(admits) {
                    broken.push(Broken::ClosedAdmits);
                }
            } else if intact(chosen) {
                broken.push(Broken::ClosedUnknown);
            }
        }
        broken.dedup();
        broken
    }

    /// a step that is no failure. an end whose other side is gone closes by itself
    fn heals(&self, s: &State, step: Step) -> bool {
        match step {
            Step::Crash(_)
            | Step::PowerLoss(_)
            | Step::LateHello(..)
            | Step::Destroy(_)
            | Step::Copy(_)
            | Step::PutBack(_)
            | Step::LatePromise(..)
            | Step::DeliverLate(_) => false,
            Step::Cut(u, q) => s.dirs[q].ends[u].open == 0,
            _ => true,
        }
    }

    fn name(&self, u: usize) -> String {
        format!(
            "{}{}",
            (b'a' + self.id[u] as u8) as char,
            1 + u - self.base[self.id[u]]
        )
    }

    fn told(&self, step: Step) -> String {
        let n = |u: usize| self.name(u);
        let list = |list: u8| {
            let names: Vec<_> = (0..self.first).map(|id| n(self.named(list, id))).collect();
            format!("({})", names.join(", "))
        };
        let value = |vote: u8| ["X", "Y", "Noop"][usize::from(vote % 3)];
        match step {
            Step::Start(u) => format!("{} starts", n(u)),
            Step::Crash(u) => format!(
                "{} stops or loses power, and starts again when it can",
                n(u)
            ),
            Step::Link(p, q) => format!("{} and {} open a link", n(p), n(q)),
            Step::Cut(p, q) => format!("{} sees the end of its link with {}", n(p), n(q)),
            Step::Say(p, q) => format!("{} says to {} what its log holds", n(p), n(q)),
            Step::List(u, l) => format!("{} writes and syncs the list {}", n(u), list(l)),
            Step::Ask(u, l) => format!(
                "{} asks with the list {} and has not written it",
                n(u),
                list(l)
            ),
            Step::Answer(u, p) => format!("{} answers the question of {}", n(u), n(p)),
            Step::Joined(u) => format!("{} has all answers and syncs Joined", n(u)),
            Step::Record(u, q) => format!("{} writes down what {} says", n(u), n(q)),
            Step::BornByAll(u) => format!(
                "{} knows joined of each wal of its list and syncs Born",
                n(u)
            ),
            Step::BornByLog(u) => format!("{} has delivered from the log and syncs Born", n(u)),
            Step::BornFrom(u, q) => format!("{} hears born from {} and syncs Born", n(u), n(q)),
            Step::PowerLoss(u) => format!(
                "{} loses power, and with it its records of the others",
                n(u)
            ),
            Step::LateHello(u, q) => format!(
                "{} reads an older hello of {}, which gives up its log",
                n(q),
                n(u)
            ),
            Step::OwnTable(u) => format!(
                "{} delivers a promotion of another uid of its id and stops",
                n(u)
            ),
            Step::OldCopy(u, q) => {
                format!("{} has no Joined, hears born from {} and stops", n(u), n(q))
            }
            Step::RolledBack(u, q) => format!(
                "{} says less than the record at {}: it gives up its log",
                n(u),
                n(q)
            ),
            Step::Refused(u, q) => format!(
                "{} is refused by {}, which says born and names another uid",
                n(u),
                n(q)
            ),
            Step::Destroy(u) => format!("the disk of {} is lost", n(u)),
            Step::Copy(u) => format!("a copy of the directory of {} is made", n(u)),
            Step::PutBack(u) => format!("the copy is put back in the place of {}", n(u)),
            Step::Vote(u, vote) if usize::from(vote) == CLAIM => {
                format!("{} claims its slot as Noop", n(u))
            }
            Step::Vote(u, vote) => format!(
                "{} syncs the accept of {} at ballot {}",
                n(u),
                value(vote),
                vote / 3
            ),
            Step::Take(u) => format!("{} takes the claim of the owner: the slot is Noop", n(u)),
            Step::Prepare(u, b) => format!("{} begins ballot {b} and promises it", n(u)),
            Step::Promise(u, b) => format!("{} promises ballot {b}", n(u)),
            Step::LatePromise(u, b) => {
                format!("{} promises ballot {b}, its earlier promise counts", n(u))
            }
            Step::Order(u, change) => format!("{} votes for {:?}", n(u), self.size.changes[change])
                .replace("Remove(0)", "Remove(a)"),
            Step::Deliver(u) => format!("{} delivers the change", n(u)),
            Step::DeliverLate(u) => format!("{} delivers the change from a late message", n(u)),
            Step::Entry(u, q) => format!("{} delivers an entry from {} without a sync", n(u), n(q)),
        }
    }
}

/// the seen states: packed keys in the order of the search, and an open table of their numbers
struct Seen {
    words: usize,
    keys: Vec<u64>,
    parents: Vec<u32>,
    table: Vec<u32>,
}

impl Seen {
    fn new(words: usize) -> Self {
        Seen {
            words,
            keys: vec![],
            parents: vec![],
            table: vec![u32::MAX; 1 << 16],
        }
    }

    fn at(&self, number: usize) -> &[u64] {
        &self.keys[number * self.words..][..self.words]
    }

    /// the place of a key in the table: its own, or the free one where it belongs
    fn place(&self, key: &[u64]) -> usize {
        let hash = key.iter().fold(0u64, |hash, word| {
            (hash.rotate_left(23) ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        });
        let mask = self.table.len() - 1;
        let mut place = (hash ^ hash >> 32) as usize & mask;
        while self.table[place] != u32::MAX && self.at(self.table[place] as usize) != key {
            place = (place + 1) & mask;
        }
        place
    }

    fn find(&self, key: &[u64]) -> Option<usize> {
        let number = self.table[self.place(key)];
        (number != u32::MAX).then_some(number as usize)
    }

    fn insert(&mut self, key: &[u64], parent: usize) -> bool {
        let place = self.place(key);
        if self.table[place] != u32::MAX {
            return false;
        }
        self.table[place] = self.parents.len() as u32;
        self.keys.extend_from_slice(key);
        self.parents.push(parent as u32);
        if self.parents.len() * 2 > self.table.len() {
            self.table = vec![u32::MAX; self.table.len() * 2];
            for number in 0..self.parents.len() {
                let place = self.place(self.at(number));
                self.table[place] = number as u32;
            }
        }
        true
    }
}

struct Report {
    model: Model,
    seen: Seen,
    /// for each kind of break the first state and the number of states that show it
    broken: BTreeMap<Broken, (usize, usize)>,
    /// a decision can still come without one more failure. empty when the search ended early
    live: Vec<bool>,
}

/// visits every state. until: ends at the first break of this kind
fn search(size: Size, rules: Rules, until: Option<Broken>) -> Report {
    let began = Instant::now();
    let model = Model::new(size, rules);
    let mut seen = Seen::new(model.words);
    let mut found = BTreeMap::new();
    let mut complete = true;
    seen.insert(&model.key(&model.start())[..model.words], 0);
    let mut next = Vec::new();
    let mut number = 0;
    'search: while number < seen.parents.len() {
        let s = model.unpack(seen.at(number));
        let broken = model.broken(&s);
        for &kind in &broken {
            found.entry(kind).or_insert((number, 0)).1 += 1;
            if until == Some(kind) {
                complete = false;
                break 'search;
            }
        }
        // nothing is asked of a cluster after two values
        if !broken
            .iter()
            .any(|b| matches!(b, Broken::TwoValues | Broken::TwoValuesUnseen))
        {
            next.clear();
            model.steps(&s, &mut next);
            for (_, state) in &next {
                seen.insert(&model.key(state)[..model.words], number);
            }
        }
        number += 1;
    }
    let mut live = Vec::new();
    if complete {
        // backwards from the states that can decide, over the steps that are no failure
        live.resize(seen.parents.len(), false);
        let mut changed = true;
        while changed {
            changed = false;
            for number in (0..live.len())
                .rev()
                .filter(|&n| !live[n])
                .collect::<Vec<_>>()
            {
                let s = model.unpack(seen.at(number));
                next.clear();
                let good = model.can_decide(&s) || {
                    model.steps(&s, &mut next);
                    next.iter().any(|(step, state)| {
                        model.heals(&s, *step)
                            && seen
                                .find(&model.key(state)[..model.words])
                                .is_some_and(|n| live[n])
                    })
                };
                live[number] = good;
                changed |= good;
            }
        }
        for number in (0..live.len()).filter(|&n| !live[n]) {
            let s = model.unpack(seen.at(number));
            // after two values the search has not gone on
            if model.size.ballots.is_some() && model.chosen(&s).count_ones() > 1 {
                continue;
            }
            for kind in model.closed(&s) {
                let (first, count) = found.entry(kind).or_insert((number, 0));
                *first = number.min(*first);
                *count += 1;
            }
        }
    }
    let report = Report {
        model,
        seen,
        broken: found,
        live,
    };
    println!("{report}  {:.1} s", began.elapsed().as_secs_f64());
    report
}

impl Report {
    /// the steps from the start to a state
    fn schedule(&self, number: usize) -> Vec<Step> {
        let mut path = vec![number];
        while path[path.len() - 1] != 0 {
            path.push(self.seen.parents[path[path.len() - 1]] as usize);
        }
        // the states of the path have other names, so each step is looked up again from the start
        let (mut s, mut steps, mut next) = (self.model.start(), vec![], vec![]);
        for &number in path.iter().rev().skip(1) {
            next.clear();
            self.model.steps(&s, &mut next);
            let found = next.iter().find(|(_, state)| {
                self.model.key(state)[..self.model.words] == *self.seen.at(number)
            });
            let (step, state) = found.expect("a step of the search");
            steps.push(*step);
            s = *state;
        }
        steps
    }

    /// what is broken, each with the length of its shortest schedule
    fn red(&self) -> Vec<(Broken, usize)> {
        let steps =
            |(&kind, &(first, _)): (&Broken, &(usize, usize))| (kind, self.schedule(first).len());
        self.broken.iter().map(steps).collect()
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let states = self.seen.parents.len();
        let end = if self.live.is_empty() {
            "ended early"
        } else {
            "all"
        };
        writeln!(f, "== {}: {states} states, {end}", self.model.size.name)?;
        for (kind, &(first, count)) in &self.broken {
            let steps = self.schedule(first);
            writeln!(
                f,
                "{kind:?} in {count} states, after {} steps:{}",
                steps.len(),
                kind.limit()
            )?;
            for (n, step) in steps.iter().enumerate() {
                writeln!(f, "  {}. {}", n + 1, self.model.told(*step))?;
            }
        }
        Ok(())
    }
}

const PAIR: Size = Size {
    name: "pair",
    dirs: &[1, 1],
    ..SIZE
};
const COPY: Size = Size {
    copy: true,
    losses: 1,
    ballots: Some(1),
    ..SIZE
};
const PAIR_COPY: Size = Size {
    name: "pair, copy",
    dirs: PAIR.dirs,
    ..COPY
};
const LEARNER: Size = Size {
    name: "learner",
    learner: 1,
    losses: 2,
    changes: &[Change::Promote],
    ..SIZE
};
const TWICE: Size = Size {
    name: "promote, remove",
    changes: &[Change::Promote, Change::Remove(0)],
    ..LEARNER
};
const PROMOTION_COPY: Size = Size {
    name: "pair, promotion, copy",
    learner: 1,
    changes: LEARNER.changes,
    ..PAIR_COPY
};
/// a pair and a learner with two directories, so that a promotion can name the other one
const TWO_UIDS: Size = Size {
    name: "pair, two uids",
    dirs: PAIR.dirs,
    learner: 2,
    losses: 1,
    ballots: Some(1),
    ..LEARNER
};

/// the whole search breaks exactly these properties, after so many steps
#[track_caller]
fn check(size: Size, rules: Rules, red: &[(Broken, usize)]) {
    assert_eq!(search(size, rules, None).red(), red, "{}", size.name);
}

/// a rule that is not kept is found by its property
#[track_caller]
fn mutant(size: Size, rules: Rules, red: Broken, steps: usize) {
    let found = search(size, rules, Some(red)).red();
    assert!(found.contains(&(red, steps)), "{}: {found:?}", size.name);
}

/// one rule is another one
macro_rules! rules {
    ($($rule:ident: $value:expr),*) => { Rules { $($rule: $value,)* ..RULES } };
}

const TWO_EACH: Size = Size {
    name: "pair, 2 2",
    dirs: &[2, 2],
    ..SIZE
};
const SPLIT: Size = Size {
    name: "1 1 2",
    dirs: &[1, 1, 2],
    ..SIZE
};

/// begin again is wrong only when n - m + 1 ids or more had a second directory: one id of a pair, two of
/// three voters
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_first_start_ends_or_can_begin_again() {
    use Broken::*;
    check(SIZE, RULES, &[]);
    check(
        Size {
            name: "1 1 1, no symmetry",
            symmetry: false,
            ..SIZE
        },
        RULES,
        &[],
    );
    check(
        Size {
            name: "1 1 1, links",
            links: true,
            ..SIZE
        },
        RULES,
        &[],
    );
    check(PAIR, RULES, &[]);
    check(SPLIT, RULES, &[]);
    check(TWO_EACH, RULES, &[(BeginAgainBound, 11)]);
    // a no with nothing answered: the disks of two named voters are lost
    let two = Size {
        name: "1 2 2",
        dirs: &[1, 2, 2],
        ..SIZE
    };
    check(two, RULES, &[(BeginAgainBound, 18), (ClosedLost, 3)]);
    let clusters = Size {
        name: "two clusters",
        identity: &[0, 1, 0, 1],
        ..TWO_EACH
    };
    check(clusters, RULES, &[(BeginAgainBound, 11)]);
}

/// b6
#[test]
fn a_table_with_one_voter_starts_nothing() {
    let report = search(
        Size {
            name: "one voter",
            dirs: &[2],
            ..SIZE
        },
        RULES,
        None,
    );
    for number in 0..report.live.len() {
        let s = report.model.unpack(report.seen.at(number));
        assert!(s.dirs.iter().all(|dir| dir.disk == Disk::default()));
    }
}

/// the state after these steps, each one a step of the model
fn play(model: &Model, steps: &[Step]) -> State {
    let mut s = model.start();
    for step in steps {
        let mut next = Vec::new();
        model.steps(&s, &mut next);
        let found = next.into_iter().find(|(other, _)| other == step);
        s = found.unwrap_or_else(|| panic!("{}", model.told(*step))).1;
    }
    s
}

/// a pair whose first directory has a copy with Joined and without Born
const PAIR_JOINED: [Step; 9] = [
    Step::List(0, 1),
    Step::List(1, 1),
    Step::Answer(0, 1),
    Step::Answer(1, 0),
    Step::Joined(0),
    Step::Copy(0),
    Step::Joined(1),
    Step::Record(0, 1),
    Step::BornByAll(0),
];

/// a copy that takes away the Born of a voter does not take away that a write was answered: once in the
/// first table, and once after the promotion by votes for the slot
#[test]
fn an_answered_write_stays_answered_after_an_old_copy() {
    let model = Model::new(PROMOTION_COPY, RULES);
    let born = [Step::Record(1, 0), Step::BornByAll(1)];
    let promoted = [
        Step::Order(0, 0),
        Step::Order(1, 0),
        Step::Deliver(0),
        Step::Deliver(1),
        Step::Vote(0, 0),
        Step::Vote(1, 0),
    ];
    let end = [Step::PutBack(0), Step::Destroy(1)];
    for (more, values) in [(&[][..], 0), (&promoted, 1)] {
        let s = play(&model, &[&PAIR_JOINED[..], &born, more, &end].concat());
        assert_eq!(model.chosen(&s), values);
        assert_eq!(model.broken(&s), [Broken::BeginAgainCopy]);
    }
}

/// only an old copy that has given up knows that the promotion is chosen
#[test]
fn a_change_that_only_an_old_copy_knows_is_the_limit() {
    let model = Model::new(PROMOTION_COPY, RULES);
    let end = [
        Step::Order(0, 0),
        Step::Record(1, 0),
        Step::PutBack(0),
        Step::BornByAll(1),
        Step::Order(1, 0),
        Step::DeliverLate(0),
        Step::RolledBack(0, 1),
    ];
    let s = play(&model, &[&PAIR_JOINED[..], &end].concat());
    assert_eq!(model.closed(&s), [Broken::ClosedUnknown]);
}

/// property 3 for a pair: after the loss of one disk only the offline command helps
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_pair_with_a_lost_disk_decides_nothing() {
    let report = search(PAIR, RULES, None);
    let mut seen = 0;
    for (number, live) in report.live.iter().enumerate() {
        let s = report.model.unpack(report.seen.at(number));
        let lost = s.dirs[..2].iter().any(|dir| dir.gone == DESTROYED);
        if lost
            && s.dirs[..2]
                .iter()
                .any(|dir| dir.gone == 0 && dir.disk.bits & BORN != 0)
        {
            seen += 1;
            assert!(!live);
        }
    }
    assert!(seen > 0);
}

/// the search without ends of links stands for the one with them: it reaches each set of logs that the
/// other one reaches
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn links_with_ends_reach_no_other_logs() {
    for (dirs, losses) in [(&[1, 2][..], 3), (&[1, 1, 1][..], 1)] {
        let size = Size {
            name: "logs",
            dirs,
            losses,
            ..SIZE
        };
        let all = search(size, RULES, None);
        let logs = |report: &Report| {
            let logs = |number| {
                let mut s = report.model.unpack(report.seen.at(number));
                for dir in &mut s.dirs {
                    *dir = Dir {
                        disk: dir.disk,
                        gone: dir.gone,
                        ..Dir::default()
                    };
                }
                all.model.key(&s)
            };
            (0..report.live.len()).map(logs).collect::<BTreeSet<_>>()
        };
        let ends = search(
            Size {
                links: true,
                ..size
            },
            RULES,
            None,
        );
        assert!(logs(&ends).is_subset(&logs(&all)));
    }
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn a_promotion_keeps_one_log() {
    check(LEARNER, RULES, &[]);
    // two of four voters are lost, and a removal is chosen that only a lost one could tell
    check(TWICE, RULES, &[(Broken::ClosedUnknown, 27)]);
    let removed = &[Change::Remove(0), Change::Promote];
    check(
        Size {
            name: "remove, promote",
            changes: removed,
            ..TWICE
        },
        RULES,
        &[(Broken::ClosedUnknown, 24)],
    );
    check(
        Size {
            name: "learner, two uids",
            learner: 2,
            ..LEARNER
        },
        RULES,
        &[],
    );
    // a pair loses one disk, and the promotion is chosen that only this one could tell
    check(TWO_UIDS, RULES, &[(Broken::ClosedUnknown, 13)]);
}

/// the exception of property 1, and what a copy hides from "begin again"
#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn two_values_need_a_copy_that_no_peer_knows() {
    use Broken::*;
    check(
        PAIR_COPY,
        RULES,
        &[(TwoValuesUnseen, 16), (BeginAgainCopy, 12)],
    );
    let birth = Size {
        name: "1 1 2, copy",
        copy: true,
        losses: 1,
        ..SPLIT
    };
    check(birth, RULES, &[(BeginAgainCopy, 19)]);
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn the_rules_of_the_birth_are_needed() {
    use Broken::*;
    let links = Size {
        name: "1 1 1, links",
        links: true,
        ..SIZE
    };
    mutant(SPLIT, rules!(list_first: false), BornWithoutJoined, 15);
    mutant(SIZE, rules!(born: false), Closed, 7);
    mutant(TWO_EACH, rules!(lost: false), SecondStart, 17);
    mutant(links, rules!(link_only: false), GaveUp, 15);
    mutant(
        Size {
            name: "one voter",
            dirs: &[2],
            ..SIZE
        },
        rules!(two_voters: false),
        Alone,
        2,
    );
    let clusters = Size {
        name: "two clusters",
        identity: &[0, 1, 0, 1],
        ..TWO_EACH
    };
    mutant(clusters, rules!(identity_first: false), TwoFirstStates, 4);
    mutant(SPLIT, rules!(again: Again::Each), BeginAgain, 17);
    mutant(SPLIT, rules!(again: Again::OneList), FirstStart, 2);
    mutant(SPLIT, rules!(again: Again::ByList), BeginAgain, 18);
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn the_rules_against_an_old_copy_are_needed() {
    use Broken::TwoValues;
    mutant(PAIR_COPY, rules!(hello_check: false), TwoValues, 17);
    mutant(PAIR_COPY, rules!(record: false), TwoValues, 16);
    mutant(PAIR_COPY, rules!(record_synced: false), TwoValues, 18);
    // a pair has no third voter that says born to the copy
    mutant(
        Size {
            name: "1 1 1, copy",
            losses: 0,
            ..COPY
        },
        rules!(joined_too: false),
        TwoValues,
        27,
    );
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn the_rules_of_a_promotion_are_needed() {
    use Broken::*;
    mutant(LEARNER, rules!(born_recorded: false), GaveUp, 24);
    mutant(TWO_UIDS, rules!(own_table: false), TwoValues, 22);
    mutant(TWICE, rules!(all_say_born: false), Closed, 28);
    // the majority by Born is the second line: alone it is not missed
    check(TWICE, rules!(count_born: false), &[(ClosedUnknown, 27)]);
    mutant(
        TWICE,
        rules!(all_say_born: false, count_born: false),
        ClosedAdmits,
        28,
    );
}

#[test]
#[ignore = "large model: 2 minutes in release"]
fn large_first_start_with_two_directories_each() {
    use Broken::*;
    let red = [(BeginAgainBound, 18), (ClosedLost, 4), (ClosedBeside, 33)];
    check(
        Size {
            name: "2 2 2",
            dirs: &[2, 2, 2],
            ..SIZE
        },
        RULES,
        &red,
    );
}

#[test]
#[ignore = "large model: 10 minutes in release"]
fn large_first_start_of_five() {
    check(
        Size {
            name: "1 1 1 1 1",
            dirs: &[1; 5],
            ..SIZE
        },
        RULES,
        &[],
    );
}

/// writing the list first keeps the birth whole even when an answer outlives its link
#[test]
#[ignore = "large model: 2 minutes in release"]
fn large_first_start_with_ends_of_links() {
    let links = Size {
        name: "1 1 2, links",
        links: true,
        losses: 1,
        ..SPLIT
    };
    check(links, RULES, &[]);
    mutant(
        links,
        rules!(list_first: false),
        Broken::BornWithoutJoined,
        26,
    );
}

#[test]
#[ignore = "large model: 4 minutes in release"]
fn large_slot_with_a_copy() {
    use Broken::*;
    let red = [(TwoValuesUnseen, 23), (BeginAgainCopy, 19)];
    check(
        Size {
            name: "1 1 1, copy",
            ..COPY
        },
        RULES,
        &red,
    );
}

#[test]
#[ignore = "large model: 1 minute in release"]
fn large_slot_with_a_promotion() {
    let slot = Size {
        name: "learner, slot",
        losses: 1,
        ballots: Some(1),
        ..LEARNER
    };
    check(slot, RULES, &[]);
}

/// repeat the promotion with a copy of each directory in turn, including the promoted node's
#[test]
#[ignore = "large model: 20 minutes in release"]
fn large_promotion_with_a_copy() {
    use Broken::*;
    let red = [
        (TwoValuesUnseen, 20),
        (BeginAgainCopy, 12),
        (ClosedUnknown, 13),
    ];
    check(PROMOTION_COPY, RULES, &red);
}
