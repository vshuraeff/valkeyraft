//! judge changes from the ledger of votes independently of the table of each core
use super::*;
use valkeyraft_core::arbiter::PromoteRefusal;
pub use valkeyraft_core::config::{ConfigBase, ConfigState, MAX_VOTERS, Member, Void};
use valkeyraft_core::peers::hears;
use valkeyraft_core::{ConfigRefusal, Heartbeat, LeaveRefusal, RejectReason};
use valkeyraft_proto::{ChangeId, ConfigChange, Kind, NO_NODE, Op};

type Verdict = Result<ConfigState, Void>;

/// what a change does to the newest state, for masters, arbiters and learners
pub fn verdict(last: &ConfigState, slot: Slot, change: &ConfigChange) -> Verdict {
    if change.expects != last.epoch || slot < last.start {
        return Err(Void::Superseded);
    }
    let mut state = last.clone();
    state.epoch += 1;
    match &change.op {
        Op::Remove { id } => {
            let pos = state
                .members
                .iter()
                .position(|m| m.id == *id)
                .ok_or(Void::Invalid)?;
            let removed = state.members.remove(pos);
            if state
                .members
                .iter()
                .all(|m| !m.voting || m.kind != Kind::Data)
            {
                return Err(Void::Invalid);
            }
            if removed.voting {
                state.start = slot + last.lead;
                state.ring_start = state.start;
                state.ring = state.epoch;
            } else {
                state.start = slot + 1;
            }
        }
        Op::Promote { id, uid } if voters(last).count() < 63 => {
            let learner = |m: &&mut Member| m.id == *id && !m.voting;
            let member = state.members.iter_mut().find(learner);
            let member = member.ok_or(Void::Invalid)?;
            (member.voting, member.uid) = (true, Some(*uid));
            state.start = slot + last.lead;
            state.ring_start = state.start;
            state.ring = state.epoch;
        }
        Op::SetAddr { id, addr } if addr.len() <= 255 => {
            let member = state
                .members
                .iter_mut()
                .find(|m| m.id == *id)
                .ok_or(Void::Invalid)?;
            member.addr.clone_from(addr);
            state.start = slot + 1;
        }
        Op::Add { id, addr, kind }
            if *id >= last.next_id
            && *id != NO_NODE
            && addr.len() <= 255
            && last.members.len() < 64
            // one arbiter at most
            && (*kind == Kind::Data || last.members.iter().all(|m| m.kind == Kind::Data)) =>
        {
            state.next_id = id + 1;
            state.start = slot + 1;
            state.members.push(Member {
                id: *id,
                addr: addr.clone(),
                kind: *kind,
                voting: false,
                uid: None,
            });
        }
        _ => return Err(Void::Invalid),
    }
    Ok(state)
}

pub fn voters(state: &ConfigState) -> impl Iterator<Item = &Member> {
    state.members.iter().filter(|m| m.voting)
}

/// 5.1, for a slot of the ring of this state
pub fn owner_in(state: &ConfigState, slot: Slot) -> NodeId {
    let owners: Vec<NodeId> = voters(state)
        .filter(|m| m.kind == Kind::Data)
        .map(|m| m.id)
        .collect();
    owners[((slot - state.ring_start) % owners.len() as u64) as usize]
}

/// where the change that made this state was decided
fn made_at(state: &ConfigState) -> Slot {
    let after = if state.ring == state.epoch {
        state.lead
    } else {
        1
    };
    state.start - after
}

/// the newest state whose change lies below this slot
fn known_at(states: &[ConfigState], at: Slot) -> usize {
    let below = |s: &&ConfigState| made_at(s) < at;
    states[1..].iter().take_while(below).count()
}

/// whether the own table of a node gets the state of this epoch between these cursors. the core ends its question then, and drops
/// the answer
pub fn settles(states: &[ConfigState], told: u32, from: Slot, to: Slot) -> bool {
    let epoch = |at| states[known_at(states, at)].epoch;
    epoch(from) < told && told <= epoch(to)
}

/// the configuration at a base, from all states of a history
pub fn table_at(states: &[ConfigState], at: Slot) -> ConfigBase {
    let last = known_at(states, at);
    let now = last - usize::from(states[last].start > at);
    ConfigBase {
        at,
        current: states[now].clone(),
        pending: (now < last).then(|| states[last].clone()),
    }
}

/// what the harness knows of a voter whose log is not lost
pub struct Log {
    /// it has delivered all slots below
    pub next: Slot,
    pub base: Slot,
    /// the newest ring that its log names
    pub ring: u32,
    /// up to where the disk of each other one has all, by the highest word that came to this one from its wal
    pub told: BTreeMap<NodeId, Slot>,
    /// from `next` on, what it has as decided
    pub decided: BTreeSet<Slot>,
}

pub type Logs = BTreeMap<NodeId, Log>;

/// section 12, the jump of an arbiter: no log of a living master goes on from its cursor, and a lost master told no
/// living voter that it has all below the lowest base. it can never tell it any more, so the arbiter waits until the
/// state does not name it
pub fn waits(state: &ConfigState, id: NodeId, logs: &Logs) -> bool {
    voters(state).any(|m| m.id == id && m.kind == Kind::Arbiter) && misses(state, id, logs)
}

/// the state can be one that has removed the arbiter: its masters decide the jump all the same
fn misses(state: &ConfigState, id: NodeId, logs: &Logs) -> bool {
    unknown(state, id, logs) > 0
}

/// an arbiter that waits knows the ring, so writes go on. but the ring after the removal of one lost master still names
/// another one of which nobody can say what its disk holds, and the arbiter would have no vote there. so no removal
/// passes, and only a lost log ends that
pub fn unrepaired(state: &ConfigState, logs: &Logs) -> bool {
    let mut arbiters = voters(state).filter(|m| m.kind == Kind::Arbiter);
    arbiters.any(|m| unknown(state, m.id, logs) >= 2)
}

/// no log of a living master goes on from the cursor of this one: how many lost masters told no living voter that they
/// have all below the lowest base
fn unknown(state: &ConfigState, id: NodeId, logs: &Logs) -> usize {
    let live = |m: &&Member| logs.contains_key(&m.id);
    let (live, lost): (Vec<_>, Vec<_>) = state.owners().partition(live);
    let Some(base) = live.iter().map(|m| logs[&m.id].base).min() else {
        return 0;
    };
    let told = |of: &Member| {
        let says = |log: &Log| log.told.get(&of.id) >= Some(&base);
        let mut ids = voters(state).map(|m| m.id).chain([id]);
        ids.any(|id| logs.get(&id).is_some_and(says))
    };
    if logs.get(&id).is_none_or(|log| log.next >= base) {
        return 0;
    }
    lost.into_iter().filter(|m| !told(m)).count()
}

/// section 12, what stays closed: an arbiter that waits does not know the ring at the head, and the living voters
/// that know it are no majority of it. only the lost log ends that. the arbiter jumps by the newest state that one of them can
/// deliver: a change above an open slot of a lost master can still turn out void
pub fn shut(h: &History, logs: &Logs) -> bool {
    let head = logs.values().map(|log| log.next).max().unwrap_or(0);
    let (ring, end) = (h.at(head), deliverable(head, logs));
    let known = table_at(&h.states, end);
    let knows = |m: &Member| logs.get(&m.id).map(|log| log.ring >= ring.ring);
    let able = voters(ring).filter(|m| knows(m) == Some(true)).count();
    let waits = |m: &Member| waits(ring, m.id, logs) && misses(known.newest(), m.id, logs);
    2 * able <= voters(ring).count() && voters(ring).any(|m| knows(m) == Some(false) && waits(m))
}

/// the first slot from the head on that no living voter has as decided
fn deliverable(head: Slot, logs: &Logs) -> Slot {
    let open = |slot: &Slot| !logs.values().any(|log| log.decided.contains(slot));
    (head..).find(open).expect("a log ends")
}

/// an arbiter missed the ring of five, and two masters are lost. the removal of one is decided at 22. it counts when the living
/// ones have all below it, each of them a part
#[test]
fn a_change_above_an_open_slot_ends_nothing() {
    let member = |id| Member {
        id,
        kind: if id == 3 { Kind::Arbiter } else { Kind::Data },
        voting: true,
        uid: None,
        addr: String::new(),
    };
    let state = |epoch, start, ids: &[NodeId]| ConfigState {
        epoch,
        start,
        ring: epoch,
        ring_start: start,
        lead: 8,
        next_id: 5,
        members: ids.iter().map(|id| member(*id)).collect(),
    };
    let mut h = History::new(state(0, 0, &[0, 1, 2, 3]));
    h.states.push(state(1, 10, &[0, 1, 2, 3, 4]));
    h.states.push(state(2, 30, &[0, 1, 2, 3]));
    let closed = |first: &[Slot], second: &[Slot]| {
        let log = |next, base, ring, told: &[(NodeId, Slot)], decided: &[Slot]| Log {
            next,
            base,
            ring,
            told: told.iter().copied().collect(),
            decided: decided.iter().copied().collect(),
        };
        let logs = [
            (0, log(20, 18, 1, &[(2, 20), (4, 12)], first)),
            (1, log(19, 18, 1, &[], second)),
            (3, log(5, 5, 0, &[], &[])),
        ];
        shut(&h, &Logs::from(logs))
    };
    assert!(closed(&[], &[]));
    assert!(closed(&[21, 22], &[19, 21, 22]), "20 is open");
    assert!(closed(&[20], &[19, 22]), "21 is open");
    assert!(!closed(&[20, 21, 22], &[19]));
    assert!(!closed(&[20, 22], &[19, 21]), "each has a part");
}

/// section 12, the base of an arbiter: the rings whose masters have to hold all that it drops. they are the one at its
/// cursor, the pending one, and the last one of each removed voter until every voter of a later ring has all
/// below its end on the disk. a voter that comes after that does not open it again
pub fn open_rings(
    states: &[ConfigState],
    cursor: Slot,
    whole: impl Fn(NodeId, Slot) -> bool,
) -> Vec<ConfigState> {
    let table = table_at(states, cursor);
    let known = &states[..=(table.newest().epoch - states[0].epoch) as usize];
    let left = known.windows(2).filter(|two| {
        let stays = |id: NodeId| voters(&two[1]).any(|m| m.id == id);
        let all = |ring| voters(ring).all(|m| whole(m.id, two[1].start));
        let mut later = known.iter().filter(|ring| ring.epoch >= two[1].epoch);
        voters(&two[0]).any(|m| !stays(m.id)) && !later.any(all)
    });
    let mut rings: Vec<ConfigState> = left.map(|two| two[0].clone()).collect();
    rings.push(table.current);
    rings.extend(table.pending);
    rings
}

/// what the last heartbeat of a node said, for a node that orders a change
#[derive(Clone, Debug)]
pub struct Word {
    /// it was heard in the last suspect_ms, and on the present link: certainly, or perhaps, within a tick. all that it said
    /// ends with its link, but for its own `durable`
    pub heard: (bool, bool),
    /// joined and born
    pub votes: bool,
    pub cursor: Slot,
    /// what it has applied: by its last heartbeat, and by all of the present link, which can overtake each other
    pub applied: (Option<Slot>, Option<Slot>),
    pub uid: u64,
    pub beat: Heartbeat,
}

impl Word {
    pub fn is_heard(&self, certain: bool) -> bool {
        if certain { self.heard.0 } else { self.heard.1 }
    }

    /// it says that this one gives votes and has a majority
    fn serves(&self, id: NodeId) -> bool {
        let live = |flags| flags & (hears::VOTES | hears::ALONE) == hears::VOTES;
        let mut list = self.beat.hears.iter();
        list.any(|(of, flags)| *of == id && live(flags))
    }

    fn names(&self, id: NodeId) -> bool {
        self.beat.hears.iter().any(|(of, _)| *of == id)
    }
}

/// whether a report says that this wal has all below the slot on its disk: its own last word, with the wal that it speaks of,
/// or one that a voter passes on. no word is not slot 0
pub fn reported(
    own: Option<(u64, Slot)>,
    voters: impl Iterator<Item = Word>,
    (id, at): (NodeId, Slot),
    is: impl Fn(u64) -> bool,
) -> bool {
    let mut lists = voters.flat_map(|w| w.beat.durables);
    own.is_some_and(|(uid, durable)| is(uid) && durable >= at)
        || lists.any(|(of, uid, durable)| of == id && is(uid) && durable >= at)
}

/// the table with the wal of each voter: that of a voter of the first state stands in the birth list alone
pub fn with_wals(mut table: ConfigBase, birth: impl Fn(NodeId) -> Option<u64>) -> ConfigBase {
    let rings = std::iter::once(&mut table.current).chain(&mut table.pending);
    for member in rings.flat_map(|ring| &mut ring.members) {
        if member.voting && member.uid.is_none() {
            member.uid = birth(member.id);
        }
    }
    table
}

/// section 12, the base of an arbiter: whether this data member has to hold all that is dropped. a voter has, and for an
/// arbiter without a vote only one that it hears. a learner has when it is near, because it can be promoted next
pub fn counts(m: &Member, voted: bool, word: Option<&Word>, cursor: Slot, lead: Slot) -> bool {
    let near = |w: &Word| cursor.saturating_sub(w.beat.durable) < lead;
    match m.voting {
        true => voted || word.is_some(),
        false => word.is_some_and(near),
    }
}

/// what the disk of a node brings back for a slot of this owner: the value of its highest vote. a slot in the range of a vote
/// that it does not list is a noop
pub fn vote_at(wal: &[WalRecord], owner: NodeId, slot: Slot) -> Option<Value> {
    let votes = wal.iter().filter_map(|record| match record {
        WalRecord::Accept {
            ballot,
            owner: of,
            from,
            to,
            values,
        } if *of == owner && (*from..*to).contains(&slot) => {
            let value = values.iter().find(|(at, _)| *at == slot);
            Some((*ballot, value.map_or(&Value::Noop, |(_, value)| value)))
        }
        _ => None,
    });
    let highest = votes.max_by_key(|(ballot, _)| *ballot);
    highest.map(|(_, value)| value.clone())
}

/// whether the disk of a master has all below the slot, by what this node has certainly heard, or perhaps. the word
/// of the master itself outlives the link until the next hello, and a voter in the view passes one on
fn told(
    table: &ConfigBase,
    word: impl Fn(NodeId) -> Option<Word>,
    said: impl Fn(NodeId) -> Option<(u64, Slot)>,
    id: NodeId,
    at: Slot,
    certain: bool,
) -> bool {
    let heard = |id| word(id).filter(|w| w.is_heard(certain));
    let rings = || {
        [Some(&table.current), table.pending.as_ref()]
            .into_iter()
            .flatten()
    };
    let mut named = rings()
        .flat_map(|ring| &ring.members)
        .filter(|m| m.id == id);
    let own = said(id).filter(|_| !certain || heard(id).is_some());
    // the table names the wal of a voter (with_wals). for a learner it is that of its link
    let uid = named.next_back().and_then(|m| match m.voting {
        true => m.uid,
        false => own.map(|(uid, _)| uid),
    });
    let voters = rings()
        .flat_map(voters)
        .filter_map(|m| heard(m.id).filter(|w| Some(w.uid) == m.uid));
    reported(own, voters, (id, at), |wal| uid == Some(wal))
}

/// an answer "covered" bears the loss of any one voter. the origin has all below the start in memory, so it goes on when another
/// one is lost. when it is lost itself, one of the others needs all of that on its disk. a ring without an arbiter promises nothing
pub fn bears_a_loss(
    ring: &ConfigState,
    (me, start): (NodeId, Slot),
    on_disk: impl Fn(NodeId) -> Slot,
) -> bool {
    voters(ring).all(|m| m.kind != Kind::Arbiter)
        || voters(ring).any(|m| m.id != me && on_disk(m.id) >= start)
}

/// section 12, the answer to a promotion: from then on the loss of one log loses no write. so the ring is in effect at
/// the cursor, the new voter says that it has joined, a new arbiter has all below the ring, and each master has all
/// below the base of each arbiter. gives who has to have all below which slot on its disk
pub fn judge_reply(
    table: &ConfigBase,
    (me, cursor, start): (NodeId, Slot, Slot),
    word: impl Fn(NodeId) -> Option<Word>,
    said: impl Fn(NodeId) -> Option<(u64, Slot)>,
    id: NodeId,
) -> Vec<(NodeId, Slot)> {
    assert!(
        start <= cursor,
        "8.3: {id} votes from {start} on, and {me} is at {cursor}"
    );
    let beat = |of: NodeId| {
        let word = word(of).filter(|w| w.is_heard(false));
        word.unwrap_or_else(|| panic!("8.3: {me} does not hear {of}"))
            .beat
    };
    assert!(id == me || beat(id).joined, "8.3: {id} has not joined");
    let rings = [Some(&table.current), table.pending.as_ref()];
    let of = |kind| {
        let all = rings.into_iter().flatten().flat_map(voters);
        all.filter(move |m| m.kind == kind).map(|m| m.id)
    };
    let mut holds = Vec::new();
    for arbiter in of(Kind::Arbiter) {
        holds.extend((arbiter == id).then_some((id, start)));
        let base = beat(arbiter).base;
        holds.extend(of(Kind::Data).map(|master| (master, base)));
    }
    for (of, at) in holds.iter().filter(|(of, _)| *of != me) {
        assert!(
            told(table, &word, &said, *of, *at, false),
            "8.3: {me} answers for {id}, and has not heard that {of} has all below {at}"
        );
    }
    holds
}

/// a promotion beside an arbiter, or that of one: no arbiter begins above what the disk of a master holds.
/// the walk holds an order that passed against the disks
fn judge_bases(
    table: &ConfigBase,
    word: impl Fn(NodeId) -> Option<Word>,
    said: impl Fn(NodeId) -> Option<(u64, Slot)>,
    gone: impl Fn(NodeId) -> bool,
    id: NodeId,
    refusal: PromoteRefusal,
) {
    // a voter of the ring at the cursor or of the newest one, or the learner
    let kind = |of, kind| {
        let rings = [Some(&table.current), table.pending.as_ref()];
        let mut members = rings.into_iter().flatten().flat_map(|ring| &ring.members);
        members.any(|m| m.id == of && m.kind == kind && (m.voting || of == id))
    };
    match refusal {
        PromoteRefusal::StartsAbove {
            arbiter,
            base,
            member,
            durable,
        } => {
            assert!(durable < Some(base), "8.3: {member} has all below {base}");
            assert!(
                kind(arbiter, Kind::Arbiter)
                    && kind(member, Kind::Data)
                    && [arbiter, member].contains(&id)
            );
            assert_eq!(
                word(arbiter)
                    .filter(|w| w.is_heard(false))
                    .map(|w| w.beat.base),
                Some(base),
                "8.3: {arbiter}"
            );
            assert!(
                !told(table, &word, &said, member, base, true),
                "8.3: {member} has all below {base}"
            );
        }
        PromoteRefusal::NotHeard(arbiter) | PromoteRefusal::NoBase(arbiter) => {
            let heard = word(arbiter).is_some_and(|w| w.heard.0);
            assert!(
                !heard && kind(arbiter, Kind::Arbiter),
                "8.3: {arbiter} is heard"
            );
            // the link is there, and only its first heartbeat is missing
            let silent = matches!(refusal, PromoteRefusal::NoBase(_)) && gone(arbiter);
            assert!(!silent, "8.3: the link to {arbiter} is dead");
        }
    }
}

/// whether this refusal can be one of this change at all. what it says is judged beside the change. a new one has to be placed here.
/// a peer can tell a node its kind and its removal before its own log has them, so these come from `decided`
fn belongs(
    (table, decided): (&ConfigBase, &[ConfigState]),
    (me, votes): (NodeId, bool),
    op: &Op,
    why: ConfigRefusal,
) -> bool {
    let last = table.newest();
    let mut known = decided.iter().chain([last]).flat_map(|s| &s.members);
    let newest = decided.last().unwrap_or(last);
    let is_out = newest.next_id > me && newest.members.iter().all(|m| m.id != me);
    let mut arbiters = last.members.iter().filter(|m| m.kind == Kind::Arbiter);
    let voter = |id| voters(last).any(|m| m.id == id);
    match why {
        ConfigRefusal::Rejected(RejectReason::Arbiter) => {
            known.any(|m| m.id == me && m.kind == Kind::Arbiter)
        }
        ConfigRefusal::Rejected(RejectReason::Joining) => !votes,
        // a full log takes changes
        ConfigRefusal::Rejected(RejectReason::LogFull(_)) => false,
        ConfigRefusal::Rejected(RejectReason::Removed) => is_out,
        // the simulator judges them
        ConfigRefusal::Rejected(RejectReason::Fenced | RejectReason::Settling) => true,
        ConfigRefusal::Leave(why) => {
            matches!(op, Op::Remove { id } if *id == me)
                && match why {
                    // an arbiter gives votes and has no slots
                    LeaveRefusal::NotJoined => {
                        !votes || is_out || last.owners().all(|m| m.id != me)
                    }
                    LeaveRefusal::Pending => table.pending.is_some(),
                    LeaveRefusal::NotMember => is_out,
                    // the order names the epoch of its own table
                    LeaveRefusal::Superseded => false,
                    LeaveRefusal::NoQuorum | LeaveRefusal::Leaving => true,
                }
        }
        ConfigRefusal::NotLearner
        | ConfigRefusal::NotConnected
        | ConfigRefusal::Behind(_)
        | ConfigRefusal::Promote(_)
        | ConfigRefusal::DeadMaster(_) => matches!(op, Op::Promote { .. }),
        ConfigRefusal::Limit => match op {
            // a full table lets it pass, and the change is void
            Op::Add { kind, .. } => *kind == Kind::Arbiter && arbiters.next().is_some(),
            // the learner that would be a second one was never added
            Op::Promote { .. } => voters(last).count() >= MAX_VOTERS,
            _ => false,
        },
        ConfigRefusal::NoMajority(_) => match op {
            Op::Promote { .. } => true,
            Op::Remove { id } => voter(*id),
            _ => false,
        },
        ConfigRefusal::HeardBy { target, .. } => {
            matches!(op, Op::Remove { id } if *id == target && voter(target))
        }
    }
}

/// the origin orders a change that has its majority only with an arbiter that some log leads up to the head. when that log is cut
/// first, the arbiter never knows the new ring
pub const BY_A_LOG: &str = "ordered, and an arbiter counts by a log";

/// the origin is asked for a change that needs a majority
pub const NO_LOG: &str = "orders beside a near arbiter that no log leads up to the head";

/// the origin is asked for a promotion into a ring with an arbiter, and a master of the newest ring is not alive for it
pub const BESIDE_A_LOST: &str = "promotions asked beside an arbiter and a lost master";

/// what an order meets, whatever becomes of it
pub fn met(
    table: &ConfigBase,
    (me, cursor, base): (NodeId, Slot, Slot),
    word: impl Fn(NodeId) -> Option<Word>,
    op: &Op,
) -> impl Iterator<Item = &'static str> {
    let silent = |id, _| word(id).is_none_or(|w| !w.heard.0);
    let lost = !dead_beside_an_arbiter(table, me, &word, silent, op, true).is_empty();
    let near = lacks_a_log(table, (me, cursor, base), &word, op);
    let all = [(NO_LOG, near), (BESIDE_A_LOST, lost)];
    all.into_iter()
        .filter_map(|(what, met)| met.then_some(what))
}

/// the masters of the newest ring that are not alive for the origin, when the ring has a voting arbiter after this promotion. how
/// far they are behind does not matter. the word of a master in the view is its own last heartbeat, and the list of another voter
/// counts only for one outside. `certain`: they are surely not alive
fn dead_beside_an_arbiter(
    table: &ConfigBase,
    me: NodeId,
    word: impl Fn(NodeId) -> Option<Word>,
    silent: impl Fn(NodeId, bool) -> bool,
    op: &Op,
    certain: bool,
) -> BTreeSet<NodeId> {
    let last = table.newest();
    let Op::Promote { id: new, .. } = op else {
        return BTreeSet::new();
    };
    let itself = |id, sure| word(id).is_some_and(|w| w.is_heard(sure) && w.votes);
    let listed = |id, sure| {
        let serves = |w: Word| w.is_heard(sure) && w.serves(id);
        voters(last).any(|m| word(m.id).is_some_and(serves))
    };
    let lives = |id| match certain {
        true => itself(id, false) || listed(id, false) && silent(id, false),
        false => itself(id, true) || listed(id, true) && (silent(id, true) || itself(id, false)),
    };
    let mut members = last.members.iter();
    if !members.any(|m| m.kind == Kind::Arbiter && (m.voting || m.id == *new)) {
        return BTreeSet::new();
    }
    let others = last.owners().map(|m| m.id).filter(|id| *id != me);
    others.filter(|id| !lives(*id)).collect()
}

/// the arbiter is heard less than half a window behind, and no log goes on from its cursor
fn lacks_a_log(
    table: &ConfigBase,
    (me, cursor, base): (NodeId, Slot, Slot),
    word: impl Fn(NodeId) -> Option<Word>,
    op: &Op,
) -> bool {
    let last = table.newest();
    let mut arbiters = voters(last).filter(|m| m.kind == Kind::Arbiter);
    let first = first_kept(table, (me, base), &word, false);
    let near = |w: Word| {
        let behind = cursor.saturating_sub(w.cursor);
        w.is_heard(true) && w.cursor < first && behind < last.lead / 2
    };
    let counts = match op {
        Op::Remove { id } => voters(last).any(|m| m.id == *id),
        op => matches!(op, Op::Promote { .. }),
    };
    counts && arbiters.any(|m| m.id != me && word(m.id).is_some_and(near))
}

/// the lowest slot from which a log leads an arbiter up to the head: the own log of the origin, or first that of a node that it
/// hears and that has all up to the own base
fn first_kept(
    table: &ConfigBase,
    (me, base): (NodeId, Slot),
    word: impl Fn(NodeId) -> Option<Word>,
    certain: bool,
) -> Slot {
    let others = (0..table.newest().next_id).filter(|id| *id != me);
    let logs = others.filter_map(word);
    let logs = logs.filter(|w| w.is_heard(certain) && w.cursor >= base);
    logs.map(|w| w.beat.base).fold(base, Slot::min)
}

/// 8.3: a promotion and the removal of a voter need a majority of the new ring alive, and the learner is near.
/// `table` is that of the deliveries of the origin, and its cursor is their count
pub fn judge_order(
    // the table by the log of the origin, and each state that is decided so far
    (table, decided): (&ConfigBase, &[ConfigState]),
    (me, votes, cursor, base): (NodeId, bool, Slot, Slot),
    word: impl Fn(NodeId) -> Option<Word>,
    said: impl Fn(NodeId) -> Option<(u64, Slot)>,
    // certainly out of the view
    gone: impl Fn(NodeId) -> bool,
    op: &Op,
    result: Result<(), ConfigRefusal>,
) -> &'static str {
    let last = table.newest();
    let far = |behind: Slot| behind >= last.lead / 2;
    let goes_on = |at, certain| at >= first_kept(table, (me, base), &word, certain);
    let voting = |id| voters(last).any(|m| m.id == id);
    let mut new: BTreeSet<NodeId> = voters(last).map(|m| m.id).collect();
    let mut promoted = None;
    let silent = |id, certain: bool| match certain {
        true => gone(id),
        false => word(id).is_none_or(|w| !w.heard.0),
    };
    if let Err(why) = result {
        let fits = belongs((table, decided), (me, votes), op, why);
        assert!(fits, "8.3: {op:?} at {me} is refused with {why:?}");
    }
    match *op {
        Op::Promote { id, uid } => {
            let learner = last.members.iter().find(|m| m.id == id && !m.voting);
            let arbiter = learner.is_some_and(|m| m.kind == Kind::Arbiter);
            let learner = learner.is_some();
            assert!(learner || result.is_err(), "8.3: {id} is no learner");
            if let Err(ConfigRefusal::Promote(refusal)) = result {
                judge_bases(table, &word, &said, &gone, id, refusal);
                return "refused: an arbiter begins too high";
            }
            let dead = |certain| dead_beside_an_arbiter(table, me, &word, silent, op, certain);
            let word = word(id).filter(|w| w.uid == uid && w.heard.1);
            // applied names the last slot that it has
            let behind =
                |applied: Option<Slot>| cursor.saturating_sub(applied.map_or(0, |s| s + 1));
            let behind = word.as_ref().map(|w| {
                assert!(!arbiter || w.applied == (None, None), "{id} has no store");
                // an arbiter has its log and nothing else
                let log = cursor.saturating_sub(w.cursor);
                let store = (behind(w.applied.1), behind(w.applied.0));
                if arbiter { (log, log) } else { store }
            });
            let reached = |certain| {
                let at = word.as_ref().map(|w| w.cursor);
                !arbiter || at.is_some_and(|at| goes_on(at, certain))
            };
            match result {
                Ok(()) => {
                    assert!(
                        behind.is_some_and(|(least, _)| !far(least)) && reached(false),
                        "8.3: promoted {id}, {behind:?} behind"
                    );
                    let dead = dead(true);
                    assert!(
                        dead.is_empty(),
                        "8.3: {me} promotes {id} beside an arbiter and without {dead:?}"
                    );
                }
                Err(ConfigRefusal::Behind(told)) => {
                    let (least, most) = behind.expect("8.3: how far is it behind");
                    assert!(
                        (far(told) || !reached(true)) && (least..=most).contains(&told),
                        "8.3: {id} is {told} behind, not {least} to {most}"
                    );
                    return "refused: behind";
                }
                Err(ConfigRefusal::NotConnected) => {
                    assert!(
                        word.as_ref().is_none_or(|w| !w.heard.0),
                        "8.3: {id} is connected to {me}, {word:?}"
                    );
                    return "refused: not connected";
                }
                Err(ConfigRefusal::NotLearner) => {
                    assert!(!learner, "8.3: {id} is a learner");
                    return "refused: no learner";
                }
                Err(ConfigRefusal::DeadMaster(of)) => {
                    let dead = dead(false);
                    assert!(dead.contains(&of), "8.3: {of} is alive, and not {dead:?}");
                    return "refused: a master is lost beside an arbiter";
                }
                Err(_) => {}
            }
            new.insert(id);
            promoted = Some(id);
        }
        // without a master the change is void, and the origin lets it pass
        Op::Remove { id }
            if voting(id) && voters(last).any(|m| m.id != id && m.kind == Kind::Data) =>
        {
            let master = id != me && last.owners().any(|m| m.id == id);
            let hears = |by, certain| word(by).is_some_and(|w| w.is_heard(certain) && w.names(id));
            if let Err(ConfigRefusal::HeardBy { target, by }) = result {
                assert!(
                    master && target == id && silent(id, false) && voting(by) && hears(by, false),
                    "{me} does not remove {id}, which {by} hears"
                );
                return "refused: another voter hears it";
            }
            let heard = master && silent(id, true) && voters(last).any(|m| hears(m.id, true));
            assert!(
                !heard || result.is_err(),
                "{me} removes {id}, which another voter hears"
            );
            new.remove(&id);
        }
        _ => {
            let arbiter = last.members.iter().any(|m| m.kind == Kind::Arbiter);
            if arbiter
                && matches!(
                    op,
                    Op::Add {
                        kind: Kind::Arbiter,
                        ..
                    }
                )
            {
                assert!(result.is_err(), "the origin ordered a second arbiter");
                return "refused: a second arbiter";
            }
            let counts = matches!(result, Err(ConfigRefusal::NoMajority(_)));
            assert!(!counts, "8.3: {op:?} needs no majority after it");
            return if result.is_ok() { "ordered" } else { "refused" };
        }
    }
    // `by_a_log`: an arbiter counts by its cursor
    let alive = |certain: bool, by_a_log: bool| {
        let alive = |id: NodeId| {
            let holds = |id, at| id == me || told(table, &word, &said, id, at, certain);
            let arbiter = voters(last).any(|m| m.id == id && m.kind == Kind::Arbiter);
            let near = |w: Word| {
                // an arbiter behind the base here votes at the head, when it knows the ring
                let mut masters = last.owners().filter(|m| new.contains(&m.id));
                let at_the_head = matches!(op, Op::Remove { .. })
                    && arbiter
                    && w.cursor < base
                    && w.beat.epoch >= last.ring
                    && masters.all(|m| holds(m.id, base));
                let near = !far(cursor.saturating_sub(w.cursor));
                let led = !arbiter || by_a_log && goes_on(w.cursor, certain);
                let near = near && led || at_the_head;
                w.is_heard(certain) && w.votes && near
            };
            // out of the view here, and a voter of the view says that it lives and has a majority
            let served = |w: Word| w.is_heard(certain) && w.serves(id);
            let apart = || {
                let mut least = (cursor + 1).saturating_sub(last.lead / 2);
                if arbiter {
                    least = least.max(first_kept(table, (me, base), &word, certain));
                }
                (by_a_log || !arbiter)
                    && silent(id, certain)
                    && voters(last).any(|m| word(m.id).is_some_and(served))
                    && holds(id, least)
            };
            promoted == Some(id)
                || if id == me {
                    votes
                } else {
                    word(id).is_some_and(near) || apart()
                }
        };
        new.iter().filter(|id| alive(**id)).count()
    };
    let (least, most, needed) = (alive(true, true), alive(false, true), new.len() / 2 + 1);
    match result {
        Ok(()) => {
            let words: Vec<_> = new.iter().map(|id| (*id, word(*id))).collect();
            assert!(
                most >= needed,
                "8.3: node {me} at {cursor}, votes {votes}, orders {op:?}: {most} alive by {words:?}"
            );
            match alive(false, false) < needed {
                true => BY_A_LOG,
                false => "ordered",
            }
        }
        Err(ConfigRefusal::NoMajority(told)) => {
            assert_eq!((told.voters, told.needed), (new.len(), needed), "8.3");
            assert!(
                least < needed && (least..=most).contains(&told.alive),
                "8.3: {op:?} refused with {told:?}, and {least} to {most} of {new:?} are alive"
            );
            "refused: no majority"
        }
        Err(_) => "refused",
    }
}

/// 5.3: whom a node links to. `states` ends with the newest one that it has delivered, `now` is the one in force,
/// `closed` tells whether each voter of the newest ring has told it that it holds all below the slot, and
/// `knows` are the epochs of the states that it had. `reported` are the members of a newer state that a peer has told it. `exact`: nothing is on its way
pub fn check_participants(
    me: NodeId,
    (states, now, knows): (&[ConfigState], usize, &BTreeSet<u32>),
    closed: impl Fn(Slot) -> bool,
    reported: &BTreeSet<NodeId>,
    got: &BTreeSet<NodeId>,
    exact: bool,
) -> bool {
    let newest = &states[states.len() - 1];
    let ids = |s: &ConfigState| -> BTreeSet<NodeId> { s.members.iter().map(|m| m.id).collect() };
    let mut must = &ids(&states[now]) | &ids(newest);
    let mut may = must.clone();
    let mut retiring = false;
    for id in states.iter().flat_map(voters).map(|m| m.id) {
        let last = states.iter().rposition(|s| voters(s).any(|m| m.id == id));
        let next = last.expect("a voter") + 1;
        if next < states.len() {
            may.insert(id);
            let named = |s: &ConfigState| voters(s).any(|m| m.id == id);
            let known = states.iter().any(|s| knows.contains(&s.epoch) && named(s));
            if known && !closed(states[next].start) {
                retiring = true;
                must.insert(id);
            }
        }
    }
    // a removed node drops everybody when it has nothing to do any more
    if !ids(newest).contains(&me) {
        let last = states.iter().rposition(|s| voters(s).any(|m| m.id == me));
        if last.is_none_or(|last| closed(states[last + 1].start)) {
            must.clear();
        }
    } else if exact {
        may.clone_from(&must);
    }
    may.extend(reported);
    let got: BTreeSet<NodeId> = got - &BTreeSet::from([me]);
    must.remove(&me);
    assert!(
        must.is_subset(&got) && got.is_subset(&may),
        "5.3: node {me} links to {got:?}, and not to {must:?} up to {may:?}; it knows {knows:?}, state {now} of {states:?}"
    );
    retiring
}

/// the epochs of the states that a record names. a base file leaves out the states before it
pub fn learns(knows: &mut BTreeSet<u32>, record: &WalRecord) {
    if let WalRecord::Epoch(state) = record {
        knows.insert(state.epoch);
    } else if let Some(config) = brought(record) {
        knows.extend(
            config
                .pending
                .iter()
                .chain([&config.current])
                .map(|s| s.epoch),
        );
    }
}

pub struct History {
    // in slot order, not in the order in which majorities formed
    changes: BTreeMap<Slot, ConfigChange>,
    admitted: Vec<ChangeId>,
    /// those that passed with `BY_A_LOG`, and who was lost for ever before
    pub by_a_log: Vec<(ChangeId, BTreeSet<NodeId>)>,
    pub unplaced: Vec<ChangeId>,
    pub states: Vec<ConfigState>,
    pub verdicts: BTreeMap<Slot, Verdict>,
    pub removed: BTreeSet<EntryId>,
    pub left: BTreeSet<EntryId>,
    pub leaves: Vec<(NodeId, ChangeId)>,
    pub refusals: Vec<(NodeId, NodeId, ChangeId, valkeyraft_core::LeaveRefusal)>,
}

impl History {
    pub fn new(first: ConfigState) -> Self {
        Self {
            changes: BTreeMap::new(),
            admitted: Vec::new(),
            by_a_log: Vec::new(),
            unplaced: Vec::new(),
            states: vec![first],
            verdicts: BTreeMap::new(),
            removed: BTreeSet::new(),
            left: BTreeSet::new(),
            leaves: Vec::new(),
            refusals: Vec::new(),
        }
    }

    pub fn change_at(&self, slot: Slot) -> Option<&ConfigChange> {
        self.changes.get(&slot)
    }

    pub fn decided(&mut self, slot: Slot, change: &ConfigChange) {
        assert!(
            !self.unplaced.contains(&change.id),
            "O13: decided an unplaced change at {slot}"
        );
        self.changes.insert(slot, change.clone());
        self.judge();
    }

    /// what each change gives, in slot order
    fn judge(&mut self) {
        self.states.truncate(1);
        for (&c, change) in &self.changes {
            let result = verdict(self.last(), c, change);
            if let Ok(state) = &result {
                self.states.push(state.clone());
            }
            self.verdicts.insert(c, result);
        }
    }

    pub fn voids(&self) -> u64 {
        self.verdicts.values().filter(|v| v.is_err()).count() as u64
    }

    pub fn last(&self) -> &ConfigState {
        self.states.last().unwrap()
    }

    /// the ring at the head came with `BY_A_LOG`, and nobody was lost since: that log was cut before the arbiter had it. it
    /// takes two lost masters, so a ring of two cannot get there
    pub fn raced(&self, logs: &Logs) -> bool {
        let head = logs.values().map(|log| log.next).max().unwrap_or(0);
        let ring = self.at(head);
        let new = self.states.iter().position(|s| s.ring == ring.ring);
        let new = new.expect("the ring at the head");
        let change = self.changes.get(&made_at(&self.states[new]));
        let mut lost = voters(ring).filter(|m| !logs.contains_key(&m.id));
        let mut orders = self.by_a_log.iter();
        let order = change.and_then(|change| orders.find(|(id, _)| *id == change.id));
        let raced = order.is_some_and(|(_, before)| lost.all(|m| before.contains(&m.id)));
        assert!(
            !raced || self.states[new - 1].owners().count() > 2,
            "8.3: two masters and an arbiter end shut"
        );
        raced
    }

    pub fn slot_of(&self, id: ChangeId) -> Option<Slot> {
        self.changes
            .iter()
            .find_map(|(&slot, c)| (c.id == id).then_some(slot))
    }

    pub fn is_arbiter(&self, id: NodeId) -> bool {
        let mut members = self.states.iter().flat_map(|state| &state.members);
        members.any(|m| m.id == id && m.kind == Kind::Arbiter)
    }

    pub fn at(&self, slot: Slot) -> &ConfigState {
        &self.states[self.states.partition_point(|s| s.start <= slot) - 1]
    }

    pub fn owner(&self, slot: Slot) -> NodeId {
        owner_in(self.at(slot), slot)
    }

    /// the state that made a voter of the wal, with the slot of its change
    pub fn promotion(&self, id: NodeId, uid: u64) -> Option<(Slot, &ConfigState)> {
        let named = |s: &&ConfigState| voters(s).any(|m| (m.id, m.uid) == (id, Some(uid)));
        self.states.iter().find(named).map(|s| (made_at(s), s))
    }

    /// the changes that a node has decided and not written: its own vote can be the one that decides, and the
    /// votes count from their write on. until then what it does is read with the rings that these changes
    /// give, and nothing else is taken from it. `without` takes the slots back
    pub(super) fn with<'a>(&mut self, outs: impl Iterator<Item = &'a Output>) -> Vec<Slot> {
        let mut added = Vec::new();
        for out in outs {
            let Output::Persist(WalRecord::Decided { values }) = out else {
                continue;
            };
            for (slot, value) in values {
                if let Value::Config(change) = value
                    && !self.changes.contains_key(slot)
                {
                    self.changes.insert(*slot, change.clone());
                    added.push(*slot);
                }
            }
        }
        if !added.is_empty() {
            self.judge();
        }
        added
    }

    pub(super) fn without(&mut self, added: &[Slot]) {
        if !added.is_empty() {
            self.changes.retain(|slot, _| !added.contains(slot));
            self.verdicts.retain(|slot, _| !added.contains(slot));
            self.judge();
        }
    }

    fn check_state(&self, state: &ConfigState) {
        let expected = &self.states[state.epoch as usize];
        assert_eq!(state, expected, "O2: different state");
        assert_eq!(state.digest(), expected.digest(), "O2: digest");
    }

    fn range(&self, from: Slot, to: Slot) -> &ConfigState {
        let state = self.at(from);
        assert!(
            from < to && state.ring == self.at(to - 1).ring,
            "O4: range [{from},{to}) crosses a ring"
        );
        state
    }

    fn message(&self, sender: NodeId, msg: &Msg) {
        match msg {
            Msg::Propose { slot, ring, .. } => {
                assert_eq!(sender, self.owner(*slot), "O5: proposal at {slot}");
                assert_eq!(*ring, self.at(*slot).ring, "O5: proposal ring");
            }
            Msg::Prepare { from, to, ring, .. } | Msg::Accept { from, to, ring, .. } => {
                assert_eq!(*ring, self.range(*from, *to).ring, "O5: range ring");
            }
            Msg::Promise { from, to, .. }
            | Msg::AcceptedRange { from, to, .. }
            | Msg::Decide { from, to, .. }
            | Msg::Nack { from, to, .. } => {
                self.range(*from, *to);
            }
            _ => {}
        }
    }

    fn record(&self, node: NodeId, epoch: &mut u32, record: &WalRecord) {
        match record {
            WalRecord::Epoch(state) => {
                self.check_state(state);
                assert_eq!(state.epoch, *epoch + 1, "O2: epoch gap at {node}");
                *epoch = state.epoch;
            }
            WalRecord::Base { base, .. } => {
                if let Some(config) = brought(record) {
                    assert_eq!(
                        *config,
                        table_at(&self.states, *base),
                        "O2: table of {node}"
                    );
                    assert!(config.newest().epoch >= *epoch, "O2: older table of {node}");
                    *epoch = config.newest().epoch;
                }
            }
            WalRecord::Accept { from, to, .. } | WalRecord::Promise { from, to, .. } => {
                let state = self.range(*from, *to);
                assert!(
                    state.ring <= *epoch && state.members.iter().any(|m| m.id == node && m.voting),
                    "O5: node {node} at epoch {epoch} votes in ring {} at {from}",
                    state.ring
                );
            }
            WalRecord::Noops { from, to, .. } => {
                self.range(*from, *to);
            }
            _ => {}
        }
    }
}

impl Sim {
    pub fn changing(seed: u64, count: u8, lead: u64) -> Self {
        Self::changing_with_sync(seed, count, lead, true, None)
    }

    pub fn changing_with_sync(
        seed: u64,
        count: u8,
        lead: u64,
        fsync: bool,
        link_bytes: Option<usize>,
    ) -> Self {
        let mut sim = Sim::cluster(seed, count, |cfg| {
            cfg.lead_override = Some(lead);
            cfg.revoke_window = None;
            cfg.heartbeat_ms = 50;
            cfg.suspect_ms = 400;
            cfg.lease_ms = 1200;
            cfg.fsync = fsync;
            cfg.link_bytes = link_bytes.unwrap_or(cfg.link_bytes);
            if seed % 4 == 1 {
                cfg.arbiter_log_bytes = 10_000;
            }
        });
        sim.ledger.history = Some(History::new(sim.cfgs[0].first_state()));
        sim
    }

    pub fn history(&self) -> &History {
        self.ledger.history.as_ref().unwrap()
    }

    pub fn change(&mut self, i: NodeId, op: Op) -> Result<ChangeId, ConfigRefusal> {
        let node = &mut self.nodes[i as usize];
        node.seq += 1;
        let id = ChangeId {
            origin: i,
            incarnation: node.incarnation,
            seq: node.seq,
        };
        let core = node.core.as_mut().unwrap();
        let (current, pending) = core.table();
        let expects = pending.unwrap_or(current).epoch;
        let change = ConfigChange {
            id,
            expects,
            op: op.clone(),
        };
        // it judges the order before it delivers more in the same call
        let decided = &self.ledger.history.as_ref().unwrap().states;
        let last = table_at(decided, core.cursor());
        let result = core.propose_config(self.now, change);
        let last = with_wals(last, |id| wal_of(&self.cfgs, id));
        let known = (&self.cfgs[i as usize], &last, node.base);
        let times = (self.now, self.tick_every);
        // what rests on a vote of its own that waits for the write is no decision yet
        let judged = if node.held.is_empty() {
            node.monitor.judge_order(known, decided, times, &op, result)
        } else {
            "orders before a write"
        };
        *self.seen.entry(judged).or_default() += 1;
        if let Err(ConfigRefusal::Rejected(why)) = result
            && node.held.is_empty()
        {
            let right = match why {
                RejectReason::Settling => node.uncertain.is_some(),
                RejectReason::Fenced => {
                    node.leaving || !node.monitor.surely_leased(known.0, &self.ledger, self.now)
                }
                // from its log or from the answer of a peer
                RejectReason::Arbiter => {
                    let mut members = last.newest().members.iter();
                    members.any(|m| m.id == i) || node.monitor.reported.1.contains(&i)
                }
                _ => true,
            };
            assert!(right, "8.3: {i} is asked for {op:?}: {why:?}");
        }
        let own = (i, node.monitor.cursor, node.base);
        let word = |id| node.monitor.word(known.0, times, id);
        for what in met(&last, own, word, &op) {
            *self.seen.entry(what).or_default() += 1;
        }
        if result.is_ok() {
            if let Op::Promote { id, .. } = op {
                self.check_promotion(i, id);
            }
            let history = self.ledger.history.as_mut().unwrap();
            history.admitted.push(id);
            if judged == BY_A_LOG {
                history.by_a_log.push((id, self.gone.clone()));
            }
        }
        self.process(i);
        result.map(|()| id)
    }

    /// no arbiter that would vote begins above what the disk of a master holds, by the base that node i heard of
    fn check_promotion(&self, i: NodeId, id: NodeId) {
        let table = table_at(&self.history().states, self.core(i).cursor());
        let rings = [Some(&table.current), table.pending.as_ref()];
        let of = |kind| {
            let voters = rings.into_iter().flatten().flat_map(voters);
            let old = voters.filter(move |m| m.kind == kind).map(|m| m.id);
            let new = table.newest().members.iter();
            old.chain(
                new.filter(move |m| m.id == id && m.kind == kind)
                    .map(|m| m.id),
            )
        };
        for arbiter in of(Kind::Arbiter) {
            let base = self.nodes[i as usize].monitor.base_of(arbiter);
            let base = base.expect("8.3: an arbiter that never spoke");
            for master in of(Kind::Data) {
                assert!(
                    self.on_disk(master) >= base || ![arbiter, master].contains(&id),
                    "8.3: {i} promotes {id}: arbiter {arbiter} begins at {base}, above {master}"
                );
            }
        }
    }

    /// a walk checks the final state because the request can be refused or lost
    pub fn try_change(&mut self, i: NodeId, op: Op) {
        if let Err(reason) = self.change(i, op)
            && self.trace
        {
            eprintln!("t={} node {i} refused {reason:?}", self.now);
        }
    }

    pub(super) fn check_change_batch(&mut self, i: NodeId, outputs: &[Output]) {
        let Some(history) = &mut self.ledger.history else {
            return;
        };
        let node = &mut self.nodes[i as usize];
        let core = node.core.as_ref().unwrap();
        // a restart replays the notifications from the genesis, even with an epoch in the wal
        let before = node.announced;
        let mut changed = before;
        let mut installed = None;
        for out in outputs {
            match out {
                Output::Persist(record) => {
                    installed = brought(record).map(|config| config.at).or(installed);
                    history.record(i, &mut node.epoch, record);
                    learns(&mut node.knows, record);
                    // 6.6: even if the proposer crashes before learning its removal,
                    // the leave must have drained every admitted entry before this vote
                    if let WalRecord::Accept { ballot, values, .. } = record
                        && *ballot == Ballot::implicit(i)
                        && values.iter().any(|(_, v)| {
                            matches!(v,
                            Value::Config(ConfigChange { op: Op::Remove { id }, .. }) if *id == i)
                        })
                    {
                        assert!(node.leaving, "O13: node {i} removed itself without a leave");
                        // one that came after the beginning of the leave gets its refusal in this batch
                        let refused = |id: &EntryId| {
                            let refusal = |out: &Output| matches!(out, Output::ProposeRejected { id: of, .. } if of == id);
                            outputs.iter().any(refusal)
                        };
                        assert!(
                            node.waiting.iter().all(refused),
                            "O13: node {i} still has queued writes"
                        );
                        // an install tells nobody what became of the entries that it passed, and the leave can
                        // go on in the same batch
                        let passed = |id, slot| self.unknown.contains(id) || Some(slot) < installed;
                        let own = node.own.iter();
                        for (&id, slot) in own.filter(|(id, slot)| !passed(id, **slot)) {
                            assert!(
                                matches!(self.ledger.decided.get(slot),
                                Some(Value::Entry(e)) if e.id == id),
                                "O13: leave before {id:?} was decided"
                            );
                            history.left.insert(id);
                        }
                    }
                }
                Output::Send { msg, .. } => {
                    if let Msg::Heartbeat(h) = msg {
                        assert_eq!(h.fsync, self.cfgs[i as usize].fsync);
                        if self.cfgs[i as usize].lineage.is_some() {
                            assert_eq!(h.uid, self.cfgs[i as usize].uid, "heartbeat uid of {i}");
                            assert_eq!(
                                h.digest,
                                history.states[h.epoch as usize].digest(),
                                "O2: heartbeat digest of {i} at epoch {}",
                                h.epoch
                            );
                        }
                        node.monitor.told = node.monitor.told.max(h.durable);
                    }
                    history.message(i, msg);
                }
                Output::ConfigChanged {
                    current,
                    pending,
                    participants,
                } if current.members.is_empty() => {
                    // it waits for its first table, and links to the members that an answer named
                    assert!(core.table_wait().is_some(), "O2: node {i} lost its table");
                    assert_eq!(
                        (current, pending.as_ref()),
                        core.table(),
                        "O2: no table yet"
                    );
                    let linked: BTreeSet<NodeId> = participants.iter().map(|(id, _)| *id).collect();
                    let ids = |s: &ConfigState| s.members.iter().map(|m| m.id).collect();
                    let of: Vec<BTreeSet<NodeId>> = history.states.iter().map(ids).collect();
                    let named = |mut all: BTreeSet<NodeId>| all.remove(&i) && all == linked;
                    let one = of.iter().any(|state| named(state.clone()));
                    let changing = of.windows(2).any(|two| named(&two[0] | &two[1]));
                    assert!(
                        one || changing,
                        "new node {i} links to {linked:?}, the members of no state"
                    );
                    node.linked = linked;
                }
                Output::ConfigChanged {
                    current,
                    pending,
                    participants,
                } => {
                    history.check_state(current);
                    if let Some(next) = pending {
                        history.check_state(next);
                        assert_eq!(current.epoch + 1, next.epoch, "O2: pending state");
                    }
                    let announced = pending.as_ref().unwrap_or(current).epoch;
                    assert!(
                        announced >= changed && (installed.is_some() || announced <= changed + 1),
                        "O2: ConfigChanged gap at {i}"
                    );
                    changed = announced;
                    node.linked = participants.iter().map(|(id, _)| *id).collect();
                    node.in_force = current.epoch;
                    // a guest is in no list, and it has a place while its link is up
                    let guest = |id| core.progress(id).is_some();
                    let linked = &node.linked;
                    node.monitor.only(|id| linked.contains(&id) || guest(id));
                }
                Output::ConfigDecided {
                    id,
                    slot,
                    verdict: Err(Void::Removed),
                } => {
                    assert_eq!(*slot, Slot::MAX, "O13: removed change has a slot");
                    assert_eq!(id.origin, i, "O13: not the proposer");
                    assert!(history.admitted.contains(id), "O13: unknown change {id:?}");
                    assert!(
                        history.last().members.iter().all(|m| m.id != i),
                        "O13: proposer {i} still in the ring"
                    );
                    assert!(
                        history.changes.values().all(|c| c.id != *id),
                        "O13: removed a decided change {id:?}"
                    );
                    assert!(
                        !history.unplaced.contains(id),
                        "O13: duplicate removal {id:?}"
                    );
                    history.unplaced.push(*id);
                }
                Output::ConfigDecided { id, slot, verdict } => {
                    if *verdict == Err(Void::Revoked) {
                        assert_eq!(
                            self.ledger.decided.get(slot),
                            Some(&Value::Noop),
                            "revoked change"
                        );
                    } else {
                        assert_eq!(*id, history.changes[slot].id, "O2: id at {slot}");
                        assert_eq!(*verdict, history.verdicts[slot], "O2: verdict at {slot}");
                    }
                    node.verdicts.insert(*slot, verdict.clone());
                }
                Output::ProposeRejected {
                    id,
                    reason: RejectReason::Removed,
                } => {
                    history.removed.insert(*id);
                }
                Output::Leaving => node.leaving = true,
                Output::LeaveEnded => node.leaving = false,
                _ => {}
            }
        }
        let history = self.ledger.history.as_ref().unwrap();
        let (current, pending) = core.table();
        let latest = pending.unwrap_or(current);
        let cursor = core.cursor();
        if self.cfgs[i as usize].base.current.members.is_empty() && core.table_wait().is_some() {
            assert_eq!(cursor, 0, "candidate delivered before taking its table");
            assert_eq!(node.epoch, 0, "candidate wrote an Epoch");
            assert!(current.members.is_empty(), "candidate has a table");
            return;
        }
        if latest.members.iter().any(|m| !m.voting) {
            assert_eq!(
                core.quorum_votes(self.now),
                node.monitor
                    .lease_count(&self.cfgs[i as usize], &self.ledger, self.now, cursor),
                "lease vote count at {i} includes a non-voter or misses a voter"
            );
        }
        for id in core.data_view() {
            assert!(
                current
                    .members
                    .iter()
                    .any(|m| m.id == id && m.voting && m.kind == Kind::Data),
                "data view of {i} contains non-voter {id}"
            );
        }
        assert_eq!(current, history.at(cursor), "O2: node {i} at {cursor}");
        assert_eq!(node.epoch, latest.epoch, "O2: missing Epoch record");
        assert_eq!(
            changed, node.epoch,
            "O2: missing ConfigChanged at {i} after epoch {before}"
        );
        node.announced = changed;
        self.check_links(i, false);
        let node = &mut self.nodes[i as usize];
        let core = node.core.as_ref().unwrap();
        let history = self.ledger.history.as_ref().unwrap();
        let (_, pending) = core.table();
        if let Some(next) = pending {
            assert_eq!(next, &history.states[node.epoch as usize], "O2: pending");
        }
        if let Some(removed) = history.states[..=node.epoch as usize]
            .iter()
            .find(|s| s.next_id > i && s.members.iter().all(|m| m.id != i))
        {
            let end = removed.start;
            assert!(
                cursor <= end.max(core.base()) && core.highest_held_slot().is_none_or(|s| s < end),
                "O12: removed node {i} holds a slot at or above {end}"
            );
        }
        // 5.3 and 6.6: at the first closure, each remaining voter has the whole
        // prefix on disk. a report of progress in memory is not enough
        for (id, closed) in core.retiring() {
            if !closed || !self.nodes[i as usize].retired.insert(id) {
                continue;
            }
            let states = &history.states[..=changed as usize];
            let end = states
                .iter()
                .skip_while(|s| voters(s).all(|m| m.id != id))
                .find(|s| voters(s).all(|m| m.id != id))
                .expect("retired a voter that still belongs to the ring")
                .start;
            if i != id {
                assert!(
                    self.nodes[i as usize].monitor.told >= end,
                    "6.6: {i} retired {id} before reporting {end}"
                );
            }
            assert!(
                self.nodes[i as usize].closed.contains(&end),
                "6.6: {i} retired {id} before each voter told of the slots below {end}"
            );
        }
    }

    /// 5.3: a ring is closed for ever once each voter of the newest ring has told that it holds all below its end
    pub(super) fn note_closed(&mut self, i: NodeId) {
        let Some(history) = &self.ledger.history else {
            return;
        };
        let node = &self.nodes[i as usize];
        let Some(core) = &node.core else { return };
        // it can have delivered more than it has told of
        let newest = &history.states[known_at(&history.states, core.cursor())];
        let mut closed = Vec::new();
        for state in &history.states[1..=newest.epoch as usize] {
            let end = state.start;
            let told = |m: &Member| m.id == i || node.monitor.durable_report(m.id, m.uid) >= end;
            if state.ring_start != end || node.closed.contains(&end) || !voters(newest).all(told) {
                continue;
            }
            // 6.6: what each of them told is true, and this node counts by its own disk
            let holds = |j: NodeId| {
                let (disk, never) = (&self.nodes[j as usize], !self.cfgs[j as usize].fsync);
                let held = |s| {
                    let waits = never || j == i;
                    disk.durable.contains(&s) || waits && disk.tail_decided.contains(&s)
                };
                (disk.base..end).all(held)
            };
            for id in voters(newest).map(|m| m.id).filter(|id| *id != i) {
                assert!(holds(id), "6.6: {id} told {i} of slots below {end}");
            }
            if voters(newest).all(|m| m.id != i) || holds(i) {
                closed.push(end);
            }
        }
        self.nodes[i as usize].closed.extend(closed);
    }

    /// 5.3, for the participants of the last ConfigChanged
    pub fn check_links(&mut self, i: NodeId, exact: bool) {
        self.note_closed(i);
        let node = &mut self.nodes[i as usize];
        if node.linked.is_empty() {
            return;
        }
        let history = self.ledger.history.as_ref().unwrap();
        let states = &history.states[..=node.announced as usize];
        let closed = |end| node.closed.contains(&end);
        let (epoch, members) = &node.monitor.reported;
        let mut reported = BTreeSet::new();
        if *epoch > node.announced {
            reported.extend(members);
        }
        // a log can hold a state that is not delivered again yet
        let newer = |epoch: &&u32| **epoch > node.announced;
        for epoch in node.knows.iter().filter(newer) {
            let state = &history.states[*epoch as usize];
            reported.extend(state.members.iter().map(|m| m.id));
        }
        // section 12: without votes or a lease it also links to a node that no table of its own names. such a link
        // stays until an addition passes the id
        let monitor = &node.monitor;
        node.guests
            .retain(|id| *id >= states[states.len() - 1].next_id);
        if monitor.gives_votes().is_none()
            || !monitor.has_lease(&self.cfgs[i as usize], &self.ledger, self.now)
        {
            node.guests.extend(0..self.cfgs.len() as NodeId);
        }
        reported.extend(&node.guests);
        let known = (states, node.in_force as usize, &node.knows);
        let open = check_participants(i, known, closed, &reported, &node.linked, exact);
        *self.seen.entry("links to a retiring voter").or_default() += u64::from(open);
    }

    /// what a base file brings to a node, by the history
    pub(super) fn note_install(&mut self, i: NodeId, next: Slot) {
        let Some(history) = &self.ledger.history else {
            return;
        };
        let (cfg, node) = (&self.cfgs[i as usize], &self.nodes[i as usize]);
        let promotion = history.promotion(cfg.me, cfg.uid);
        let passes = promotion.is_some_and(|(slot, _)| (node.monitor.cursor..next).contains(&slot));
        let pending = table_at(&history.states, next).pending.is_some();
        let removed = history.at(next).members.iter().all(|m| m.id != i);
        let what = [
            ("installs", true),
            ("installs above the own promotion", passes),
            ("installs with a pending ring", pending),
            ("installs during a leave", node.leaving),
            (
                "installs above the own removal",
                removed && history.at(next).next_id > i,
            ),
        ];
        for (what, _) in what.into_iter().filter(|(_, met)| *met) {
            *self.seen.entry(what).or_default() += 1;
        }
    }

    /// o10, o14: a lease that a core claims now
    pub fn check_leases(&mut self) {
        for i in 0..self.n() as NodeId {
            let node = &self.nodes[i as usize];
            let Some(core) = node.core.as_ref().filter(|_| node.held.is_empty()) else {
                continue;
            };
            let cfg = &self.cfgs[i as usize];
            if core.table_wait().is_none() && core.has_quorum(self.now) {
                assert!(
                    node.monitor.has_lease(cfg, &self.ledger, self.now),
                    "O10, O14: node {i} has a lease at {}",
                    self.now
                );
            }
        }
    }

    pub fn check_changes(&self) {
        let end = (0..).find(|slot| !self.ledger.decided.contains_key(slot));
        let end = end.expect("a slot that is open");
        assert!(self.nothing_above(end), "a hole at {end}");
        self.check_changes_through(end);
    }

    pub fn check_changes_through(&self, cursor: Slot) {
        let h = self.history();
        let entries: BTreeSet<_> = self.ledger.entries().map(|(_, e)| e.id).collect();
        for id in self.chosen.keys().chain(&h.left) {
            assert!(entries.contains(id), "O13: lost {id:?}");
        }
        assert!(entries.is_disjoint(&h.removed), "O13: chosen after Removed");
        for (slot, value) in &self.ledger.decided {
            if matches!(value, Value::Entry(_) | Value::Config(_)) {
                assert!(
                    self.ledger.majorities(*slot).next().is_some(),
                    "O6: no majority at {slot}"
                );
            }
        }
        for member in &h.last().members {
            let i = member.id;
            let node = &self.nodes[i as usize];
            for (&slot, verdict) in &h.verdicts {
                assert_eq!(
                    node.verdicts.get(&slot),
                    Some(verdict),
                    "O2: missing verdict at {slot} on {i}"
                );
            }
            assert_eq!(self.core(i).table(), (h.last(), None));
            assert_eq!(node.delivered.len() as Slot, cursor, "node {i} behind");
            assert!(entries.is_subset(&node.delivered_ids));
        }
    }
}

#[test]
fn o14_a_slot_needs_the_lease_of_the_ring_at_its_admission() {
    // node 0 hears node 1 alone, and the change takes node 1 out of the ring
    let start = || {
        let mut s = Sim::changing(7, 3, 8);
        s.run_for(200);
        s.power_loss(2, u64::MAX);
        s.run_for(1500);
        s
    };
    let mut s = start();
    // a slot of node 1. node 0 has claimed its own ones
    let next = s.core(0).cursor();
    let at = (next..).find(|slot| slot % 3 == 1).unwrap();
    let below = (next..at).map(|slot| Output::Deliver {
        slot,
        value: Value::Noop,
        early: false,
    });
    let below: Vec<_> = below.collect();
    let change = ConfigChange {
        id: ChangeId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        },
        expects: 0,
        op: Op::Remove { id: 1 },
    };
    let state = verdict(s.history().last(), at, &change).unwrap();
    let id = |seq| EntryId {
        origin: 0,
        incarnation: 1,
        seq,
    };
    let taken = |seq, slot| {
        Output::Persist(WalRecord::Accept {
            ballot: Ballot::implicit(0),
            owner: 0,
            from: slot,
            to: slot + 1,
            values: vec![(slot, Value::Entry(entry(id(seq)).into()))],
        })
    };
    let told = |seq, slot| Output::Proposed { id: id(seq), slot };
    let first = (at + 1).next_multiple_of(3);
    let delivered = [
        Output::Persist(WalRecord::Decided {
            values: vec![(at, Value::Config(change.clone()))],
        }),
        Output::Persist(WalRecord::Epoch(state)),
        Output::Deliver {
            slot: at,
            value: Value::Config(change),
            early: false,
        },
    ];
    let batch = |last: &[Output]| {
        let mut outs = vec![taken(1, first)];
        outs.extend(below.clone());
        outs.extend(delivered.clone());
        outs.push(told(1, first));
        outs.extend_from_slice(last);
        outs
    };
    let old = s.nodes[0].monitor.has_lease(&s.cfgs[0], &s.ledger, s.now);
    assert!(old, "no lease in the old ring");
    s.hold(0, batch(&[]));
    assert_eq!(s.history().states.len(), 1, "no vote for the change");
    for (last, what) in [
        (vec![taken(2, first + 3)], "without a lease"),
        (vec![told(2, first + 3)], "without its admission"),
        (vec![told(2, first)], "without its admission"),
    ] {
        let mut s = start();
        let outs = batch(&last);
        let held = std::panic::AssertUnwindSafe(|| s.hold(0, outs));
        let error = std::panic::catch_unwind(held).expect_err(what);
        let text = error.downcast_ref::<String>().expect("a message");
        assert!(text.contains(what), "{text}");
    }
}
