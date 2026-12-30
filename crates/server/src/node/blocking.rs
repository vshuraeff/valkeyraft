//! node side of the blocking commands (docs/decisions.md B2): the waiters of this node, found by the
//! keys they wait on, and the turns in which they check those keys

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;
use valkeyraft_cmd::KeyType;
use valkeyraft_core::Core;
use valkeyraft_proto::{CLIENT_DBS, EntryKind, NodeId, Slot, Touch, Value};

use super::{Node, OK, PopStart, Stand, complete};
use crate::api::{
    AGAIN, AppliedReplies, BlockRequest, Grant, Keys, NOT_PROPOSED, Request, StoreRequest, is_null,
};

/// how many marks one pass of the actor makes, one for each written key and waiter that checks it, and
/// how many keys one waiter holds marked. past it a whole database, or every key of the waiter, counts
/// as written: a waiter that checks a key nobody wrote finds nothing and waits on
const MARKS: usize = 4096;

const SLICE_KEYS: usize = 512;
const SLICE_BYTES: usize = 64 * 1024;

/// one index change at a time preserves the order of owners across portions.
enum IndexWork {
    Add {
        at: u64,
        pos: usize,
        held: Vec<bool>,
        owned: usize,
        missed: Keys,
    },
    FirstGrant {
        at: u64,
        pos: usize,
        held: Vec<bool>,
    },
    Remove {
        at: u64,
    },
    Discard {
        keys: Vec<Bytes>,
        reads: Vec<(bool, Vec<Bytes>)>,
    },
    Pop {
        request: Box<BlockRequest>,
        unchecked: VecDeque<Bytes>,
        seen: BTreeSet<u64>,
    },
}

/// the waiters of this node. a key that pops wait on belongs, per type, to the earliest of them:
/// only that waiter may pop it, awake or not, so a later one never takes what the earlier one waits
/// for and one pop of a type at a time is in flight for a key. a write wakes the owners of its keys
/// and every reader of them, nobody else. the work of a pass of the actor follows the keys its entries
/// write, up to MARKS of them for each reader too, and never the keys waited on: a write to a whole
/// database looks at each waiter once, however many such writes a pass delivers
#[derive(Default)]
pub(super) struct Registry {
    /// by arrival
    waiters: HashMap<u64, Waiter>,
    /// the arrival number of each registered id
    arrivals: HashMap<u64, u64>,
    next: u64,
    /// per database
    keys: [BTreeMap<Bytes, Queues>; CLIENT_DBS as usize],
    work: Option<IndexWork>,
    pending: VecDeque<BlockRequest>,
    ready_pop: Option<BlockRequest>,
    // the writes delivered in this pass of the actor, up to wake
    /// the databases written as a whole
    whole: [bool; CLIENT_DBS as usize],
    /// the keys looked at for waiters, once for each waiter
    marks: usize,
    /// the waiters marked
    woken: BTreeSet<u64>,
}

struct Waiter {
    db: u8,
    key_type: KeyType,
    keys: Vec<Bytes>,
    /// whether a write of one of its keys wakes it: a reader, or the owner of a key
    checks: bool,
    /// keys written since its last turn began: what its next turn checks
    written: Keys,
    /// keys that became its own since its last turn began
    freed: BTreeSet<Bytes>,
    /// the keys it checks in its turn, while it has one
    turn: Option<Keys>,
    /// later waiters whose turns begin anew once this turn ends or this waiter leaves
    deferred: BTreeSet<u64>,
    /// the earlier waiters it let go first since it last slept, each once: writes that keep an
    /// earlier one awake do not hold it back
    yielded: BTreeSet<u64>,
    grant: mpsc::UnboundedSender<Grant>,
}

impl Default for Keys {
    fn default() -> Self {
        Keys::Of(BTreeSet::new())
    }
}

impl Keys {
    fn is_empty(&self) -> bool {
        matches!(self, Keys::Of(keys) if keys.is_empty())
    }

    fn contains(&self, key: &Bytes) -> bool {
        match self {
            Keys::All => true,
            Keys::Of(keys) => keys.contains(key),
        }
    }

    fn add(&mut self, key: Bytes) {
        if let Keys::Of(keys) = self {
            keys.insert(key);
            if keys.len() > MARKS {
                *self = Keys::All;
            }
        }
    }

    fn join(&mut self, other: Keys) {
        match other {
            Keys::All => *self = Keys::All,
            Keys::Of(keys) => keys.into_iter().for_each(|key| self.add(key)),
        }
    }
}

impl Waiter {
    fn send_grant(&mut self, freed: Keys, written: Keys) {
        if let Err(error) = self.grant.send(Grant { freed, written })
            && let Keys::Of(keys) = error.0.freed
        {
            // remove drops the undelivered keys in portions.
            self.freed = keys;
        }
    }

    /// whether it may still take something for the writes so far
    fn awake(&self) -> bool {
        self.turn.is_some() || !self.written.is_empty()
    }
}

/// the waiters of one key by what they wait for, in arrival order
#[derive(Default)]
struct Queues {
    lists: BTreeSet<u64>,
    zsets: BTreeSet<u64>,
    streams: BTreeSet<u64>,
}

impl Queues {
    fn of(&mut self, key_type: KeyType) -> &mut BTreeSet<u64> {
        match key_type {
            KeyType::List => &mut self.lists,
            KeyType::Zset => &mut self.zsets,
            KeyType::Stream => &mut self.streams,
        }
    }

    /// the owners of the key and its readers: who checks it after a write
    fn checks(&self) -> impl Iterator<Item = u64> + '_ {
        let owners = self.lists.first().into_iter().chain(self.zsets.first());
        owners.chain(&self.streams).copied()
    }

    fn is_empty(&self) -> bool {
        self.lists.is_empty() && self.zsets.is_empty() && self.streams.is_empty()
    }
}

impl Registry {
    /// a new waiter begins with a turn over all its keys. a write delivered from here on wakes it
    /// again, so none falls between that check and its wait. a pop learns from its first grant which
    /// keys are its own; the first read of XREAD is part of its registration and needs no grant
    pub(super) fn register(
        &mut self,
        id: u64,
        db: u8,
        keys: Vec<Bytes>,
        key_type: KeyType,
        grant: mpsc::UnboundedSender<Grant>,
    ) {
        debug_assert!(self.work.is_none());
        self.next += 1;
        let at = self.next;
        self.arrivals.insert(id, at);
        let held = Vec::with_capacity(if key_type == KeyType::Stream {
            0
        } else {
            keys.len()
        });
        self.waiters.insert(
            at,
            Waiter {
                db,
                key_type,
                keys,
                checks: true,
                written: Keys::default(),
                freed: BTreeSet::new(),
                turn: Some(Keys::All),
                deferred: BTreeSet::new(),
                yielded: BTreeSet::new(),
                grant,
            },
        );
        self.work = Some(IndexWork::Add {
            at,
            pos: 0,
            held,
            owned: 0,
            missed: Keys::default(),
        });
        self.advance();
    }

    pub(super) fn busy(&self) -> bool {
        self.work.is_some() || self.ready_pop.is_some() || !self.pending.is_empty()
    }

    pub(super) fn backlog(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn enqueue(&mut self, request: BlockRequest) {
        self.pending.push_back(request);
    }

    pub(super) fn applied_pop(&mut self, id: u64) {
        self.enqueue(BlockRequest::Remove(id));
    }

    fn end_of_slice(keys: &[Bytes], start: usize) -> usize {
        let mut end = start;
        let mut bytes = 0;
        for key in keys.iter().skip(start).take(SLICE_KEYS) {
            if end != start && bytes + key.len() > SLICE_BYTES {
                break;
            }
            bytes += key.len();
            end += 1;
        }
        end
    }

    fn advance(&mut self) {
        let Some(work) = self.work.take() else { return };
        if let IndexWork::Add { at, .. } | IndexWork::FirstGrant { at, .. } = &work
            && self.waiters[at].grant.is_closed()
        {
            self.arrivals.retain(|_, registered| registered != at);
            self.waiters
                .get_mut(at)
                .expect("a registering waiter")
                .written = Keys::All;
            self.work = Some(IndexWork::Remove { at: *at });
            return;
        }
        match work {
            IndexWork::Add {
                at,
                mut pos,
                mut held,
                mut owned,
                missed,
            } => {
                let waiter = self.waiters.get_mut(&at).expect("a registering waiter");
                let index = &mut self.keys[usize::from(waiter.db)];
                let reader = waiter.key_type == KeyType::Stream;
                let end = Self::end_of_slice(&waiter.keys, pos);
                for key in &waiter.keys[pos..end] {
                    let queue = index.entry(key.clone()).or_default().of(waiter.key_type);
                    queue.insert(at);
                    let owns = reader || queue.first() == Some(&at);
                    owned += usize::from(owns);
                    if !reader {
                        held.push(!owns);
                    }
                    if owns && missed.contains(key) {
                        waiter.written.add(key.clone());
                    }
                }
                pos = end;
                if pos < waiter.keys.len() {
                    self.work = Some(IndexWork::Add {
                        at,
                        pos,
                        held,
                        owned,
                        missed,
                    });
                } else {
                    waiter.checks = reader || owned != 0;
                    if !reader {
                        if owned == waiter.keys.len() {
                            waiter.send_grant(Keys::All, Keys::All);
                        } else if owned == 0 {
                            waiter.send_grant(Keys::default(), Keys::All);
                        } else {
                            self.work = Some(IndexWork::FirstGrant { at, pos: 0, held });
                        }
                    }
                }
            }
            IndexWork::FirstGrant { at, pos, held } => {
                let waiter = self.waiters.get_mut(&at).expect("a registering waiter");
                let end = Self::end_of_slice(&waiter.keys, pos);
                for (key, held) in waiter.keys[pos..end].iter().zip(&held[pos..end]) {
                    if !held {
                        waiter.freed.insert(key.clone());
                    }
                }
                if end < waiter.keys.len() {
                    self.work = Some(IndexWork::FirstGrant { at, pos: end, held });
                } else {
                    let owned = Keys::Of(std::mem::take(&mut waiter.freed));
                    waiter.send_grant(owned, Keys::All);
                }
            }
            IndexWork::Remove { at } => self.remove_slice(at),
            IndexWork::Pop {
                mut request,
                mut unchecked,
                mut seen,
            } => {
                let BlockRequest::Pop { id, ahead, .. } = &mut *request else {
                    unreachable!()
                };
                let at = self.arrivals.get(id).copied();
                let mut bytes = 0;
                for i in 0..SLICE_KEYS {
                    let Some(key) = unchecked.front() else { break };
                    if i != 0 && bytes + key.len() > SLICE_BYTES {
                        break;
                    }
                    bytes += key.len();
                    let key = unchecked.pop_front().expect("first key");
                    if let Some(at) = at {
                        let waiter = &self.waiters[&at];
                        let index = &mut self.keys[usize::from(waiter.db)];
                        if let Some(owner) = index
                            .get_mut(&key)
                            .and_then(|q| q.of(waiter.key_type).first().copied())
                            && owner < at
                            && seen.insert(owner)
                        {
                            ahead.push(key);
                        }
                    }
                }
                if unchecked.is_empty() {
                    // one representative per earlier waiter, in the original key order. may_pop
                    // checks which of these owners is awake when the proposal is admitted.
                    self.ready_pop = Some(*request);
                } else {
                    self.work = Some(IndexWork::Pop {
                        request,
                        unchecked,
                        seen,
                    });
                }
            }
            IndexWork::Discard {
                mut keys,
                mut reads,
            } => {
                for _ in 0..SLICE_KEYS {
                    if keys.pop().is_some() {
                        continue;
                    }
                    let Some((_, args)) = reads.last_mut() else {
                        return;
                    };
                    if args.pop().is_none() {
                        reads.pop();
                    }
                }
                self.work = Some(IndexWork::Discard { keys, reads });
            }
        }
    }

    /// the waiter checked the keys of its turn and found nothing for it
    pub(super) fn end_turn(&mut self, id: u64) {
        if let Some(&at) = self.arrivals.get(&id) {
            let waiter = self.waiters.get_mut(&at).expect("a waiter");
            waiter.turn = None;
            waiter.yielded.clear();
            let deferred = std::mem::take(&mut waiter.deferred);
            self.grant(at);
            for later in deferred {
                self.grant(later);
            }
        }
    }

    /// whether a waiter may propose its pop now. ahead: the keys before the first one it found to
    /// pop that earlier waiters wait on. valkey serves a key to all its waiters in turn before the
    /// next key, so this waiter lets an owner of such a key that is awake end its turn first; and a
    /// key that became its own during its turn it has not looked at. its turn begins anew then
    pub(super) fn may_pop(&mut self, id: u64, ahead: &[Bytes]) -> bool {
        let Some(at) = self.arrivals.get(&id).copied() else {
            return false;
        };
        let waiter = &self.waiters[&at];
        let (db, key_type) = (usize::from(waiter.db), waiter.key_type);
        let late = !waiter.freed.is_empty();
        let owner = ahead.iter().find_map(|key| {
            let owner = *self.keys[db].get_mut(key)?.of(key_type).first()?;
            let first = owner < at && !waiter.yielded.contains(&owner);
            (first && self.waiters[&owner].awake()).then_some(owner)
        });
        if let Some(owner) = owner {
            self.waiters
                .get_mut(&owner)
                .expect("an indexed waiter")
                .deferred
                .insert(at);
            self.take_back(at);
            let waiter = self.waiters.get_mut(&at).expect("a waiter");
            waiter.yielded.insert(owner);
        } else if late {
            self.renew(id);
        }
        owner.is_none() && !late
    }

    /// a new turn over the keys of the current one
    pub(super) fn renew(&mut self, id: u64) {
        if let Some(at) = self.arrivals.get(&id).copied() {
            self.take_back(at);
            self.grant(at);
        }
    }

    fn take_back(&mut self, at: u64) {
        let waiter = self.waiters.get_mut(&at).expect("a waiter");
        if let Some(turn) = waiter.turn.take() {
            waiter.written.join(turn);
        }
    }

    /// the waiter is served or gone: each key it owned passes to the next waiter, which checks it at
    /// once if this one had not finished checking it
    pub(super) fn remove(&mut self, id: u64) {
        let Some(at) = self.arrivals.remove(&id) else {
            return;
        };
        debug_assert!(self.work.is_none());
        let waiter = self.waiters.get_mut(&at).expect("a waiter");
        if let Some(turn) = waiter.turn.replace(Keys::All) {
            waiter.written.join(turn);
        }
        self.remove_slice(at);
    }

    fn remove_slice(&mut self, at: u64) {
        let mut waiter = self.waiters.remove(&at).expect("a waiter");
        let index = &mut self.keys[usize::from(waiter.db)];
        let mut bytes = 0;
        for i in 0..SLICE_KEYS {
            let Some(key) = waiter.keys.last() else { break };
            if i != 0 && bytes + key.len() > SLICE_BYTES {
                break;
            }
            bytes += key.len();
            let key = waiter.keys.pop().expect("last key");
            waiter.freed.remove(&key);
            // a command may name a key twice.
            let Some(queues) = index.get_mut(&key) else {
                continue;
            };
            let queue = queues.of(waiter.key_type);
            let owned = queue.first() == Some(&at);
            if !queue.remove(&at) {
                continue;
            }
            match queue.first().copied() {
                Some(next) if owned && waiter.key_type != KeyType::Stream => {
                    let next_waiter = self.waiters.get_mut(&next).expect("an indexed waiter");
                    next_waiter.freed.insert(key.clone());
                    next_waiter.checks = true;
                    if waiter.written.contains(&key) {
                        next_waiter.written.add(key);
                        self.woken.insert(next);
                    }
                }
                None if queues.is_empty() => {
                    index.remove(&key);
                }
                _ => {}
            }
        }
        if waiter.keys.is_empty() {
            self.woken.append(&mut waiter.deferred);
            self.wake();
        } else {
            self.waiters.insert(at, waiter);
            self.work = Some(IndexWork::Remove { at });
        }
    }

    /// a slot this node hands to its store; wake follows the last one of the pass
    pub(super) fn delivered(&mut self, value: &Value) {
        let Value::Entry(entry) = value else {
            return;
        };
        // background reaps only delete expired data and must not give waiters empty turns
        if self.waiters.is_empty() || !matches!(entry.kind, EntryKind::Cmd | EntryKind::Txn) {
            return;
        }
        if entry.keys.len() <= 4 * MARKS {
            for key in &entry.keys {
                self.written(entry.db, key);
            }
        } else {
            // a wide delivery can precede the indexing of its keys.
            if let Some(IndexWork::Add { at, missed, .. }) = &mut self.work
                && self.waiters[at].db == entry.db
            {
                *missed = Keys::All;
            }
            if let Some(index) = self.keys.get(usize::from(entry.db))
                && index.len() <= SLICE_KEYS
                && entry.keys.is_sorted()
            {
                let hits: Vec<_> = index
                    .keys()
                    .filter(|key| entry.keys.binary_search(key).is_ok())
                    .cloned()
                    .collect();
                for key in &hits {
                    self.written(entry.db, key);
                }
            } else {
                self.written_db(entry.db);
            }
        }
        // FLUSHDB and FLUSHALL give no waiter an element and end no wait: that of XREADGROUP they would
        // (NOGROUP), but it is refused here. SWAPDB can, and so can a command beside them
        let flush = |cmd: &Vec<Bytes>| {
            let name = cmd.first().map_or(&b""[..], |name| name);
            name.eq_ignore_ascii_case(b"flushdb") || name.eq_ignore_ascii_case(b"select")
        };
        if entry.cmds.iter().all(flush) {
            return;
        }
        for touch in &entry.touches {
            match touch {
                Touch::Key { db, key } => self.written(*db, key),
                Touch::Db(db) => self.written_db(*db),
                Touch::All => self.whole = [true; CLIENT_DBS as usize],
            }
        }
    }

    /// the backend came online or recovered: every waiter checks its keys again
    pub(super) fn wake_all(&mut self) {
        self.whole = [true; CLIENT_DBS as usize];
        self.wake();
    }

    /// marks key written for the waiters that check it: its owner of each type and its readers
    fn written(&mut self, db: u8, key: &Bytes) {
        if let Some(IndexWork::Add {
            at,
            missed: missed @ Keys::Of(_),
            ..
        }) = &mut self.work
            && self.waiters[at].db == db
        {
            missed.add(key.clone());
        }
        let db = usize::from(db);
        let Some(queues) = self.keys.get(db).and_then(|index| index.get(key)) else {
            return;
        };
        if self.whole[db] {
            return;
        }
        for at in queues.checks() {
            self.marks += 1;
            let waiter = self.waiters.get_mut(&at).expect("an indexed waiter");
            // due for all its keys already
            if !matches!(waiter.written, Keys::All) {
                waiter.written.add(key.clone());
                self.woken.insert(at);
            }
        }
        self.whole[db] = self.marks > MARKS;
    }

    /// a write that names no keys (SWAPDB): every waited key of the database
    fn written_db(&mut self, db: u8) {
        if let Some(whole) = self.whole.get_mut(usize::from(db)) {
            *whole = true;
        }
    }

    /// grants the turns for the writes of this pass. the check of a woken waiter reads after the
    /// apply, which the store runs first
    pub(super) fn wake(&mut self) {
        self.marks = 0;
        let whole = std::mem::take(&mut self.whole);
        if whole.contains(&true) {
            for (&at, waiter) in &mut self.waiters {
                if waiter.checks && whole[usize::from(waiter.db)] {
                    waiter.written = Keys::All;
                    self.woken.insert(at);
                }
            }
        }
        // after removal, the next owner must see all of its new keys in one turn.
        if matches!(&self.work, Some(IndexWork::Remove { .. })) {
            return;
        }
        for at in std::mem::take(&mut self.woken) {
            self.grant(at);
        }
    }

    /// the next turn of a waiter that has keys to check
    fn grant(&mut self, at: u64) {
        let Some(waiter) = self.waiters.get_mut(&at) else {
            // deferred to another waiter, and gone before it
            return;
        };
        if waiter.turn.is_some() || waiter.written.is_empty() {
            return;
        }
        let written = std::mem::take(&mut waiter.written);
        waiter.turn = Some(written.clone());
        let freed = Keys::Of(std::mem::take(&mut waiter.freed));
        waiter.send_grant(freed, written);
    }
}

/// whether an applied pop took an element; an empty one, or one refused by its backend, changed
/// nothing on any node
pub(super) fn took(replies: &AppliedReplies) -> bool {
    matches!(replies, AppliedReplies::Backend(frames)
        if frames.iter().all(|frame| !is_null(frame) && !frame.starts_with(b"-")))
}

impl Node {
    /// nothing more comes on this node, so every wait here ends
    pub(super) fn waits_end(&self) -> Option<&'static [u8]> {
        *self.acl.over().borrow()
    }

    pub(super) fn index_step(&mut self) -> Result<()> {
        if self.blocking.work.is_some() {
            self.blocking.advance();
        } else if let Some(request) = self.blocking.ready_pop.take() {
            self.blocking(request, self.admission())?;
        } else if let Some(request) = self.blocking.pending.pop_front() {
            self.begin_blocking(request, self.admission())?;
        }
        Ok(())
    }

    pub(super) fn begin_blocking(
        &mut self,
        mut request: BlockRequest,
        rejection: Option<Bytes>,
    ) -> Result<()> {
        if let BlockRequest::Pop { ahead, .. } = &mut request
            && Registry::end_of_slice(ahead, 0) != ahead.len()
        {
            let unchecked = std::mem::take(ahead).into();
            self.blocking.work = Some(IndexWork::Pop {
                request: Box::new(request),
                unchecked,
                seen: BTreeSet::new(),
            });
            return Ok(());
        }
        self.blocking(request, rejection)
    }

    fn blocking(&mut self, request: BlockRequest, rejection: Option<Bytes>) -> Result<()> {
        match request {
            BlockRequest::Register {
                id,
                db,
                keys,
                key_type,
                grant,
                first_read,
            } => {
                if let Some(first) = first_read {
                    if let Some(status) = rejection {
                        drop(first.admission.send(status));
                        self.blocking.work = Some(IndexWork::Discard {
                            keys,
                            reads: first.batch.reads,
                        });
                        return Ok(());
                    }
                    self.blocking.register(id, db, keys, key_type, grant);
                    if let Some(pin) = &first.batch.pin {
                        pin.admit(self.acl.subscribers.read_generation());
                    }
                    self.send_store(StoreRequest::Reads {
                        db,
                        batch: first.batch,
                    })?;
                    drop(first.admission.send(OK));
                } else {
                    self.blocking.register(id, db, keys, key_type, grant);
                }
            }
            BlockRequest::EndTurn(id) => self.blocking.end_turn(id),
            BlockRequest::Remove(id) => self.blocking.remove(id),
            BlockRequest::Reads { db, batch } => {
                if let Some(status) = rejection {
                    let status = self.waits_end().map_or(status, Bytes::from_static);
                    drop(batch.reply.send(Err(status)));
                } else {
                    if let Some(pin) = &batch.pin {
                        pin.admit(self.acl.subscribers.read_generation());
                    }
                    self.send_store(StoreRequest::Reads { db, batch })?;
                }
            }
            BlockRequest::Pop {
                id,
                judged,
                ahead,
                deadline,
                db,
                resp3,
                mode,
                command,
                boundary,
                start,
                reply,
                applied,
            } => {
                // the client answers its timeout once the pop is known not to be proposed
                let waits = rejection.is_some() || self.core.log_full().is_some();
                let refused = if waits || deadline.is_some_and(|d| Instant::now() >= d) {
                    Some(self.waits_end().unwrap_or(NOT_PROPOSED))
                } else if self.acl.generation() != judged {
                    self.blocking.renew(id);
                    Some(AGAIN)
                } else if !self.blocking.may_pop(id, &ahead) {
                    Some(AGAIN)
                } else {
                    None
                };
                if let Some(answer) = refused {
                    complete(reply, Some(applied), Bytes::from_static(answer));
                    return Ok(());
                }
                self.submit(
                    Request::Submit {
                        db,
                        resp3,
                        mode,
                        kind: EntryKind::Cmd,
                        commands: vec![command],
                        watch: vec![],
                        reply,
                        applied,
                        early: Arc::default(),
                        retry_eval: None,
                        boundary,
                        // a pop waits before it is proposed, and no SPOP waits
                        candidates: Default::default(),
                        registration: None,
                        read_admission: None,
                    },
                    None,
                    Some(PopStart {
                        waiter: id,
                        deadline,
                        start,
                    }),
                )?;
            }
            BlockRequest::Replicas { since, reply } => {
                // without a quorum an admitted WAIT goes on. nothing more comes on a node that leaves
                let over = matches!(self.stand(), Stand::Leaving | Stand::Removed);
                let end = self.waits_end().map(Bytes::from_static);
                let count = match end.or(rejection.filter(|_| over)) {
                    Some(refusal) => Err(refusal),
                    None => Ok(replicas(&self.core, self.config.node_id, since)),
                };
                // a client that left needs no count
                let _ = reply.send(count);
            }
        }
        Ok(())
    }
}

/// the other nodes of the data view that applied slot since, or all of them
pub(super) fn replicas(core: &Core, me: NodeId, since: Option<Slot>) -> usize {
    core.data_view()
        .filter(|&peer| peer != me)
        .filter(|&peer| since.is_none_or(|slot| core.peer_applied(peer) >= Some(slot)))
        .count()
}

/// `full`: each voter that holds a copy has applied the slot
pub(super) fn everywhere(core: &Core, slot: Slot) -> bool {
    core.data_view()
        .all(|peer| core.peer_applied(peer) >= Some(slot))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use valkeyraft_cmd::KeyType::{self, List, Stream, Zset};
    use valkeyraft_proto::{Entry, EntryId, EntryKind, Mode, Touch, Value};

    use super::{Grant, Keys, MARKS, Registry};

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn keys(s: &str) -> Vec<Bytes> {
        s.split_whitespace().map(b).collect()
    }

    /// registers a waiter in db 0; the receiver holds its turns
    fn wait(r: &mut Registry, id: u64, k: &str, key_type: KeyType) -> UnboundedReceiver<Grant> {
        let (grant, turns) = unbounded_channel();
        r.register(id, 0, keys(k), key_type, grant);
        while r.work.is_some() {
            r.advance();
        }
        turns
    }

    /// the one turn granted since the last call: the keys freed and the keys to check
    fn granted(turns: &mut UnboundedReceiver<Grant>) -> Option<Grant> {
        let grant = turns.try_recv().ok()?;
        assert!(turns.try_recv().is_err(), "one turn at a time");
        Some(grant)
    }

    /// a turn over these keys; * for all of them
    fn turn(freed: &str, written: &str) -> Option<Grant> {
        let named = |s| match s {
            "*" => Keys::All,
            _ => Keys::Of(keys(s).into_iter().collect()),
        };
        Some(Grant {
            freed: named(freed),
            written: named(written),
        })
    }

    /// a waiter past its first turn
    fn park(r: &mut Registry, id: u64, k: &str, key_type: KeyType) -> UnboundedReceiver<Grant> {
        let mut turns = wait(r, id, k, key_type);
        granted(&mut turns);
        r.end_turn(id);
        turns
    }

    fn entry(db: u8, k: &str, touches: Vec<Touch>, kind: EntryKind) -> Value {
        Value::Entry(
            Entry {
                id: EntryId {
                    origin: 1,
                    incarnation: 1,
                    seq: 1,
                },
                ts_ms: 1,
                seed: 0,
                db,
                kind,
                mode: Mode::Quorum,
                keys: keys(k),
                cmds: vec![vec![b("SET")]],
                boundaries: Vec::new(),
                watch: Vec::new(),
                touches,
            }
            .into(),
        )
    }

    /// one pass of the actor that delivers these entries
    fn deliver(r: &mut Registry, values: &[Value]) {
        for value in values {
            r.delivered(value);
        }
        r.wake();
    }

    /// an entry of a command that names no keys
    fn whole(touch: Touch, name: &'static str) -> Value {
        let mut value = entry(0, "", vec![touch], EntryKind::Cmd);
        if let Value::Entry(entry) = &mut value {
            entry.cmds = vec![vec![b(name)]];
        }
        value
    }

    fn write(r: &mut Registry, k: &str) {
        deliver(r, &[entry(0, k, vec![], EntryKind::Cmd)]);
    }

    /// nothing of a finished wait stays behind
    fn assert_empty(r: &Registry) {
        assert!(r.waiters.is_empty() && r.arrivals.is_empty());
        assert!(r.keys.iter().all(|index| index.is_empty()));
    }

    #[test]
    fn registration_returns_to_the_actor_between_portions() {
        let mut r = Registry::default();
        let keys: Vec<_> = (0..1_025).map(|i| Bytes::from(i.to_string())).collect();
        let (grant, _turns) = unbounded_channel();
        r.register(1, 0, keys, List, grant);
        assert!(
            r.keys[0].len() <= 512,
            "{} keys before yielding",
            r.keys[0].len()
        );
        write(&mut r, "1024");
        while r.work.is_some() {
            r.advance();
        }
        let mut turns = _turns;
        assert_eq!(granted(&mut turns), turn("*", "*"));
        r.end_turn(1);
        assert_eq!(granted(&mut turns), turn("", "1024"));
        let mut next = park(&mut r, 2, "1024", List);
        r.remove(1);
        assert!(r.work.is_some());
        while r.work.is_some() {
            r.advance();
        }
        assert_eq!(granted(&mut next), turn("1024", "1024"));
        r.remove(2);
        assert_empty(&r);
    }

    #[test]
    fn cancelling_a_partial_registration_releases_the_index_in_portions() {
        let mut r = Registry::default();
        let (grant, turns) = unbounded_channel();
        let keys = (0..2_049).map(|i| Bytes::from(i.to_string())).collect();
        r.register(1, 0, keys, List, grant);
        assert_eq!(r.keys[0].len(), 512);
        drop(turns);
        r.advance();
        while r.work.is_some() {
            let before = r.keys[0].len();
            r.advance();
            assert!(before - r.keys[0].len() <= 512);
        }
        assert_empty(&r);
    }

    mod costs;

    /// one key: the earliest waiter owns it until it leaves. a write wakes the owner only, and a
    /// later waiter checks the key once it owns it and the owner left something to check
    #[test]
    fn the_earliest_waiter_of_a_key_owns_it() {
        let mut r = Registry::default();
        let mut first = wait(&mut r, 1, "k", List);
        let mut second = wait(&mut r, 2, "k", List);
        assert_eq!(granted(&mut first), turn("*", "*"));
        assert_eq!(
            granted(&mut second),
            turn("", "*"),
            "it arrives, but the key is not its own"
        );
        r.end_turn(2);
        write(&mut r, "k");
        assert_eq!(granted(&mut first), None, "its turn is not over");
        r.end_turn(1);
        assert_eq!(granted(&mut first), turn("", "k"));
        r.end_turn(1);
        write(&mut r, "k");
        assert_eq!(granted(&mut first), turn("", "k"));
        assert_eq!(granted(&mut second), None);
        // served, or gone in its turn: the key may hold more
        r.remove(1);
        assert_eq!(granted(&mut second), turn("k", "k"));
        r.end_turn(2);
        // an owner that had checked everything leaves nothing to check
        let mut third = park(&mut r, 3, "k", List);
        r.remove(2);
        assert_eq!(granted(&mut third), None);
        write(&mut r, "k");
        assert_eq!(granted(&mut third), turn("k", "k"));
        r.remove(3);
        r.remove(3);
        assert_empty(&r);
    }

    /// a write during a turn, and one granted but never checked, reach the next owner
    #[test]
    fn unchecked_writes_pass_to_the_next_owner() {
        let mut r = Registry::default();
        let mut first = park(&mut r, 1, "a b", List);
        let mut second = park(&mut r, 2, "b c", List);
        write(&mut r, "a");
        assert_eq!(granted(&mut first), turn("", "a"));
        write(&mut r, "b");
        assert_eq!(granted(&mut second), None, "b is not its own");
        r.remove(1);
        assert_eq!(granted(&mut second), turn("b", "b"));
        r.remove(2);
        assert_empty(&r);
    }

    /// a waiter pops only keys of its own, and learns of each key as it gets it
    #[test]
    fn a_later_waiter_never_gets_a_sleeping_older_waiters_key() {
        let mut r = Registry::default();
        let _first = park(&mut r, 1, "a", List);
        let mut second = wait(&mut r, 2, "a b c", List);
        assert_eq!(granted(&mut second), turn("b c", "*"));
        r.end_turn(2);
        write(&mut r, "a c");
        assert_eq!(granted(&mut second), turn("", "c"));
        r.end_turn(2);
        // the first waiter checks a; it leaves before it is done
        r.remove(1);
        assert_eq!(granted(&mut second), turn("a", "a"));
    }

    /// a list and a sorted set of one name are waited on apart: neither pop holds the other back
    #[test]
    fn waiters_of_another_type_do_not_hold_a_key() {
        let mut r = Registry::default();
        let mut zset = park(&mut r, 1, "k", Zset);
        let mut list = wait(&mut r, 2, "k", List);
        assert_eq!(granted(&mut list), turn("*", "*"));
        r.end_turn(2);
        write(&mut r, "k");
        assert_eq!(granted(&mut zset), turn("", "k"));
        assert_eq!(granted(&mut list), turn("", "k"));
    }

    /// readers (XREAD BLOCK) all wake, own nothing and have no first grant: registration reads
    #[test]
    fn readers_all_wake_and_hold_nothing() {
        let mut r = Registry::default();
        let mut readers = [wait(&mut r, 1, "s t", Stream), wait(&mut r, 2, "s", Stream)];
        let mut pop = wait(&mut r, 3, "s", List);
        assert_eq!(granted(&mut pop), turn("*", "*"));
        for (id, reader) in (1..).zip(&mut readers) {
            assert_eq!(granted(reader), None);
            r.end_turn(id);
        }
        write(&mut r, "s");
        for reader in &mut readers {
            assert_eq!(granted(reader), turn("", "s"));
        }
        for id in 1..=3 {
            r.remove(id);
        }
        assert_empty(&r);
    }

    /// a pop behind a key an earlier waiter is about to check waits for the end of that turn, once:
    /// writes that keep the earlier waiter awake do not hold the later one back for ever
    #[test]
    fn a_pop_lets_the_awake_owners_of_its_earlier_keys_go_first_once() {
        let mut r = Registry::default();
        let mut first = park(&mut r, 1, "a", List);
        let mut second = park(&mut r, 2, "a b", List);
        write(&mut r, "b");
        assert_eq!(granted(&mut second), turn("", "b"));
        assert!(r.may_pop(2, &keys("a")), "the owner of a sleeps");
        r.end_turn(2);
        write(&mut r, "a b");
        assert_eq!(granted(&mut second), turn("", "b"));
        assert_eq!(granted(&mut first), turn("", "a"));
        assert!(!r.may_pop(2, &keys("a")));
        assert_eq!(granted(&mut second), None);
        write(&mut r, "a");
        r.end_turn(1);
        assert_eq!(granted(&mut first), turn("", "a"), "awake again");
        assert_eq!(granted(&mut second), turn("", "b"));
        assert!(r.may_pop(2, &keys("a")));
        // it sleeps and wakes: the earlier one, which leaves in its turn, goes first again
        r.end_turn(2);
        write(&mut r, "b");
        assert_eq!(granted(&mut second), turn("", "b"));
        assert!(!r.may_pop(2, &keys("a")));
        r.remove(1);
        assert_eq!(granted(&mut second), turn("a", "a b"));
        assert!(r.may_pop(2, &[]));
        // a key that becomes its own during its turn is looked at before another is popped
        let mut third = park(&mut r, 3, "b c", List);
        write(&mut r, "c");
        assert_eq!(granted(&mut third), turn("", "c"));
        r.remove(2);
        assert!(!r.may_pop(3, &[]));
        assert_eq!(granted(&mut third), turn("b", "b c"));
        assert!(r.may_pop(3, &[]));
        r.remove(3);
        assert!(!r.may_pop(3, &[]), "it left");
        assert_empty(&r);
    }

    /// a waiter that let an earlier one go first has its turn when that one is served or leaves, also
    /// when the key passes to a third
    #[test]
    fn a_waiter_held_back_is_let_go_when_the_earlier_one_leaves() {
        let mut r = Registry::default();
        let mut first = park(&mut r, 1, "a", List);
        let mut second = park(&mut r, 2, "a", List);
        let mut third = park(&mut r, 3, "a b", List);
        write(&mut r, "a b");
        assert_eq!(granted(&mut first), turn("", "a"));
        assert_eq!(granted(&mut third), turn("", "b"));
        assert!(!r.may_pop(3, &keys("a")), "the owner of a is awake");
        r.remove(1);
        assert_eq!(granted(&mut second), turn("a", "a"));
        assert_eq!(granted(&mut third), turn("", "b"));
    }

    #[test]
    fn background_reaps_wake_nobody() {
        let mut r = Registry::default();
        let mut w = park(&mut r, 1, "k", List);
        deliver(&mut r, &[entry(0, "k", vec![], EntryKind::Reap)]);
        assert_eq!(granted(&mut w), None);
        write(&mut r, "k");
        assert_eq!(granted(&mut w), turn("", "k"));
    }

    /// wake sources: keys of the waiter's db, touches of a key, a db or all; nothing else
    #[test]
    fn delivered_writes_wake_the_waiters_of_their_keys() {
        let mut r = Registry::default();
        let (grant, mut w) = unbounded_channel();
        r.register(1, 2, keys("k l"), List, grant);
        granted(&mut w);
        r.end_turn(1);
        let touch = |db| vec![Touch::Key { db, key: b("k") }];
        let txn = EntryKind::Txn;
        // FLUSHDB beside a write of k, in one transaction: cmds holds another command
        let flushed_first = entry(2, "k", vec![Touch::Db(2)], txn);
        for (value, wakes) in [
            (flushed_first, turn("", "*")),
            (entry(2, "x k", vec![], txn), turn("", "k")),
            (entry(3, "k", vec![], txn), None),
            (entry(2, "x", vec![], txn), None),
            (entry(0, "", touch(2), txn), turn("", "k")),
            (entry(0, "", touch(3), txn), None),
            (whole(Touch::Db(2), "SWAPDB"), turn("", "*")),
            (whole(Touch::Db(2), "FlushDB"), None),
            (whole(Touch::Db(1), "SWAPDB"), None),
            (whole(Touch::All, "FLUSHDB"), None),
            (whole(Touch::All, "SWAPDB"), turn("", "*")),
            (Value::Noop, None),
        ] {
            deliver(&mut r, std::slice::from_ref(&value));
            assert_eq!(granted(&mut w), wakes, "{value:?}");
            r.end_turn(1);
        }
        r.wake_all();
        assert_eq!(granted(&mut w), turn("", "*"));
    }

    /// a flush wakes nobody, but it hides none of the other commands of its transaction, whichever of
    /// them comes first
    #[test]
    fn a_flush_beside_a_swap_wakes_the_waiters_of_both_databases() {
        let mut r = Registry::default();
        let (grant, mut w) = unbounded_channel();
        r.register(1, 3, keys("k"), List, grant);
        granted(&mut w);
        r.end_turn(1);
        let [swap, flush] = [vec![b("SWAPDB"), b("0"), b("3")], vec![b("FLUSHDB")]];
        for cmds in [[swap.clone(), flush.clone()], [flush, swap]] {
            let touches = vec![Touch::Db(0), Touch::Db(3)];
            let mut value = entry(0, "", touches, EntryKind::Txn);
            if let Value::Entry(entry) = &mut value {
                entry.cmds = cmds.into();
            }
            deliver(&mut r, &[value]);
            assert_eq!(granted(&mut w), turn("", "*"));
            r.end_turn(1);
        }
    }

    /// a command may name a key twice; a late Remove of an unknown wait changes nothing
    #[test]
    fn repeated_keys_and_unknown_waits() {
        let mut r = Registry::default();
        let mut first = wait(&mut r, 1, "k k", List);
        assert_eq!(granted(&mut first), turn("*", "*"));
        let mut second = park(&mut r, 2, "k j k", List);
        r.remove(99);
        r.end_turn(99);
        r.remove(1);
        assert_eq!(granted(&mut second), turn("k", "k"));
        r.remove(2);
        assert_empty(&r);
    }

    /// a key that many writes of one pass name is marked until a pass has marked enough: from then on
    /// the database counts as written, and every waiter that checks a key of it is woken
    #[test]
    fn a_pass_marks_a_bounded_number_of_keys() {
        let mut r = Registry::default();
        let many: Vec<String> = (0..=MARKS).map(|i| format!("s{i}")).collect();
        let mut readers: Vec<_> = (0..3)
            .map(|id| park(&mut r, id, &many.join(" "), Stream))
            .collect();
        let mut other = park(&mut r, 3, "k", List);
        let mut behind = park(&mut r, 4, "k", List);
        let writes = |n: usize| -> Vec<Value> {
            let one = |key: &String| entry(0, key, vec![], EntryKind::Cmd);
            many[..n].iter().map(one).collect()
        };
        deliver(&mut r, &writes(2));
        for (id, reader) in (0..).zip(&mut readers) {
            assert_eq!(granted(reader), turn("", "s0 s1"));
            r.end_turn(id);
        }
        assert_eq!(granted(&mut other), None);
        // three readers: a third of the bound is enough
        deliver(&mut r, &writes(MARKS / 3 + 1));
        for (id, reader) in (0..).zip(&mut readers) {
            assert_eq!(granted(reader), turn("", "*"));
            r.end_turn(id);
        }
        assert_eq!(granted(&mut other), turn("", "*"));
        assert_eq!(granted(&mut behind), None, "it has no key to check");
        r.end_turn(3);
        // the next pass counts anew
        write(&mut r, "s7");
        assert_eq!(granted(&mut readers[0]), turn("", "s7"));
        assert_eq!(granted(&mut other), None);
        write(&mut r, &many.join(" "));
        assert_eq!(granted(&mut other), turn("", "*"));
        // the next owner checks what the first one had not: every key of its own
        r.remove(3);
        assert_eq!(granted(&mut behind), turn("k", "k"));
    }

    /// only a key somebody waits on is a mark: longer writes of other keys cost the waiters nothing
    #[test]
    fn keys_nobody_waits_on_are_no_marks() {
        let mut r = Registry::default();
        let mut waiters = [park(&mut r, 1, "k", List), park(&mut r, 2, "k", Stream)];
        let others: Vec<String> = (0..=MARKS).map(|i| format!("s{i}")).collect();
        write(&mut r, &others.join(" "));
        assert_eq!(waiters.each_mut().map(granted), [None, None]);
        // nor do they hide one that is waited on
        write(&mut r, &format!("{} k", others.join(" ")));
        assert_eq!(
            waiters.each_mut().map(granted),
            [turn("", "k"), turn("", "k")]
        );
    }

    /// what a waiter that is slow to end its turn has to check stays bounded too, over many passes
    #[test]
    fn a_long_turn_collects_a_bounded_number_of_keys() {
        let mut r = Registry::default();
        let many: Vec<String> = (0..=MARKS).map(|i| format!("s{i}")).collect();
        let mut turns = wait(&mut r, 1, &many.join(" "), List);
        granted(&mut turns);
        for keys in many.chunks(1_000) {
            write(&mut r, &keys.join(" "));
        }
        r.end_turn(1);
        assert_eq!(granted(&mut turns), turn("", "*"));
    }

    /// the fastest of some runs: the others were disturbed
    fn fastest(mut run: impl FnMut() -> Duration) -> Duration {
        let runs = (0..5).map(|_| run());
        runs.min().expect("a run").max(Duration::from_micros(50))
    }

    /// a write to a whole database costs the actor nothing for each key waited on, and many of them in
    /// one pass cost no more than one. the bound is far below what a walk over the keys would take
    #[test]
    fn writes_to_a_whole_database_do_not_walk_the_waited_keys() {
        let wide = |n: usize| {
            (0..n)
                .map(|i| format!("x{i}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let cost = |waited: usize, name: &'static str, n: usize| {
            let mut r = Registry::default();
            let _turns = [
                park(&mut r, 0, &wide(waited), List),
                park(&mut r, 1, &wide(waited), Stream),
            ];
            let writes: Vec<_> = (0..n).map(|_| whole(Touch::Db(0), name)).collect();
            fastest(|| {
                let at = Instant::now();
                deliver(&mut r, &writes);
                let took = at.elapsed();
                (0..2).for_each(|id| r.end_turn(id));
                took
            })
        };
        for name in ["SWAPDB", "FLUSHDB"] {
            let (few, many) = (cost(1, name, 1_000), cost(60_000, name, 1_000));
            assert!(
                many < few * 20,
                "{name}: {many:?} beside 60000 keys, {few:?} beside 1"
            );
        }
    }

    /// readers of the same many streams: a write to all of them costs a bounded number of marks, not
    /// one for each key of each reader
    #[test]
    fn a_wide_write_beside_many_wide_readers_is_not_their_product() {
        let streams = (0..20_000)
            .map(|i| format!("x{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let write = entry(0, &streams, vec![], EntryKind::Cmd);
        let cost = |readers: u64| {
            let mut r = Registry::default();
            let _turns: Vec<_> = (0..readers)
                .map(|id| park(&mut r, id, &streams, Stream))
                .collect();
            fastest(|| {
                let at = Instant::now();
                deliver(&mut r, std::slice::from_ref(&write));
                let took = at.elapsed();
                (0..readers).for_each(|id| r.end_turn(id));
                took
            })
        };
        let (one, many) = (cost(1), cost(60));
        assert!(many < one * 20, "{many:?} for 60 readers, {one:?} for one");
    }

    /// work per delivered entry follows its keys and the waiters it wakes: the waiters and waited
    /// keys there are do not matter. the ratios leave room for a loaded host; a walk over all
    /// waiters would miss them a thousandfold
    #[test]
    fn unrelated_waiters_cost_a_delivery_nothing() {
        let many = |prefix: &str, n: usize| {
            let names: Vec<String> = (0..n).map(|i| format!("{prefix}{i}")).collect();
            names.join(" ")
        };
        let writes = entry(0, &many("w", 2_000), vec![], EntryKind::Cmd);
        let best = |r: &mut Registry| {
            let took = (0..20).map(|_| {
                let at = Instant::now();
                deliver(r, std::slice::from_ref(&writes));
                at.elapsed()
            });
            took.min().expect("a run").max(Duration::from_micros(50))
        };
        let mut r = Registry::default();
        let _one = park(&mut r, 0, "k", List);
        let alone = best(&mut r);
        let _parked: Vec<_> = (1..10_000)
            .map(|id| park(&mut r, id, if id % 2 == 0 { "k" } else { "k l" }, List))
            .collect();
        let _wide = park(&mut r, 10_000, &many("x", 60_000), List);
        let crowded = best(&mut r);
        assert!(
            crowded < alone * 20,
            "{crowded:?} with waiters, {alone:?} without"
        );
    }
}
