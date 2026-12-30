//! membership checks at the ordered output of each core call, before group commit can
//! combine calls made under different views or cursors.

use super::*;
use valkeyraft_core::{ConfigRefusal, Hold};
use valkeyraft_proto::{ConfigChange, Kind, Op};

fn cfg_lead(cfg: &CoreConfig) -> u64 {
    cfg.lead_override.unwrap_or(cfg.base.current.lead)
}

/// an id has one kind for ever
pub(super) fn is_arbiter(cfg: &CoreConfig, ledger: &Ledger) -> bool {
    let mut first = cfg.base.current.members.iter();
    first.any(|m| m.id == cfg.me && m.kind == Kind::Arbiter)
        || ledger
            .history
            .as_ref()
            .is_some_and(|h| h.is_arbiter(cfg.me))
}

/// an arbiter votes on what others propose. it has no slot, no store and no client, and it needs no base file
fn is_of_a_master(me: NodeId, out: &Output) -> bool {
    match out {
        Output::Persist(WalRecord::Accept { owner, .. }) => *owner == me,
        Output::Persist(WalRecord::NextOwnSlot(_) | WalRecord::Reserved(_))
        | Output::Proposed { .. }
        | Output::Chosen { .. }
        | Output::NeedBase { .. } => true,
        Output::Send { msg, .. } => match msg {
            Msg::Heartbeat(h) => h.skip.from < h.skip.to || h.applied.is_some() || h.have.is_some(),
            Msg::Accepted { skip, .. } => skip.from < skip.to,
            Msg::Propose { .. } => true,
            _ => false,
        },
        _ => false,
    }
}

#[test]
fn o7_requires_a_written_noop_majority_before_the_frontier() {
    for (votes, after, allowed) in [
        (vec![1, 1], false, true),
        (vec![1], false, false),
        (vec![1, 2], false, false),
        (vec![0, 0], false, false),
        (vec![1, 1], true, false),
    ] {
        let mut ledger = Ledger::new(vec![0, 1, 2]);
        let mut m = Monitor::default();
        let msg = Msg::Propose {
            slot: 3,
            skip_from: 3,
            value: Value::Noop,
            ring: 0,
        };
        m.sent(&msg);
        if after {
            m.frontier(&ledger, 3, 6);
        }
        for (i, round) in votes.into_iter().enumerate() {
            ledger.vote(2, i as NodeId, Ballot { node: 0, round }, 0, (3, 4), &[]);
        }
        if !after {
            m.frontier(&ledger, 3, 6);
        }
        let claim = Msg::Heartbeat(valkeyraft_core::Heartbeat {
            skip: valkeyraft_core::Skip::new(3, 6),
            ..Default::default()
        });
        assert_eq!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| m.sent(&claim))).is_ok(),
            allowed
        );
    }
}

#[derive(Default)]
pub(super) struct Monitor {
    pub cursor: Slot,
    pub told: Slot,
    pub fence: Option<Slot>,
    /// a vote, a claim and a proposal need it beside the fence (a12)
    born: bool,
    peers: BTreeMap<NodeId, Heard>,
    prepares: BTreeSet<Ballot>,
    learned: BTreeSet<Slot>,
    // a noop majority retires a proposal
    proposals: BTreeMap<Slot, Value>,
    claims: BTreeMap<Slot, Slot>,
    /// the entries whose slot is taken and not told
    admitted: BTreeMap<Slot, EntryId>,
    /// 6.7: the time of the last delivery of a promotion, whom it names, and its slot
    promoted: Option<(u64, NodeId, u64, Slot)>,
    /// the newest epoch that an answer to `BaseReq` told of, with its members
    pub reported: (u32, BTreeSet<NodeId>),
    /// whom this node asked for its table, until the first answer: the core takes no other one
    pub asked: Option<NodeId>,
    /// whom it asked before `changes::settles`
    pub settled: Option<NodeId>,
    /// the slot of the last base file that this run took
    installed: Slot,
    /// when a peer first told of a change at this slot, which is not delivered here
    told_of: BTreeMap<Slot, u64>,
}

#[derive(Default)]
struct Heard {
    last: u64,
    /// its last hello, which brings it into the view too
    hello: u64,
    /// the wal that `durable` speaks of
    uid: Option<u64>,
    durable: Slot,
    /// its last word, which can be a lower one, and the wal that it speaks of
    said: Option<(u64, Slot)>,
    heartbeat: Option<Report>,
}

#[test]
fn o7_keeps_a_proposal_after_an_ordinary_restart() {
    let propose = Msg::Propose {
        slot: 3,
        skip_from: 3,
        value: Value::Noop,
        ring: 0,
    };
    let mut s = Sim::cluster(1, 3, |_| {});
    s.nodes[0].monitor.sent(&propose);
    s.power_loss(0, u64::MAX);
    s.restart(0);
    assert!(std::panic::catch_unwind(|| s.nodes[0].monitor.written_skip(3)).is_err());
}

struct Report {
    time: u64,
    uid: u64,
    /// by its last heartbeat, and by all of its present link
    applied: (Option<Slot>, Option<Slot>),
    current_link: bool,
    reported: (Slot, Option<Slot>),
    actual: (Slot, Option<Slot>),
    beat: valkeyraft_core::Heartbeat,
}

#[test]
fn durable_report_survives_link_end_until_an_accepted_hello() {
    let mut monitor = Monitor::default();
    let beat = |durable| {
        Msg::Heartbeat(valkeyraft_core::Heartbeat {
            durable,
            ..Default::default()
        })
    };
    monitor.received(10, 1, &beat(12), Some((12, Some(0))));
    monitor.received(11, 1, &beat(4), Some((4, Some(0))));
    assert_eq!(monitor.durable_report(1, None), 12);
    monitor.reset_link(1);
    assert_eq!(monitor.durable_report(1, None), 12);
    monitor.accept_hello(11, 1);
    assert_eq!(monitor.durable_report(1, None), 0);
    assert!(
        monitor.peers[&1].heartbeat.is_some(),
        "the lease word survives the hello"
    );
    monitor.received(12, 1, &beat(5), Some((5, Some(0))));
    assert_eq!(monitor.durable_report(1, None), 5);
}

impl Monitor {
    /// a message of the peer came then and waits: it is in the view, and what it says is not known yet
    pub fn heard(&mut self, at: u64, sender: NodeId) {
        let last = &mut self.peers.entry(sender).or_default().last;
        *last = at.max(*last);
    }

    /// of the wal that the table names, if it names one
    pub(super) fn durable_report(&self, from: NodeId, uid: Option<u64>) -> Slot {
        let peer = self.peers.get(&from);
        let peer = peer.filter(|p| uid.is_none() || uid == p.uid);
        peer.map_or(0, |p| p.durable)
    }

    /// 5.3: whom to link to while the own table is older than this one
    pub fn told_members(&mut self, now: &ConfigBase) {
        self.reported = self.kept(now);
    }

    /// `reported` after this answer. where a change is still pending, the answer is no news beside one that has it in force
    pub fn kept(&self, now: &ConfigBase) -> (u32, BTreeSet<NodeId>) {
        let newest = now.pending.as_ref().unwrap_or(&now.current);
        let ids = newest.members.iter().chain(changes::voters(&now.current));
        let news = newest.epoch > self.reported.0
            || newest.epoch == self.reported.0 && now.pending.is_none();
        if news {
            (newest.epoch, ids.map(|m| m.id).collect())
        } else {
            self.reported.clone()
        }
    }

    pub fn received(
        &mut self,
        now: u64,
        sender: NodeId,
        msg: &Msg,
        actual: Option<(Slot, Option<Slot>)>,
    ) {
        let peer = self.peers.entry(sender).or_default();
        if *msg == Msg::Leaving {
            peer.heartbeat = None;
            return;
        }
        // other messages of this peer can have come since, and wait
        peer.last = now.max(peer.last);
        if let Msg::Heartbeat(h) = msg {
            // an older heartbeat of the present link can come later
            let before = peer.heartbeat.as_ref().filter(|r| r.current_link);
            let before = before.and_then(|r| r.applied.1);
            let same = peer.uid.replace(h.uid) == Some(h.uid);
            let most = h.applied.max(before.filter(|_| same));
            if !same {
                peer.durable = 0;
            }
            peer.durable = peer.durable.max(h.durable);
            peer.said = Some((h.uid, h.durable));
            if let Some(slot) = h.config_seen {
                self.told_of.entry(slot).or_insert(now);
            }
            // a promoted node can write `Joined` between a heartbeat and the end of its batch
            let (cursor, fence) = actual.expect("state at heartbeat send");
            peer.heartbeat = Some(Report {
                time: now,
                uid: h.uid,
                applied: (h.applied, most),
                current_link: true,
                reported: (h.cursor, h.fence.filter(|_| h.joined && h.born)),
                actual: (cursor, fence.filter(|_| h.joined && h.born)),
                beat: h.clone(),
            });
        }
    }

    pub fn reset_link(&mut self, peer: NodeId) {
        for question in [&mut self.asked, &mut self.settled] {
            question.take_if(|asked| *asked == peer);
        }
        // a lease can use the last report through its original expiry. a new ballot
        // needs a report from the current connection.
        if let Some(report) = self.peers.get_mut(&peer).and_then(|p| p.heartbeat.as_mut()) {
            report.current_link = false;
        }
    }

    pub(super) fn accept_hello(&mut self, now: u64, peer: NodeId) {
        let heard = self.peers.entry(peer).or_default();
        (heard.hello, heard.durable, heard.said) = (now, 0, None);
    }

    pub fn restart(&mut self, wal: &[WalRecord], ledger: &Ledger) {
        self.told = 0;
        self.peers.clear();
        self.learned.clear();
        self.prepares.clear();
        self.admitted.clear();
        self.promoted = None;
        self.installed = 0;
        self.reported = Default::default();
        (self.asked, self.settled) = (None, None);
        self.told_of.clear();
        self.cursor = wal
            .iter()
            .rev()
            .find_map(|r| match r {
                WalRecord::Base { base, .. } => Some(*base),
                _ => None,
            })
            .unwrap_or(0);
        self.installed = self.cursor;
        self.fence = wal.iter().rev().find_map(|r| match r {
            WalRecord::Joined { fence, .. } => Some(*fence),
            _ => None,
        });
        self.born = wal.contains(&WalRecord::Born);
        if self.fence != Some(0) {
            for rec in wal {
                self.learn(rec, ledger);
            }
        }
    }

    // only an undecided slot of another owner below our fence can make us abstain.
    // entries and range decisions can be known above our cursor.
    fn learn(&mut self, record: &WalRecord, ledger: &Ledger) {
        let fence = self.fence.unwrap_or(Slot::MAX);
        if self.cursor >= fence {
            return;
        }
        match record {
            WalRecord::Decided { values } => {
                self.learned
                    .extend(values.iter().map(|(s, _)| *s).filter(|s| *s < fence));
            }
            WalRecord::Noops { owner, from, to } => {
                self.learned
                    .extend(ledger.owner_slots(*owner, *from, fence.min(*to)));
            }
            _ => {}
        }
    }

    // a later vote, even at the same time, cannot authorize a frontier already written.
    pub fn frontier(&mut self, ledger: &Ledger, from: Slot, to: Slot) {
        if from >= to {
            return;
        }
        let settled: Vec<_> = self
            .proposals
            .range(from..to)
            .map(|(&slot, _)| slot)
            .filter(|s| {
                ledger.decided.get(s) == Some(&Value::Noop)
                    && ledger.majorities(*s).any(|(b, _)| b.round > 0)
            })
            .collect();
        for slot in settled {
            self.proposals.remove(&slot);
        }
    }

    pub fn written_skip(&self, slot: Slot) {
        assert!(
            !self.proposals.contains_key(&slot),
            "O7: wrote a skip for proposed slot {slot} before a noop majority"
        );
    }

    fn claim(&mut self, from: Slot, to: Slot) {
        if from >= to {
            return;
        }
        assert!(
            from >= self.fence.unwrap_or(0),
            "O7: claim [{from},{to}) below fence {:?}",
            self.fence
        );
        assert!(
            self.proposals.range(from..to).next().is_none(),
            "O7: claim [{from},{to}) covers a proposal"
        );
        // keep the union so the reverse order (a proposal after a claim) costs one lookup
        let mut start = from;
        let mut end = to;
        if let Some((&lo, &hi)) = self.claims.range(..=from).next_back()
            && hi >= from
        {
            if hi >= to {
                return;
            }
            start = lo;
            end = end.max(hi);
        }
        while let Some((&lo, &hi)) = self.claims.range(start..=end).next() {
            end = end.max(hi);
            self.claims.remove(&lo);
        }
        self.claims.insert(start, end);
    }

    // only outputs that survived the batch cut can assert a lasting claim to another node.
    pub fn sent(&mut self, msg: &Msg) {
        match msg {
            Msg::Propose {
                slot,
                skip_from,
                value,
                ..
            } => {
                self.claim(*skip_from, *slot);
                assert!(
                    self.claims
                        .range(..=slot)
                        .next_back()
                        .is_none_or(|(_, hi)| slot >= hi),
                    "O7: proposal at claimed slot {slot}"
                );
                self.proposals.entry(*slot).or_insert_with(|| value.clone());
            }
            Msg::Accepted { skip, .. } => self.claim(skip.from, skip.to),
            Msg::Heartbeat(h) => self.claim(h.skip.from, h.skip.to),
            _ => {}
        }
    }

    /// from which slot on
    pub fn gives_votes(&self) -> Option<Slot> {
        self.fence.filter(|_| self.born)
    }

    pub fn has_lease(&self, cfg: &CoreConfig, ledger: &Ledger, now: u64) -> bool {
        self.leads_each_ring(cfg, ledger, now, true)
    }

    fn leads_each_ring(&self, cfg: &CoreConfig, ledger: &Ledger, now: u64, lease: bool) -> bool {
        let late = |(_, at): (&Slot, &u64)| now - at > cfg.lease_ms;
        if self.told_of.range(self.cursor..).any(late)
            || !self.majority(cfg, ledger, now, self.cursor, lease)
        {
            return false;
        }
        let Some(history) = &ledger.history else {
            return true;
        };
        // a voter sees the new ring only when it has delivered its change
        history
            .states
            .iter()
            .filter(|s| {
                s.ring_start == s.start && s.start > self.cursor && s.start - self.cursor < s.lead
            })
            .all(|s| self.majority(cfg, ledger, now, s.start, lease))
    }

    /// it heard the votes that a lease needs, long before one could end. each of them is in its view, and has said that it votes
    pub fn surely_leased(&self, cfg: &CoreConfig, ledger: &Ledger, now: u64) -> bool {
        let short = CoreConfig {
            lease_ms: cfg.suspect_ms / 2,
            suspect_ms: cfg.suspect_ms / 2,
            ..cfg.clone()
        };
        [true, false]
            .iter()
            .all(|lease| self.leads_each_ring(&short, ledger, now, *lease))
    }

    fn majority(&self, cfg: &CoreConfig, ledger: &Ledger, now: u64, at: Slot, lease: bool) -> bool {
        let (count, total) = self.vote_tally(cfg, ledger, now, at, lease);
        count > total / 2
    }

    pub(super) fn lease_count(
        &self,
        cfg: &CoreConfig,
        ledger: &Ledger,
        now: u64,
        at: Slot,
    ) -> usize {
        self.vote_tally(cfg, ledger, now, at, true).0
    }

    fn vote_tally(
        &self,
        cfg: &CoreConfig,
        ledger: &Ledger,
        now: u64,
        at: Slot,
        lease: bool,
    ) -> (usize, usize) {
        let voters = &ledger
            .history
            .as_ref()
            .map_or(&cfg.base.current, |h| h.at(at))
            .members;
        let votes = |cursor, fence: Option<Slot>| fence.is_some_and(|f| f <= at.max(cursor));
        let mut count = 0;
        let mut total = 0;
        for voter in voters.iter().filter(|m| m.voting) {
            total += 1;
            if voter.id == cfg.me {
                count += usize::from(votes(self.cursor, self.gives_votes()));
            } else if let Some(peer) = self.peers.get(&voter.id)
                && let Some(report) = &peer.heartbeat
            {
                let (cursor, fence) = if lease {
                    report.actual
                } else {
                    report.reported
                };
                let recent = if lease {
                    now - report.time <= cfg.lease_ms
                } else {
                    report.current_link && now - peer.last <= cfg.suspect_ms
                };
                let promoted = self.promoted.is_some_and(|(time, id, uid, slot)| {
                    lease
                        && at > self.cursor
                        && (id, uid) == (voter.id, report.uid)
                        && slot + cfg_lead(cfg) == at
                        && now - time <= cfg.lease_ms
                });
                count += usize::from(recent && (votes(cursor, fence) || promoted));
            }
        }
        (count, total)
    }

    /// a node forgets what one said that has no place any more
    pub(super) fn only(&mut self, has_place: impl Fn(NodeId) -> bool) {
        for (id, peer) in &mut self.peers {
            if !has_place(*id) {
                peer.heartbeat = None;
            }
        }
    }

    pub(super) fn base_of(&self, id: NodeId) -> Option<Slot> {
        let report = self.peers.get(&id)?.heartbeat.as_ref()?;
        Some(report.beat.base)
    }

    pub(super) fn word(
        &self,
        cfg: &CoreConfig,
        (now, tick): (u64, u64),
        id: NodeId,
    ) -> Option<changes::Word> {
        let peer = self.peers.get(&id)?;
        let report = peer.heartbeat.as_ref()?;
        let silent = now - peer.last;
        Some(changes::Word {
            heard: (
                report.current_link && silent + tick <= cfg.suspect_ms,
                report.current_link && silent <= cfg.suspect_ms + tick,
            ),
            votes: report.reported.1.is_some(),
            cursor: report.reported.0,
            applied: report.applied,
            uid: report.uid,
            beat: report.beat.clone(),
        })
    }

    /// whether it is certainly not in the view
    pub(super) fn is_silent(&self, cfg: &CoreConfig, (now, tick): (u64, u64), id: NodeId) -> bool {
        let last = self.peers.get(&id).map(|peer| peer.last.max(peer.hello));
        last.is_none_or(|last| now - last > cfg.suspect_ms + tick)
    }

    pub(super) fn said(&self, id: NodeId) -> Option<(u64, Slot)> {
        self.peers.get(&id)?.said
    }

    /// section 12, the limit of an arbiter: whether the arbiter of the newest ring said that its log is full, and whether a voter
    /// in the view said that, or that it heard so. certainly, or perhaps
    pub(super) fn full(
        &self,
        cfg: &CoreConfig,
        times: (u64, u64),
        table: &ConfigBase,
        certain: bool,
    ) -> (bool, bool) {
        let says = |id| {
            let word = self.word(cfg, times, id).filter(|w| w.is_heard(certain));
            word.map_or(Hold::None, |w| w.beat.hold)
        };
        let mut newest = changes::voters(table.newest());
        let Some(arbiter) = newest.find(|m| m.kind == Kind::Arbiter) else {
            return (false, false);
        };
        let itself = says(arbiter.id) == Hold::Arbiter;
        let old = table.pending.is_some().then_some(&table.current);
        let old = old.filter(|_| !certain).into_iter();
        let mut asked = old.chain([table.newest()]).flat_map(changes::voters);
        (itself, itself || asked.any(|m| says(m.id) == Hold::Seen))
    }

    /// what the node knows when it orders a change
    pub fn judge_order(
        &self,
        (cfg, table, base): (&CoreConfig, &ConfigBase, Slot),
        decided: &[ConfigState],
        (now, tick): (u64, u64),
        op: &Op,
        result: Result<(), ConfigRefusal>,
    ) -> &'static str {
        let word = |id| self.word(cfg, (now, tick), id);
        let own = (cfg.me, self.gives_votes().is_some(), self.cursor, base);
        let gone = |id| self.peers.contains_key(&id) && self.is_silent(cfg, (now, tick), id);
        changes::judge_order(
            (table, decided),
            own,
            word,
            |id| self.said(id),
            gone,
            op,
            result,
        )
    }

    pub fn check(&mut self, cfg: &CoreConfig, ledger: &Ledger, now: u64, out: &Output) {
        let promotion = ledger.history.as_ref();
        let promotion = promotion.and_then(|h| h.promotion(cfg.me, cfg.uid));
        // it judges the change at the slot of its cursor, or has a base file above it
        let promotion = promotion.filter(|(slot, _)| *slot <= self.cursor);
        if let Output::Persist(WalRecord::Joined { fence, .. }) = out
            && cfg.base.current.members.is_empty()
        {
            let (_, state) = promotion.expect("6.4: no promotion names this wal");
            // the state in a base file can be a later one. then all below the fence is decided in the file
            assert!(
                (state.start..=state.start.max(self.installed)).contains(fence),
                "6.4: node {} has the fence {fence}, and its promotion {} with a file at {}",
                cfg.me,
                state.start,
                self.installed
            );
        }
        if cfg.base.current.members.is_empty() && promotion.is_none() {
            let forbidden = match out {
                Output::Persist(
                    WalRecord::Accept { .. }
                    | WalRecord::Promise { .. }
                    | WalRecord::Joined { .. }
                    | WalRecord::NextOwnSlot(_)
                    | WalRecord::Reserved(_),
                )
                | Output::Proposed { .. }
                | Output::Chosen { .. } => true,
                Output::Send { msg, .. } => match msg {
                    Msg::Heartbeat(h) => h.votes != 0 || h.joined || h.skip.from < h.skip.to,
                    Msg::Propose { .. }
                    | Msg::Accepted { .. }
                    | Msg::Prepare { .. }
                    | Msg::Promise { .. }
                    | Msg::Accept { .. }
                    | Msg::AcceptedRange { .. }
                    | Msg::Decide { .. }
                    | Msg::Nack { .. }
                    | Msg::Join { .. } => true,
                    _ => false,
                },
                _ => false,
            };
            assert!(
                !forbidden,
                "learner {} sent or held a vote, claim or proposal: {out:?}",
                cfg.me
            );
        }
        assert!(
            !is_of_a_master(cfg.me, out) || !is_arbiter(cfg, ledger),
            "arbiter {}: {out:?}",
            cfg.me
        );
        let end = self.cursor.saturating_add(cfg_lead(cfg));
        let from = self.cursor;
        if let Output::Persist(rec) = out {
            self.learn(rec, ledger);
        }
        let votes = matches!(
            out,
            Output::Persist(
                WalRecord::Accept { .. }
                    | WalRecord::Promise { .. }
                    | WalRecord::NextOwnSlot(_)
                    | WalRecord::Reserved(_)
            )
        );
        assert!(
            !votes || self.gives_votes().is_some(),
            "A12: node {} votes before its birth: {out:?}",
            cfg.me
        );
        match out {
            Output::Deliver { slot, value, .. } => {
                self.cursor = slot + 1;
                self.told_of = self.told_of.split_off(&self.cursor);
                if let Value::Config(ConfigChange {
                    op: Op::Promote { id, uid },
                    ..
                }) = value
                    && let Some((at, _)) =
                        ledger.history.as_ref().and_then(|h| h.promotion(*id, *uid))
                    && at == *slot
                {
                    self.promoted = Some((now, *id, *uid, *slot));
                }
            }
            Output::Persist(WalRecord::Base { base, .. }) => {
                if *base > self.cursor {
                    (self.cursor, self.installed) = (*base, *base);
                }
            }
            Output::Persist(WalRecord::Joined { fence, .. }) => self.fence = Some(*fence),
            Output::Persist(WalRecord::Born) => self.born = true,
            Output::Persist(WalRecord::Reserved(to)) => {
                assert!(*to <= end, "O11: Reserved({to}) exceeds {end}")
            }
            Output::Persist(WalRecord::Noops { from, to, owner }) => {
                // the half-open encoding can end between two slots of this owner
                if *to > end {
                    assert!(
                        ledger
                            .owner_slots(*owner, end.max(*from), *to)
                            .next()
                            .is_none(),
                        "O3: expanded slots of {owner} above window [{from},{to}) >= {end}"
                    );
                }
            }
            // the slot is taken here. the claim below it can deliver a change before the node tells it
            Output::Persist(WalRecord::Accept { ballot, values, .. })
                if *ballot == Ballot::implicit(cfg.me) =>
            {
                for (slot, value) in values {
                    assert!(
                        *slot < end,
                        "O3: proposed slot {slot} outside window ending at {end}"
                    );
                    assert!(
                        self.has_lease(cfg, ledger, now),
                        "O14: node {} admitted slot {slot} without a lease at {now}",
                        cfg.me
                    );
                    if let Value::Entry(entry) = value {
                        self.admitted.insert(*slot, entry.id);
                    }
                }
            }
            Output::Proposed { id, slot } => {
                assert_eq!(
                    self.admitted.remove(slot),
                    Some(*id),
                    "O14: node {} proposed slot {slot} without its admission",
                    cfg.me
                );
            }
            Output::Send {
                msg: Msg::Propose { slot, .. },
                ..
            } => {
                assert!(
                    *slot < end,
                    "O3: Propose {slot} outside window ending at {end}"
                );
            }
            Output::Send {
                msg:
                    Msg::Prepare {
                        owner,
                        from,
                        to,
                        ballot,
                        ..
                    },
                ..
            } => {
                assert!(*to <= end, "O3: Prepare [{from},{to}) above {end}");
                if self.prepares.insert(*ballot) {
                    assert!(
                        self.majority(cfg, ledger, now, *from, false),
                        "O15: first Prepare {ballot:?} from {} at {from} lacks an active majority",
                        cfg.me
                    );
                }
                if *owner != cfg.me
                    && let Some(f) = self.fence
                    && *to > f
                {
                    let open = (self.cursor.max(*from)..f)
                        .any(|s| ledger.owner(s) == *owner && !self.learned.contains(&s));
                    assert!(
                        !open,
                        "O15: abstaining Prepare [{from},{to}) crosses fence {f}"
                    );
                }
            }
            _ => {}
        }
        if self.asked.is_some()
            && let Some(history) = &ledger.history
            && changes::settles(&history.states, self.reported.0, from, self.cursor)
        {
            self.settled = self.asked.take();
        }
    }
}
