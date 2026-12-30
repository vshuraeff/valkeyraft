//! a node that stands still: the server waits for its disk in the task that runs the core. the turn that
//! waits has been computed and leaves at its end, and what comes in the meantime waits with the time when
//! it came

use super::*;

/// a message and the state of its sender when it was sent, with the time when it came and the sender
pub type Waiting = (u64, NodeId, Msg, Option<(Slot, Option<Slot>)>);

pub struct Stall {
    since: u64,
    pub until: u64,
    /// how long the next one takes, which follows without a pause: its turn takes all that waits now. 0: none
    next: u64,
    waiting: Vec<Waiting>,
}

/// what truly came to a node, whenever its core was told
#[derive(Default)]
pub struct Arrivals {
    /// start of the running core
    born: BTreeMap<NodeId, u64>,
    /// the last message and the last heartbeat of (to, from)
    message: BTreeMap<(NodeId, NodeId), u64>,
    heartbeat: BTreeMap<(NodeId, NodeId), u64>,
    /// (to, from) whose `Leaving` the core has taken on the present link: nothing that comes on it counts
    left: BTreeSet<(NodeId, NodeId)>,
}

impl Arrivals {
    pub fn born(&mut self, i: NodeId, now: u64) {
        self.born.insert(i, now);
        self.message.retain(|(to, _), _| *to != i);
        self.heartbeat.retain(|(to, _), _| *to != i);
        self.left.retain(|(to, _)| *to != i);
    }

    /// how long the core runs
    pub fn age(&self, i: NodeId, now: u64) -> u64 {
        now - self.born.get(&i).copied().unwrap_or(0)
    }

    pub fn opened(&mut self, a: NodeId, b: NodeId) {
        self.left.remove(&(a, b));
        self.left.remove(&(b, a));
    }

    pub fn gone(&self, to: NodeId, from: NodeId) -> bool {
        self.left.contains(&(to, from))
    }

    fn left(&mut self, to: NodeId, from: NodeId) {
        self.message.remove(&(to, from));
        self.heartbeat.remove(&(to, from));
        self.left.insert((to, from));
    }

    /// a hello of a node without a log counts as a message of it (a12)
    pub fn said_hello(&mut self, now: u64, from: NodeId, to: NodeId) {
        self.message.insert((to, from), now);
    }

    pub fn came(&mut self, now: u64, from: NodeId, to: NodeId, msg: &Msg) {
        if self.gone(to, from) {
            return;
        }
        self.message.insert((to, from), now);
        if matches!(msg, Msg::Heartbeat(_)) {
            self.heartbeat.insert((to, from), now);
        }
    }
}

/// the newest epoch in the table of a core, its participants, and those that only an answer to `BaseReq` names
type Links = (u32, BTreeMap<NodeId, String>, BTreeSet<NodeId>);

fn links(core: &Core) -> Links {
    let (now, pending) = core.table();
    let newest = pending.unwrap_or(now);
    let members = now.members.iter().chain(&newest.members).map(|m| m.id);
    let retiring = core.retiring();
    let own: BTreeSet<NodeId> = members.chain(retiring.iter().map(|(id, _)| *id)).collect();
    let all = BTreeMap::from_iter(core.participants());
    let reported = all.keys().filter(|id| !own.contains(id)).copied().collect();
    (newest.epoch, all, reported)
}

/// whether an answer that nobody waited for changed what a report gives: a link, or an address. the same call can
/// close a ring, and it can deliver a state, which ends the report
fn took(before: &Links, after: &Links) -> bool {
    let moved = |(id, addr): (&NodeId, &String)| after.1.get(id).is_some_and(|new| new != addr);
    before.0 == after.0 && (before.2 != after.2 || before.1.iter().any(moved))
}

impl Sim {
    pub fn stands(&self, i: NodeId) -> bool {
        self.nodes[i as usize].stall.is_some()
    }

    /// node i stands still for `ms` from now, or from the end of the present time on
    pub fn stand(&mut self, i: NodeId, ms: u64) {
        let now = self.now;
        let node = &mut self.nodes[i as usize];
        if let Some(stall) = &mut node.stall {
            stall.next = ms;
        } else if let Some(core) = &mut node.core {
            core.tick(now);
            node.stall = Some(Stall {
                since: now,
                until: now + ms,
                next: 0,
                waiting: Vec::new(),
            });
            self.stalls += 1;
            self.check_heard(i);
            self.drain(i);
        }
    }

    /// keeps a message for a node that stands still
    pub fn wait_for(&mut self, to: NodeId, message: Waiting) {
        if let Some(stall) = &mut self.nodes[to as usize].stall {
            stall.waiting.push(message);
        }
    }

    /// the core of node `to` gets a message, and the oracles know when it came
    pub fn take_message(&mut self, to: NodeId, (came, from, msg, actual): Waiting) {
        let sender = self.cfgs[from as usize].me;
        let gone = self.arrivals.gone(to, from);
        if !gone && self.is_up(to) && matches!(msg, Msg::Base(_)) {
            // the open question can still be among the outputs
            self.drain(to);
        }
        let jump = match &msg {
            Msg::Base(base) if !gone && self.is_up(to) => self.has_to_jump(to, sender, base),
            _ => None,
        };
        let node = &mut self.nodes[to as usize];
        if let Some(core) = &mut node.core {
            if gone {
                // the core has to drop it, and the oracles know nothing of it
                core.on_message_at(self.now, came, sender, msg);
                return;
            }
            if msg == Msg::Leaving {
                self.arrivals.left(to, from);
            }
            if let Msg::LeaveRefused { id, reason } = &msg
                && let Some(history) = &mut self.ledger.history
            {
                history.refusals.push((sender, to, *id, *reason));
            }
            let mut late = false;
            if let Msg::Base(base) = &msg {
                late = node
                    .monitor
                    .asked
                    .take_if(|asked| *asked == sender)
                    .is_none();
                node.monitor.settled.take_if(|asked| *asked == sender);
                if !late {
                    // a node that is behind can answer after one that is not
                    let older = base.now.newest().epoch < node.monitor.reported.0;
                    if older && membership::is_arbiter(&self.cfgs[to as usize], &self.ledger) {
                        *self.seen.entry(OLDER_ANSWER).or_default() += 1;
                    }
                    node.answer = Some((**base).clone());
                    node.monitor.told_members(&base.now);
                }
            }
            if core.table_wait().is_none() {
                node.monitor.received(came, sender, &msg, actual);
            }
            // by the table of now: this message can bring the core to a later one
            self.note_closed(to);
            let node = &mut self.nodes[to as usize];
            let core = node.core.as_mut().expect("node up");
            let before = late.then(|| (links(core), core.base()));
            if let (Msg::Heartbeat(beat), Some(_)) = (&msg, &node.start) {
                node.beats.push((sender, beat.clone()));
            }
            core.on_message_at(self.now, came, sender, msg);
            assert!(
                jump.is_none_or(|base| core.base() == base),
                "arbiter {to} has all that it needs to jump to {jump:?}, and stays"
            );
            // a word of a node without a place counts for nothing, also when it gets one later
            let named = core.participants().iter().any(|(id, _)| *id == sender);
            let has_place = named || core.progress(sender).is_some();
            node.monitor.only(|id| id != sender || has_place);
            assert!(
                before.is_none_or(|(before, base)| {
                    !took(&before, &links(core)) && core.base() == base
                }),
                "5.3: {to} takes an answer of {sender} that it does not wait for"
            );
            self.note_closed(to);
        }
    }

    /// a link is lost with what it has brought, and with what the turn that waits had for it: the new link
    /// can lead to another life of the peer
    pub fn forget_waiting(&mut self, i: NodeId, peer: NodeId) {
        let id = self.cfgs[peer as usize].me;
        let node = &mut self.nodes[i as usize];
        if let Some(stall) = &mut node.stall {
            stall.waiting.retain(|(_, sender, ..)| *sender != peer);
            node.held
                .retain(|out| !matches!(out, Output::Send { to, .. } if *to == id));
        }
    }

    /// the next turn of a node whose stall has ended, up to where its outputs leave or wait for a sync again
    pub fn wake(&mut self, i: NodeId) {
        match self.next_turn(i) {
            None => {}
            Some(0) => self.process(i),
            Some(ms) => self.stand(i, ms),
        }
    }

    /// the end of a stall: its turn leaves, and then one turn takes all that waited, as the server's does.
    /// the tick comes first. the outputs of the new turn have not left yet, and the caller says when they do.
    /// gives the time that was asked for it, and nothing while the node stands
    pub fn next_turn(&mut self, i: NodeId) -> Option<u64> {
        let now = self.now;
        let stall = (self.nodes[i as usize].stall).take_if(|s| s.until <= now)?;
        self.nodes[i as usize].old_turn = Some(stall.since);
        self.process(i);
        let node = &mut self.nodes[i as usize];
        node.old_turn = None;
        // its turn can end in an armed crash
        let core = node.core.as_mut()?;
        for (came, from, ..) in &stall.waiting {
            let sender = self.cfgs[*from as usize].me;
            node.monitor.heard(*came, sender);
            core.heard(sender, *came);
        }
        core.tick(now);
        self.check_heard(i);
        self.drain(i);
        for message in stall.waiting {
            self.take_message(i, message);
            self.check_heard(i);
            // the oracles judge the outputs of a call by what the core had heard then
            self.drain(i);
        }
        Some(stall.next)
    }

    pub fn end_stall(&mut self, i: NodeId) {
        if let Some(stall) = &mut self.nodes[i as usize].stall {
            (stall.until, stall.next) = (self.now, 0);
            self.wake(i);
        }
    }

    /// r6, r7 by what truly came: nobody is in the view that was silent for suspect_ms, and no lease rests on
    /// a heartbeat older than lease_ms, however long it waited. o15 counts the same peers for a new ballot.
    /// for the time of the last call of the core, so only right after a call that brings the present one
    pub fn check_heard(&self, i: NodeId) {
        let (cfg, core, now) = (&self.cfgs[i as usize], self.core(i), self.now);
        let silent = |at: Option<&u64>, ms: u64| at.is_none_or(|at| now - at > ms);
        for (_, p) in self.arrivals.left.range((i, 0)..=(i, NodeId::MAX)) {
            let id = self.cfgs[*p as usize].me;
            assert!(
                !core.view().contains(&id),
                "R6: node {i} keeps {p}, which left"
            );
        }
        let born = self.arrivals.born.get(&i).copied().unwrap_or(0);
        // the core counts from its first call, which comes with a tick
        if now > born + cfg.suspect_ms + self.tick_every {
            for &p in core.view() {
                let p = self.index(p) as NodeId;
                let at = self.arrivals.message.get(&(i, p));
                assert!(
                    p == i || !silent(at, cfg.suspect_ms),
                    "R6: node {i} keeps {p} in its view at {now}, last heard at {at:?}"
                );
            }
        }
        if core.has_quorum(now) {
            // a learner is an endpoint, and its heartbeat gives nothing to a lease
            let voters: Vec<_> = match &self.ledger.history {
                Some(h) => {
                    let members = h.at(core.cursor()).members.iter();
                    let voting = members.filter(|m| m.voting);
                    voting.map(|m| self.index(m.id) as NodeId).collect()
                }
                None => (0..self.n() as NodeId).collect(),
            };
            let beats = voters.iter().filter(|&&p| {
                let at = self.arrivals.heartbeat.get(&(i, p));
                p != i && !silent(at, cfg.lease_ms)
            });
            assert!(
                beats.count() >= voters.len() / 2,
                "R7: node {i} has a lease at {now} without the heartbeats for it"
            );
        }
    }
}
