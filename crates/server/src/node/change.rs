//! what a change of the table means for the actor: the order of one, and the end of
//! the service of a node that leaves or was removed

use tokio::sync::{Semaphore, oneshot};
use valkeyraft_core::arbiter::Uncovered;
use valkeyraft_core::config::{ConfigState, MAX_ADDR_LEN, MAX_MEMBERS, Role, Void};
use valkeyraft_core::{ConfigRefusal, LeaveRefusal, NoTable};
use valkeyraft_proto::{ChangeId, ConfigChange, Kind, Op};

use super::*;
use crate::api::{ChangeEnd, Probe};
use crate::status::{Removal, Stand};
use crate::transport::probe;

/// how long an order waits for the answer of a node that was asked to leave
const ASKED: Duration = Duration::from_secs(10);

/// how long an order waits for the start of its state after the decision. beside a dead voter that takes seconds. a
/// node that was removed and is cut off never comes to it
const STARTS: Duration = Duration::from_secs(30);

/// how long an order whose state is in effect waits for the word of an arbiter about it, and for the logs that a
/// promotion rests on
const HEARS: Duration = Duration::from_secs(10);

/// how many ids an `Add` may leave out. no id below that of an added node is ever used again, so one wrong number
/// could use up all that there are
const ID_GAP: NodeId = 1_000;

/// a change that somebody ordered here. it goes on when the wait for its end is over
pub(super) struct Order {
    pub(super) id: ChangeId,
    /// the removal of this node itself
    own_leave: bool,
    /// the learner that it gives a vote
    promotes: Option<NodeId>,
    /// the node that was asked to leave, and when
    asked: Option<(NodeId, Instant)>,
    /// the state that it made, which begins at this slot, and when it was decided
    made: Option<(u32, Slot, Instant)>,
    /// since when that state is in effect here
    in_effect: Option<Instant>,
    /// see `ChangeEnd::Done`
    unheard: Vec<NodeId>,
    reply: oneshot::Sender<ChangeEnd>,
}

impl Order {
    fn ends(self, end: ChangeEnd) {
        // nobody has to wait for it
        let _ = self.reply.send(end);
    }
}

/// one question of RING ADD at a time on a node: it dials wherever its caller says
pub(super) fn one_probe() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(1))
}

/// why the newest table takes no such change, with the word for the count. its slot would say
/// so too, but without the reason and too late: what is in the log has used up an id
fn unfit(
    table: &ConfigState,
    pending: Option<&ConfigState>,
    op: &Op,
) -> Option<(&'static str, String)> {
    if let Some(ConfigState { start, .. }) = pending {
        let why = format!("a configuration change is in progress until slot {start}");
        return Some(("pending", why));
    }
    let mut members = table.members.iter();
    if let Op::Add {
        kind: Kind::Arbiter,
        ..
    } = op
        && let Some(there) = members.find(|m| m.kind == Kind::Arbiter)
    {
        let why = format!(
            "arbiter {} is there already, and a cluster has one",
            there.id
        );
        return Some(("arbiter", why));
    }
    let unknown = |id: NodeId| table.members.iter().all(|m| m.id != id);
    let (word, why) = match op {
        Op::Add { id, .. } if *id < table.next_id => {
            let free = table.next_id;
            let why = format!("node id {id} was used before, use {free} or higher");
            ("id", why)
        }
        Op::Add { id, .. } if *id > table.next_id.saturating_add(ID_GAP) => {
            let last = table.next_id.saturating_add(ID_GAP);
            let why = format!("the id must be from {} to {last}", table.next_id);
            ("id", why)
        }
        Op::Add { .. } if table.members.len() >= MAX_MEMBERS => {
            ("limit", format!("limit: {MAX_MEMBERS} members"))
        }
        Op::Remove { id } | Op::SetAddr { id, .. } if unknown(*id) => {
            ("not_member", format!("{id} is not a member"))
        }
        Op::Remove { id } if table.owners().map(|m| m.id).eq([*id]) => {
            ("last_member", format!("{id} is the last data member"))
        }
        Op::Add { addr, .. } | Op::SetAddr { addr, .. } if addr.len() > MAX_ADDR_LEN => {
            ("address", "address too long".into())
        }
        // the core knows how far a learner is, and counts the majority of the new ring
        _ => return None,
    };
    Some((word, why))
}

/// what the word of a probe says about the address of a node that is to be of this kind
fn found(word: &'static str, kind: Kind, addr: &str) -> ChangeEnd {
    let what = match (word, kind) {
        (probe::NOBODY | probe::TLS, _) => {
            return ChangeEnd::Wrong("unreachable", format!("cannot reach {addr}"));
        }
        ("role", Kind::Data) => {
            let why = format!(
                "{addr} answers, but its file has role = \"arbiter\": repeat the command with ARBITER, or correct the file"
            );
            return ChangeEnd::Wrong("not_candidate", why);
        }
        // the question for an arbiter has no users, so a node with data that has some says this
        ("role" | "initial_users", Kind::Arbiter) => {
            let why = format!("{addr} answers, but its file does not have role = \"arbiter\"");
            return ChangeEnd::Wrong("not_candidate", why);
        }
        ("wrong_target", _) => "a node with another id".into(),
        ("cluster", _) => "a node of another cluster".into(),
        ("protocol", _) => "a node with another peer protocol".into(),
        ("profile" | "level" | "initial_users", _) => {
            format!("a node that does not fit: {word}")
        }
        _ => format!("a node that is not new here, or is of another cluster: {word}"),
    };
    let why = format!("{addr} answers as {what}. Check the address and the node there first");
    ChangeEnd::Wrong("not_candidate", why)
}

impl Node {
    /// a node serves clients only while the table at its own cursor names it a data voter. the newest table can
    /// name one whose ring begins later, and this node can have been ready before
    pub(super) fn stand(&self) -> Stand {
        let me = self.config.node_id;
        if self.core.role() == Role::Removed {
            Stand::Removed
        } else if self.leaving {
            Stand::Leaving
        } else {
            match self.core.table_wait() {
                Some(NoTable::Cut { .. }) => Stand::LogCut,
                Some(_) => Stand::NotAdded,
                None if matches!(self.core.table().0.role(me), Role::Member | Role::Arbiter) => {
                    Stand::Voter
                }
                None => Stand::Learner,
            }
        }
    }

    /// what `Op::Add` of an operator does before the order. nobody waits for it here
    pub(super) fn probe(&self, op: &Op) -> Result<Probe, ChangeEnd> {
        if let Some(end) = self.wrong(op) {
            return Err(end);
        }
        let Op::Add { id, addr, kind } = op.clone() else {
            unreachable!("only a new node is asked");
        };
        let Ok(turn) = self.probes.clone().try_acquire_owned() else {
            let why = "another RING ADD asks its address now, repeat the command";
            return Err(ChangeEnd::Wrong("pending", why.into()));
        };
        let asked = self.transport.probe(id, kind, addr.clone());
        Ok(Box::pin(async move {
            let _turn = turn;
            let word = asked.await?;
            tracing::warn!(
                event = "probe",
                peer = id,
                reason = word,
                "no new node is there: it is not added"
            );
            Some(found(word, kind, &addr))
        }))
    }

    pub(super) fn change(&mut self, mut op: Op, reply: oneshot::Sender<ChangeEnd>) {
        if let Some(end) = self.wrong(&op) {
            let _ = reply.send(end);
            return;
        }
        let mut unheard = Vec::new();
        let mut promotes = None;
        if let Op::Promote { id, uid } = &mut op {
            promotes = Some(*id);
            // its vote belongs to the log that this node hears now. 0 is no log
            *uid = self.core.progress(*id).map_or(0, |there| there.uid);
            unheard = self.unheard();
        }
        self.sequence += 1;
        let id = ChangeId {
            origin: self.config.node_id,
            incarnation: self.incarnation,
            seq: self.sequence,
        };
        let (now, next) = self.core.table();
        let expects = next.unwrap_or(now).epoch;
        let own_leave = op
            == Op::Remove {
                id: self.config.node_id,
            };
        let now = self.hear();
        let ordered = self
            .core
            .propose_config(now, ConfigChange { id, expects, op });
        let outputs = self.core.drain();
        let asked = outputs.iter().find_map(|output| match output {
            Output::Send {
                to,
                msg: Msg::Leave { id: asked, .. },
                ..
            } if *asked == id => Some((*to, Instant::now())),
            _ => None,
        });
        if ordered.is_ok() && !unheard.is_empty() {
            tracing::warn!(
                event = "change",
                ?unheard,
                "a learner gets its vote beside voters that are not heard"
            );
        }
        let order = Order {
            id,
            own_leave,
            promotes,
            asked,
            made: None,
            in_effect: None,
            unheard,
            reply,
        };
        match ordered {
            Ok(()) => self.orders.push(order),
            Err(ConfigRefusal::NoMajority(few)) => {
                order.ends(match (self.core.removal_that_passes(), self.unaware()) {
                    (Some(other), _) => ChangeEnd::OtherFirst(few, other),
                    (None, Some(arbiter)) => ChangeEnd::Unaware(few, arbiter),
                    _ => ChangeEnd::Refused(ConfigRefusal::NoMajority(few)),
                });
            }
            Err(refusal) => order.ends(ChangeEnd::Refused(refusal)),
        }
        self.take_outputs(outputs);
    }

    /// the voting arbiter of the state at the cursor, and the epoch of its last word on the open link. none in place of
    /// the epoch: it is not heard
    fn arbiter_says(&self) -> Option<(NodeId, Option<u32>)> {
        let mut voters = self.core.table().0.voters();
        let id = voters.find(|voter| voter.kind == Kind::Arbiter)?.id;
        let heard = self
            .core
            .progress(id)
            .filter(|_| self.core.view().contains(&id));
        Some((id, heard.map(|there| there.epoch)))
    }

    /// an arbiter that is heard and has missed the change to the present ring: it cannot vote in it
    fn unaware(&self) -> Option<NodeId> {
        let (id, epoch) = self.arbiter_says()?;
        (epoch? < self.core.table().0.ring).then_some(id)
    }

    fn unheard(&self) -> Vec<NodeId> {
        let voters = self.core.table().0.voters().map(|voter| voter.id);
        voters
            .filter(|voter| !self.core.view().contains(voter))
            .collect()
    }

    /// why this node orders no such change. the core judges by its view behind this
    fn wrong(&self, op: &Op) -> Option<ChangeEnd> {
        if let Some(answer) = self.admission() {
            return Some(ChangeEnd::Closed(answer));
        }
        // a change of the rights of the caller can be behind the cursor here (B6)
        if !self.sign_in.ready {
            return Some(ChangeEnd::Closed(Bytes::from_static(LOADING)));
        }
        let (table, next) = self.core.table();
        let (word, why) = if let Some(unfit) = unfit(table, next, op) {
            unfit
        } else {
            let (Op::Add { addr, .. } | Op::SetAddr { addr, .. }) = op else {
                return None;
            };
            ("address", self.config.wrong_address(addr)?)
        };
        Some(ChangeEnd::Wrong(word, why))
    }

    fn end_order(&mut self, which: impl Fn(&Order) -> bool, end: ChangeEnd) {
        if let Some(at) = self.orders.iter().position(which) {
            self.orders.swap_remove(at).ends(end);
        }
    }

    pub(super) fn decided(&mut self, id: ChangeId, verdict: &Result<ConfigState, Void>) {
        match verdict {
            Ok(state) => {
                tracing::info!(
                    event = "change",
                    epoch = state.epoch,
                    start = state.start,
                    origin = id.origin,
                    "the table of members changes"
                );
                if let Some(order) = self.orders.iter_mut().find(|order| order.id == id) {
                    order.made = Some((state.epoch, state.start, Instant::now()));
                    order.asked = None;
                }
            }
            Err(void) => self.end_order(|order| order.id == id, ChangeEnd::Void(*void)),
        }
    }

    /// only the node that was asked can say that it does not leave
    pub(super) fn does_not_leave(&mut self, peer: NodeId, id: ChangeId, reason: LeaveRefusal) {
        let asked =
            |order: &Order| order.id == id && order.asked.is_some_and(|(asked, _)| asked == peer);
        self.end_order(asked, ChangeEnd::CannotLeave(reason));
    }

    /// this node goes on. a removal of it that was decided has its verdict before this
    pub(super) fn leave_ended(&mut self) {
        self.leaving = false;
        let open = |order: &Order| order.own_leave && order.made.is_none();
        let lost = ChangeEnd::Refused(ConfigRefusal::Leave(LeaveRefusal::NoQuorum));
        self.end_order(open, lost);
    }

    #[cfg(test)]
    pub(super) fn has_waited_too_long(&mut self) {
        for (_, at) in self
            .orders
            .iter_mut()
            .filter_map(|order| order.asked.as_mut())
        {
            *at -= ASKED;
        }
    }

    /// after each batch: the orders whose state is in effect here, and those that have waited too long
    pub(super) fn end_orders(&mut self) {
        self.end_ripe(false);
    }

    /// `last`: this node learns nothing more of any change
    fn end_ripe(&mut self, last: bool) {
        for mut order in std::mem::take(&mut self.orders) {
            if order.reply.is_closed() {
                continue;
            }
            match self.end_of(&mut order, last) {
                Some(end) => order.ends(end),
                None => self.orders.push(order),
            }
        }
    }

    /// none: it waits on
    fn end_of(&self, order: &mut Order, last: bool) -> Option<ChangeEnd> {
        let unknown = |ends: bool| ends.then_some(ChangeEnd::Unknown);
        let Some((epoch, start, decided)) = order.made else {
            let silent = order.asked.is_some_and(|(_, at)| at.elapsed() >= ASKED);
            return silent.then_some(ChangeEnd::NoAnswer).or(unknown(last));
        };
        if self.core.cursor() < start {
            return unknown(last || decided.elapsed() >= STARTS);
        }
        let since = *order.in_effect.get_or_insert_with(Instant::now);
        // a node that has left hears nothing more of the others
        let last = last || order.own_leave || since.elapsed() >= HEARS;
        let (mut lags, mut uncovered) = (None, None);
        if let Some((arbiter, says)) = self.arbiter_says() {
            let covered = order
                .promotes
                .map_or(Ok(()), |id| self.core.promote_covered(id));
            if let Err(missing) = covered {
                return last.then_some(ChangeEnd::NotCovered(start, missing));
            }
            // a voter that another warning calls away is not named twice
            let told = |id| id == arbiter && says.is_none() || order.unheard.contains(&id);
            uncovered = self
                .core
                .uncovered()
                .filter(|(id, why)| *why != Uncovered::NotHeard || !told(*id));
            if says.is_none_or(|says| says < epoch) {
                lags = Some((arbiter, says.is_some()));
            }
            // nobody waits for one that is away
            let waits = lags.is_some_and(|(_, heard)| heard)
                || uncovered.is_some_and(|(_, why)| why != Uncovered::NotHeard);
            if waits && !last {
                return None;
            }
        }
        Some(ChangeEnd::Done {
            epoch,
            start,
            unheard: std::mem::take(&mut order.unheard),
            arbiter: lags,
            uncovered,
        })
    }

    /// this node cannot learn the end of a change that is not decided here
    pub(super) fn give_up_orders(&mut self) {
        let open = |order: &mut Order| order.made.is_none();
        for order in self.orders.extract_if(.., open) {
            order.ends(ChangeEnd::Unknown);
        }
    }

    /// without a quorum, or behind the end of the log, this node does not see whether a change takes effect. one that is
    /// in effect gets the answer that is true now
    pub(super) fn end_all_orders(&mut self) {
        self.end_ripe(true);
    }

    /// the end of the service, once: this node knows that it is no member any more. it stays an acceptor for the slots
    /// of its last ring
    pub(super) fn is_removed(&mut self) {
        if self.removed || self.core.role() != Role::Removed {
            return;
        }
        self.removed = true;
        tracing::warn!(
            event = "removed",
            "this node was removed from the cluster and serves nobody any more"
        );
        self.answer_waiters(false, false);
        // each of the others can have its slot below the end of the ring
        self.lose_writes(None);
        self.give_up_orders();
        self.lose_sign_in("removed from the cluster");
        // its peers still need the votes of the links that are open
        self.quorum_held = false;
        if self.status.ended.get().is_none() {
            self.acl.serves_no_more(REMOVED);
        }
        self.blocking.wake_all();
    }

    /// what the operator of a removed node waits for: the end of its last writes, and the time to stop it
    pub(super) fn tell_removal(&mut self) {
        if !self.removed {
            return;
        }
        let me = self.config.node_id;
        let (now, next) = self.core.table();
        // a refusal of a peer told it, and then the log tells nothing more
        let by_log = next.unwrap_or(now).role(me) == Role::Removed;
        let ended = (now.role(me) == Role::Removed).then_some(now.start);
        if (ended.is_some() || !by_log) && !std::mem::replace(&mut self.counted, true) {
            let (lost, open) = self.own.stranded();
            tracing::error!(
                event = "removed",
                lost,
                open,
                "removed from the cluster: {lost} acknowledged async writes are lost, the end of {open} is unknown"
            );
            let _ = self.status.removal.set(Removal { lost, open });
            // of the others the cursor here never comes to the start
            self.end_all_orders();
        }
        let mut retiring = self.core.retiring().into_iter();
        let needed = retiring.any(|(id, closed)| id == me && !closed);
        if let Some(end) = ended.filter(|_| !needed)
            && !self.status.safe_to_stop.swap(true, Ordering::AcqRel)
        {
            tracing::warn!(
                event = "removed",
                "removed from the cluster at slot {end}: safe to stop"
            );
            self.transport.stop();
            for peer in std::mem::take(&mut self.links).into_keys() {
                self.core.on_link_down(peer);
            }
        }
    }
}

#[cfg(test)]
mod tests;
