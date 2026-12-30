//! the planned stop of a node: what it does on SIGTERM and SIGINT, in which order, and how
//! long each step may take.
//!
//! `next` alone decides the course. the node, the store and the client side read the state here and report
//! what they have ended; none of them waits for another one. a thread of its own hears the signals, keeps
//! the time and ends the process, so a disk or a backend that hangs holds nothing up. each state may be the
//! last one: the end of the process in it is a crash as the contract knows it

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{
    AtomicBool, AtomicUsize,
    Ordering::{Acquire, Release},
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::json;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;
use tokio::time::{Instant, sleep};
use valkeyraft_core::{Ballot, Output, WalRecord};
use valkeyraft_proto::{EntryId, NodeId, Slot, Value};

use crate::api::End;
use crate::config::Config;
use crate::status::Status;
use crate::{Exit, Outcome};

/// a stop that ended without what it owes. README and docs/decisions.md name the exit codes
pub(crate) const FORCED: u8 = 3;
/// how often the thread looks at the facts
const LOOK: Duration = Duration::from_millis(5);
/// how long the end waits for the last line when the time of the stop is over
const LAST_LINE: Duration = Duration::from_millis(200);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum State {
    /// the log is being read: nobody knows yet whether an own slot of an earlier life is open in it
    Opening,
    /// S0
    Serving,
    /// S1: /readyz says it, and everything is served
    Announced,
    /// S2: the clients leave
    Closing,
    /// S3: nothing new is proposed, and what is proposed gets decided
    Settling,
    /// S4: the links are written out and closed
    Leaving,
    /// S5: the store ends its batch
    StoreStop,
    /// S6
    LogClose,
    /// S7
    Exit,
}

impl State {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Opening => "opening",
            Self::Serving => "serving",
            Self::Announced => "announced",
            Self::Closing => "closing",
            Self::Settling => "settling",
            Self::Leaving => "leaving",
            Self::StoreStop => "store_stop",
            Self::LogClose => "log_close",
            Self::Exit => "exit",
        }
    }
}

struct Limits {
    delay: Duration,
    timeout: Duration,
}

impl Limits {
    /// the longest that a state lasts: S1 from the signal on, and each later one from the start of S2 on,
    /// so none can use the time of a later one. config.rs keeps the timeout high enough for this order
    fn of(&self, state: State) -> Duration {
        match state {
            State::Opening | State::Serving | State::Exit => Duration::MAX,
            State::Announced => self.delay,
            State::Closing => self.timeout / 4,
            State::Settling => self.timeout * 3 / 4,
            State::Leaving => self.timeout * 3 / 4 + Duration::from_millis(200),
            State::StoreStop => self.timeout - Duration::from_millis(500),
            State::LogClose => self.timeout,
        }
    }
}

/// what the node knows of its own proposals
#[derive(Clone, Debug, Default, PartialEq)]
struct Proposals {
    /// it looked in S3, so nothing can come after these
    seen: bool,
    /// a slot that is not decided, or that was decided as something else while its entry waits for another
    open: Vec<Slot>,
    /// entries that never had a slot. no client was told that such a write is done
    waiting: usize,
    /// writes with a +OK that got no slot, or whose slot a base file passed. to wait does not help them
    lost: u64,
}

struct Facts {
    /// /readyz would be 200 without the stop
    ready: bool,
    clients_gone: bool,
    own: Proposals,
    links_closed: bool,
    store_ended: bool,
    /// a batch can have left the marker of the backend pending
    marker_in_doubt: bool,
    log_closed: bool,
}

/// the state after `state`, and whether its end forces the stop; none: it goes on. `spent` is the time
/// that `Limits::of` limits
fn next(state: State, spent: Duration, facts: &Facts, limits: &Limits) -> Option<(State, bool)> {
    let own = &facts.own;
    let (following, done, forces) = match state {
        State::Opening | State::Serving | State::Exit => return None,
        // nobody sends clients to a node that is not ready
        State::Announced => (State::Closing, !facts.ready, false),
        State::Closing => (State::Settling, facts.clients_gone, false),
        State::Settling => (
            State::Leaving,
            own.seen && own.open.is_empty() && own.waiting == 0,
            !own.seen || !own.open.is_empty(),
        ),
        State::Leaving => (State::StoreStop, facts.links_closed, false),
        State::StoreStop => (State::LogClose, facts.store_ended, true),
        State::LogClose => (State::Exit, facts.log_closed, true),
    };
    // what no wait can mend
    let owes = match state {
        State::Settling => own.lost != 0,
        // the store looked at the marker before it ended, or had no time to: the next start rebuilds
        State::StoreStop => facts.marker_in_doubt,
        _ => false,
    };
    (done || spent >= limits.of(state)).then_some((following, !done && forces || owes))
}

/// the own proposals that are not decided here. it counts slots and not clients: the client of an async
/// write has its +OK and may be gone, while this node alone knows the write (decisions A7)
pub(crate) struct Own {
    me: NodeId,
    /// of this life, with the last slot of each. an entry whose slot was decided as something else stays
    /// here, because it gets another slot
    entries: BTreeMap<EntryId, Option<Slot>>,
    /// slots that recovery found accepted in the log. nobody proposes their entries again
    earlier: BTreeSet<Slot>,
    /// those of `entries` whose client has its +OK
    acknowledged: BTreeSet<EntryId>,
    /// how many of them the removal of this node left without a slot
    lost: u64,
}

impl Own {
    pub(crate) fn recovered(me: NodeId, records: &[WalRecord]) -> Self {
        let mut own = Self {
            me,
            entries: BTreeMap::new(),
            earlier: BTreeSet::new(),
            acknowledged: BTreeSet::new(),
            lost: 0,
        };
        for record in records {
            if let WalRecord::Accept { ballot, values, .. } = record
                && *ballot == Ballot::implicit(me)
            {
                let proposed = values.iter().filter(|(_, value)| *value != Value::Noop);
                own.earlier.extend(proposed.map(|(slot, _)| slot));
            } else {
                own.records(record);
            }
        }
        own
    }

    /// everything below `cursor` is decided, also what recovery concluded without a record
    pub(crate) fn decided_below(&mut self, cursor: Slot) {
        self.earlier = self.earlier.split_off(&cursor);
    }

    /// an install passed the slots below this one, and the core says nothing more of them. how many own writes
    /// that were not decided here it passed
    pub(crate) fn passed(&mut self, below: Slot) -> usize {
        let open = |own: &Self| own.entries.len() + own.earlier.len();
        let before = open(self);
        self.decided_below(below);
        (self.entries).retain(|_, slot| slot.is_none_or(|slot| slot >= below));
        before - open(self)
    }

    pub(crate) fn proposes(&mut self, id: EntryId) {
        self.entries.insert(id, None);
    }

    /// each output of the core, in its order
    pub(crate) fn sees(&mut self, output: &Output) {
        match output {
            Output::Proposed { id, slot } => {
                self.entries.insert(*id, Some(*slot));
            }
            Output::Chosen { id, .. } | Output::ProposeRejected { id, .. } => {
                self.entries.remove(id);
                let had = self.acknowledged.remove(id);
                self.lost += u64::from(had && matches!(output, Output::ProposeRejected { .. }));
            }
            Output::Persist(record) => self.records(record),
            _ => {}
        }
    }

    pub(crate) fn acknowledges(&mut self, id: EntryId) {
        if self.entries.contains_key(&id) {
            self.acknowledged.insert(id);
        }
    }

    /// of the writes with a +OK: how many are in no log for sure, and how many can be in one
    pub(crate) fn stranded(&self) -> (u64, u64) {
        (self.lost, self.acknowledged.len() as u64)
    }

    fn records(&mut self, record: &WalRecord) {
        if self.earlier.is_empty() {
            return;
        }
        match record {
            WalRecord::Decided { values } => {
                for (slot, _) in values {
                    self.earlier.remove(slot);
                }
            }
            WalRecord::Noops { owner, from, to } if *owner == self.me => {
                self.earlier.retain(|slot| !(from..to).contains(&slot));
            }
            _ => {}
        }
    }

    fn proposals(&self) -> Proposals {
        let slots = self.entries.values().flatten().chain(&self.earlier);
        let passed = |id: &&EntryId| !self.entries.contains_key(id);
        Proposals {
            seen: false,
            open: slots
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            waiting: self.entries.values().filter(|slot| slot.is_none()).count(),
            lost: self.lost + self.acknowledged.iter().filter(passed).count() as u64,
        }
    }
}

/// a step of the store that a stop does not cut
pub(crate) type Step<'a> = tokio::sync::MutexGuard<'a, ()>;

/// the state of the stop and the facts that move it. one writer each: the thread of the drain has the state,
/// the client side `clients` to `clients_gone`, the actor `links_closed` and `log_closed`, the store the rest
pub(crate) struct Drain {
    state: watch::Sender<State>,
    own: Mutex<Proposals>,
    /// open connections
    pub(crate) clients: AtomicUsize,
    /// those that the node closed at the end of S2
    pub(crate) clients_cut: AtomicUsize,
    pub(crate) clients_gone: AtomicBool,
    pub(crate) links_closed: AtomicBool,
    pub(crate) log_closed: AtomicBool,
    /// held by the store during a step that a stop does not cut
    hand: tokio::sync::Mutex<()>,
    /// a batch of this life went to the backend, and it is not known that it left no `pending` there
    marker_in_doubt: AtomicBool,
    store_ended: AtomicBool,
}

impl Drain {
    pub(crate) fn new() -> Self {
        Self {
            state: watch::Sender::new(State::Opening),
            own: Mutex::default(),
            clients: AtomicUsize::default(),
            clients_cut: AtomicUsize::default(),
            clients_gone: AtomicBool::default(),
            links_closed: AtomicBool::default(),
            log_closed: AtomicBool::default(),
            hand: tokio::sync::Mutex::default(),
            marker_in_doubt: AtomicBool::default(),
            store_ended: AtomicBool::default(),
        }
    }

    /// a test in the place of the thread
    #[cfg(test)]
    pub(crate) fn set(&self, state: State) {
        self.state.send_replace(state);
    }

    pub(crate) fn state(&self) -> State {
        *self.state.borrow()
    }

    pub(crate) fn states(&self) -> watch::Receiver<State> {
        self.state.subscribe()
    }

    /// the log is read, and the slots that an earlier life left open are known
    pub(crate) fn serves(&self) {
        self.state.send_replace(State::Serving);
    }

    /// false while the log is being read
    fn announce(&self) -> bool {
        self.state.send_if_modified(|state| {
            let serves = *state == State::Serving;
            if serves {
                *state = State::Announced;
            }
            serves
        })
    }

    /// runs the work of the store until it ends, S5 comes or the actor has left. the last two drop the work
    /// at whatever it waits for, but for a `step` in hand, which ends first. they are looked at before the
    /// work, so nothing of it goes on beside them, and an await that the work gets later needs no rule
    pub(crate) async fn run_store(
        &self,
        actor_left: impl Future<Output = ()>,
        work: impl Future<Output = Result<()>>,
    ) -> Result<End> {
        let mut states = self.states();
        let over = async {
            let end = tokio::select! {
                biased;
                () = reached(&mut states, State::StoreStop) => End::Done,
                () = actor_left => End::NodeGone,
            };
            // in the order of asking: the work gets no other step before this
            (end, self.hand.lock().await)
        };
        tokio::select! {
            biased;
            (end, _hand) = over => Ok(end),
            // the actor and the reaper have dropped their ends of its queue
            ended = work => ended.map(|()| End::NodeGone),
        }
    }

    /// the store begins a batch or the flush of a backend: what a stop lets end. one at a time. from S5 on
    /// this never resolves, and `run_store` drops the store that waits here
    pub(crate) async fn step(&self) -> Step<'_> {
        let hand = self.hand.lock().await;
        if self.state() < State::StoreStop {
            return hand;
        }
        drop(hand);
        std::future::pending().await
    }

    /// the last reply that the step needs is verified, or its error is taken. from S5 on this never resolves
    /// either: nothing begins between the end of the step and the next look of `run_store`
    pub(crate) async fn step_ends<'a>(&'a self, step: impl Into<Option<Step<'a>>>) {
        drop(step.into());
        if self.state() >= State::StoreStop {
            std::future::pending().await
        }
    }

    pub(crate) fn batch_in_hand(&self) -> bool {
        self.hand.try_lock().is_err()
    }

    /// true before the first byte that can set the marker `pending`, false once the marker is verified
    pub(crate) fn marker_doubt(&self, in_doubt: bool) {
        self.marker_in_doubt.store(in_doubt, Release);
    }

    pub(crate) fn marker_in_doubt(&self) -> bool {
        self.marker_in_doubt.load(Acquire)
    }

    pub(crate) fn store_ends(&self) {
        self.store_ended.store(true, Release);
    }

    pub(crate) fn begun(&self) -> bool {
        self.state() > State::Serving
    }

    /// what is open at the end of a turn of the actor. from S3 on the actor refuses every proposal, so a
    /// turn that sees S3 here has seen the last one
    pub(crate) fn turn(&self, own: &Own) {
        let state = self.state();
        if state > State::Serving {
            let mut proposals = own.proposals();
            proposals.seen = state >= State::Settling;
            *self.own.lock().expect("no panic") = proposals;
        }
    }

    fn proposals(&self) -> Proposals {
        self.own.lock().expect("no panic").clone()
    }

    /// for /status
    pub(crate) fn json(&self) -> serde_json::Value {
        let state = self.state();
        if state <= State::Serving {
            return serde_json::Value::Null;
        }
        let own = self.proposals();
        json!({
            "state": state.word(),
            "clients": self.clients.load(Acquire),
            "open_slots": own.open,
            "lost_writes": own.lost,
        })
    }
}

/// resolves once the stop has come to `state`
pub(crate) async fn reached(states: &mut watch::Receiver<State>, state: State) {
    if states.wait_for(|now| *now >= state).await.is_err() {
        std::future::pending().await
    }
}

/// from here on a signal starts a stop. it comes before the log is opened
pub(crate) fn listen(
    config: &Config,
    status: Arc<Status>,
    outcome: &'static Outcome,
) -> Result<()> {
    let limits = Limits {
        delay: Duration::from_millis(config.drain_delay_ms),
        timeout: Duration::from_millis(config.drain_timeout_ms),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let signals = {
        let _context = runtime.enter();
        Signals {
            term: signal(SignalKind::terminate()).context("handle SIGTERM")?,
            int: signal(SignalKind::interrupt()).context("handle SIGINT")?,
        }
    };
    std::thread::Builder::new()
        .name("drain".into())
        .spawn(move || {
            let ends = || runtime.block_on(watch(signals, &status, &limits, outcome));
            let ends = || crate::ENDS_THE_NODE.sync_scope((), ends);
            crate::exit(match catch_unwind(AssertUnwindSafe(ends)) {
                Ok(second) => Exit::AtOnce(second),
                // nobody would hear a signal any more
                Err(_) => Exit::Planned {
                    last: None,
                    within: Duration::MAX,
                },
            })
        })
        .context("start the drain thread")?;
    Ok(())
}

struct Signals {
    term: Signal,
    int: Signal,
}

impl Signals {
    /// the exit code of a process that the signal ends. two that wait together come one after the other, and
    /// it is open which one is first
    async fn next(&mut self) -> u8 {
        tokio::select! {
            biased;
            Some(()) = self.term.recv() => 128 + 15,
            Some(()) = self.int.recv() => 128 + 2,
            else => std::future::pending().await,
        }
    }
}

/// the exit code with the last line, unless an own error has settled the end before. `state` is the first one
/// that forced the stop, or the last one
fn stopped(
    status: &Status,
    forced: Option<State>,
    own: &Proposals,
    marker_pending: bool,
    outcome: &Outcome,
) {
    let line = crate::log::line(|| {
        tracing::info!(
            event = "stopped",
            forced = forced.is_some(),
            state = forced.unwrap_or(State::Exit).word(),
            clients_cut = status.drain.clients_cut.load(Acquire),
            open_slots = ?own.open,
            lost_writes = own.lost,
            batch_in_hand = status.drain.batch_in_hand(),
            marker_pending,
            "the node has stopped"
        );
    });
    outcome.tells(if forced.is_some() { FORCED } else { 0 }, || line);
}

/// ends the process after the first signal, and returns the exit code of a second one, which ends it at once
async fn watch(mut signals: Signals, status: &Status, limits: &Limits, outcome: &Outcome) -> u8 {
    signals.next().await;
    let stop = async {
        let within = if status.drain.announce() {
            drive(status, limits, outcome).await
        } else {
            // nothing is acknowledged in this life. what an earlier one left open is not known yet
            stopped(
                status,
                Some(State::Opening),
                &Proposals::default(),
                false,
                outcome,
            );
            limits.timeout
        };
        let last = None;
        // on another thread, because this one hears a second signal also while the log is written out
        let end = move || crate::exit(Exit::Planned { last, within });
        let _ = tokio::task::spawn_blocking(end).await;
    };
    tokio::select! {
        biased;
        code = signals.next() => code,
        () = stop => unreachable!("the process has ended"),
    }
}

/// from S1 to S7; the time that is left for the log
async fn drive(status: &Status, limits: &Limits, outcome: &Outcome) -> Duration {
    let drain = &status.drain;
    let (mut state, mut since) = (State::Announced, Instant::now());
    let mut forced = None;
    let mut own = Proposals::default();
    let mut marker_pending = false;
    tracing::info!(event = "drain", state = state.word(), "the node stops");
    while state != State::Exit {
        let facts = Facts {
            ready: status.admits(),
            clients_gone: drain.clients_gone.load(Acquire),
            own: drain.proposals(),
            links_closed: drain.links_closed.load(Acquire),
            store_ended: drain.store_ended.load(Acquire),
            // read after `store_ended`: the store says what it saw of the marker before it says that it ended
            marker_in_doubt: drain.marker_in_doubt(),
            log_closed: drain.log_closed.load(Acquire),
        };
        let Some((following, forces)) = next(state, since.elapsed(), &facts, limits) else {
            sleep(LOOK).await;
            continue;
        };
        if forces {
            forced.get_or_insert(state);
        }
        match state {
            State::Announced => since = Instant::now(),
            State::Settling => own = facts.own,
            State::StoreStop => marker_pending = facts.marker_in_doubt,
            _ => {}
        }
        state = following;
        drain.state.send_replace(state);
        tracing::info!(
            event = "drain",
            state = state.word(),
            spent_ms = since.elapsed().as_millis() as u64,
            "the stop goes on"
        );
    }
    stopped(status, forced, &own, marker_pending, outcome);
    let left = limits.timeout.saturating_sub(since.elapsed());
    left.max(LAST_LINE)
}

#[cfg(test)]
mod tests;
