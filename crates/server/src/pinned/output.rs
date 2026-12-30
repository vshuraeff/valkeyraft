//! the output that a pinned connection has for its client, and the memory it takes (decisions B4).
//!
//! every buffer held for a pinned client is counted before it is allocated, by its capacity, and until
//! it is freed: a `Charge` lives as long as the bytes it stands for. there is a limit per client
//! (valkey's default for pubsub clients: a hard one, and a lower one for a time) and a total for the
//! node (`subscriber_memory_mb`), which counts the clients that are not closed.

use std::collections::LinkedList;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::Subscription;

/// a client never holds more than this, but for the replies of its commands
pub(crate) const MAX_PENDING: usize = 32 * 1024 * 1024;
/// nor more than this for SOFT_TIME on end
pub(crate) const SOFT_PENDING: usize = 8 * 1024 * 1024;
pub(crate) const SOFT_TIME: Duration = Duration::from_secs(60);
/// what a frame costs beyond its bytes: its place in the queue and what the allocator rounds up
pub(crate) const FRAME_COST: usize = 96;

/// frees on a thread for blocking work: a client can hold so much that it takes long, and the task
/// that comes to it last or closes the client can be the store's
pub(super) fn free(held: impl Send + 'static) {
    match Handle::try_current() {
        Ok(runtime) => drop(runtime.spawn_blocking(move || drop(held))),
        Err(_) => drop(held),
    }
}

/// the bytes held for all pinned clients of the node that are not closed
pub(super) struct Budget {
    /// usize::MAX when there is none
    limit: usize,
    used: Mutex<usize>,
    /// held by the one that closes clients to make room
    pub(super) eviction: Mutex<()>,
}

impl Budget {
    /// a total of `limit` bytes, 0 for none
    pub(super) fn new(limit: usize) -> Budget {
        Budget {
            limit: if limit == 0 { usize::MAX } else { limit },
            used: Mutex::default(),
            eviction: Mutex::default(),
        }
    }

    fn take(&self, bytes: usize) -> bool {
        let mut used = self.used.lock().expect("budget");
        let fits = bytes <= self.limit.saturating_sub(*used);
        if fits {
            *used += bytes;
        }
        fits
    }

    fn give_back(&self, bytes: usize) {
        *self.used.lock().expect("budget") -= bytes;
    }

    pub(super) fn used(&self) -> usize {
        *self.used.lock().expect("budget")
    }
}

/// the bytes held for one pinned client
pub(crate) struct Account {
    budget: Arc<Budget>,
    usage: Mutex<Usage>,
}

#[derive(Default)]
struct Usage {
    held: usize,
    /// since when it is above SOFT_PENDING
    over: Option<Instant>,
    /// the client is closed, and what it holds or still gets does not count for the node
    closed: bool,
}

impl Usage {
    fn set(&mut self, held: usize) {
        self.held = held;
        self.over = (held > SOFT_PENDING).then(|| self.over.unwrap_or_else(Instant::now));
    }
}

/// why bytes are not granted
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Full {
    Client,
    Node,
}

impl Account {
    pub(super) fn new(budget: Arc<Budget>) -> Arc<Account> {
        Arc::new(Account {
            budget,
            usage: Mutex::default(),
        })
    }

    pub(crate) fn held(&self) -> usize {
        self.usage.lock().expect("usage").held
    }

    /// the most that `charge` can grant this client in place of `replaced`
    pub(super) fn room(&self, replaced: usize) -> usize {
        (MAX_PENDING + replaced).saturating_sub(self.held())
    }

    /// counts `bytes` in if they keep within the limits. `replaced` of those counted now are freed
    /// at once when the new ones are there: they count for the node until then, not for the client
    pub(super) fn charge(self: &Arc<Self>, bytes: usize, replaced: usize) -> Result<Charge, Full> {
        let mut usage = self.usage.lock().expect("usage");
        if usage.held + bytes > MAX_PENDING + replaced {
            return Err(Full::Client);
        }
        if !usage.closed && !self.budget.take(bytes) {
            return Err(Full::Node);
        }
        let held = usage.held + bytes;
        usage.set(held);
        Ok(Charge {
            account: self.clone(),
            bytes,
        })
    }

    /// counts `bytes` in whatever the limits: a reply that is owed, and the fixed buffers
    pub(crate) fn owe(self: &Arc<Self>, bytes: usize) -> Charge {
        let mut usage = self.usage.lock().expect("usage");
        if !usage.closed {
            *self.budget.used.lock().expect("budget") += bytes;
        }
        let held = usage.held + bytes;
        usage.set(held);
        Charge {
            account: self.clone(),
            bytes,
        }
    }

    /// the client is closed: its memory leaves the node's total at once, so that no other client is
    /// closed for it, though it takes a while to be freed
    fn close(&self) {
        let mut usage = self.usage.lock().expect("usage");
        if !std::mem::replace(&mut usage.closed, true) {
            self.budget.give_back(usage.held);
        }
    }

    /// above SOFT_PENDING for SOFT_TIME on end
    pub(super) fn over_for_long(&self) -> bool {
        let usage = self.usage.lock().expect("usage");
        usage.over.is_some_and(|since| since.elapsed() >= SOFT_TIME)
    }

    pub(crate) fn soft_deadline(&self) -> Option<Instant> {
        self.usage
            .lock()
            .expect("usage")
            .over
            .map(|since| since + SOFT_TIME)
    }
}

/// bytes counted in an account until it is dropped, which is when they are freed
pub(crate) struct Charge {
    account: Arc<Account>,
    pub(super) bytes: usize,
}

impl Charge {
    /// all but `bytes` of it are freed
    pub(super) fn shrink(&mut self, bytes: usize) {
        let freed = self.bytes.saturating_sub(bytes);
        self.bytes -= freed;
        drop(Charge {
            account: self.account.clone(),
            bytes: freed,
        });
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        let mut usage = self.account.usage.lock().expect("usage");
        let held = usage.held - self.bytes;
        usage.set(held);
        if !usage.closed {
            self.account.budget.give_back(self.bytes);
        }
    }
}

/// what the client's connection writes out, in backend order
pub(crate) enum Item {
    Frame(Bytes, Charge),
    Monitor(Arc<crate::monitor::Batch>, Charge),
    Reply(Bytes, Charge),
    Redirected(Bytes, Charge),
    Invalidate {
        redirected: bool,
        ineligible: Ineligible,
        charge: Charge,
    },
    /// the reply of the client's command belongs here
    Mark(UnitId),
}

#[derive(Clone, Copy, Ord, PartialOrd, Eq, PartialEq)]
pub(crate) enum Ineligible {
    Ignore,
    Defer,
    Close,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct UnitId(u64);

/// the sole owner of a frontend command's place in its output
pub(crate) struct OutputUnit {
    output: Arc<Subscription>,
    id: UnitId,
}

impl OutputUnit {
    pub(crate) fn start(output: Arc<Subscription>) -> Self {
        let id = output.output.start_unit();
        Self { output, id }
    }

    pub(crate) fn id(&self) -> UnitId {
        self.id
    }

    /// a blocking attempt got no reply; allow its next attempt to place another mark
    pub(crate) fn retry(&self) {
        if let Some(boundary) = &mut self.output.output.state.lock().expect("output").boundary {
            boundary.placed = false;
            boundary.expected = false;
        }
    }

    /// a local command places its own boundary unless a backend producer owns it
    pub(crate) fn place_if_local(&self) {
        if !self.output.output.expects_boundary() {
            self.output.output.place(Some(self.id));
        }
    }
}

impl Drop for OutputUnit {
    fn drop(&mut self) {
        self.output.output.end_unit(self.id);
    }
}

struct Boundary {
    id: UnitId,
    expected: bool,
    placed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    /// the client gave the connection up: what is queued is still its
    Left,
    /// the client is gone: what was queued is dropped
    Gone,
    /// the connection was lost or closed: what was queued is dropped
    Closed,
}

/// what was queued is dropped
fn closed(end: Option<End>) -> bool {
    matches!(end, Some(End::Closed | End::Gone))
}

/// the items between the pinned connection's task and the client's connection
pub(crate) struct Output {
    state: Mutex<State>,
    changed: Notify,
    /// of the client
    account: Arc<Account>,
}

#[derive(Default)]
struct State {
    /// a list, so that its memory goes with each item
    items: LinkedList<Item>,
    end: Option<End>,
    next_unit: u64,
    boundary: Option<Boundary>,
}

impl Output {
    fn start_unit(&self) -> UnitId {
        let mut state = self.state.lock().expect("output");
        assert!(state.boundary.is_none(), "overlapping frontend commands");
        state.next_unit += 1;
        let id = UnitId(state.next_unit);
        state.boundary = Some(Boundary {
            id,
            expected: false,
            placed: false,
        });
        id
    }

    fn end_unit(&self, id: UnitId) {
        let placed = self
            .state
            .lock()
            .expect("output")
            .boundary
            .take()
            .is_some_and(|boundary| boundary.id == id && boundary.placed);
        if !placed {
            self.close();
        }
    }

    pub(super) fn current_unit(&self) -> Option<UnitId> {
        self.state
            .lock()
            .expect("output")
            .boundary
            .as_ref()
            .map(|b| b.id)
    }

    pub(crate) fn expects_boundary(&self) -> bool {
        self.state
            .lock()
            .expect("output")
            .boundary
            .as_ref()
            .is_some_and(|b| b.expected)
    }

    pub(crate) fn expect_backend_boundary(&self) {
        if let Some(boundary) = &mut self.state.lock().expect("output").boundary {
            boundary.expected = true;
        }
    }

    pub(super) fn place(&self, unit: Option<UnitId>) -> bool {
        self.place_with(unit, Vec::new())
    }

    pub(super) fn place_with(&self, unit: Option<UnitId>, frames: Vec<Item>) -> bool {
        let mut state = self.state.lock().expect("output");
        if state.end.is_some() {
            return false;
        }
        let id = match unit {
            Some(id) => {
                let Some(boundary) = state.boundary.as_mut().filter(|b| b.id == id && !b.placed)
                else {
                    return false;
                };
                boundary.expected = true;
                boundary.placed = true;
                id
            }
            // isolated pin tests run backend commands without a frontend
            None if cfg!(test) => UnitId(0),
            None => return false,
        };
        state.items.extend(frames);
        state.items.push_back(Item::Mark(id));
        drop(state);
        self.changed.notify_waiters();
        true
    }

    pub(crate) fn queued(&self) -> usize {
        self.state.lock().expect("output").items.len()
    }

    pub(super) fn new(account: Arc<Account>) -> Output {
        Output {
            state: Mutex::default(),
            changed: Notify::new(),
            account,
        }
    }

    /// false, queueing nothing, once the connection has ended
    pub(super) fn push(&self, item: Item) -> bool {
        let mut state = self.state.lock().expect("output");
        let open = state.end.is_none();
        if open {
            state.items.push_back(item);
        }
        drop(state);
        self.changed.notify_waiters();
        open
    }

    /// coalesce an owed cache reset rather than evicting another session to deliver it.
    pub(super) fn invalidate(&self, redirected: bool) {
        self.invalidate_with(redirected, Ineligible::Ignore);
    }

    pub(super) fn invalidate_with(&self, redirected: bool, ineligible: Ineligible) -> bool {
        let mut state = self.state.lock().expect("output");
        if state.end.is_some() {
            return false;
        }
        if let Some(Item::Invalidate {
            redirected: pending,
            ineligible: missing,
            ..
        }) = state.items.back_mut()
        {
            *pending |= redirected;
            *missing = (*missing).max(ineligible);
        } else {
            state.items.push_back(Item::Invalidate {
                redirected,
                ineligible,
                charge: self.account.owe(FRAME_COST + 64),
            });
            drop(state);
            self.changed.notify_waiters();
        }
        true
    }

    /// the next item; None once the connection has ended and nothing is left. cancel-safe
    pub(crate) async fn next(&self) -> Option<Item> {
        loop {
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().expect("output");
                let item = state.items.pop_front();
                if item.is_some() || state.end.is_some() {
                    return item;
                }
            }
            changed.await;
        }
    }

    /// the client gives the connection up
    pub(super) fn leave(&self) {
        self.end(End::Left, |end| end.is_none());
    }

    /// the client is gone, and with it what it had to get
    pub(super) fn abandon(&self) -> bool {
        self.end(End::Gone, |end| end.is_none())
    }

    /// closes the connection, unless the client gave it up. from here on nothing more is queued, and
    /// nothing of it is begun to be written
    pub(super) fn close(&self) -> bool {
        self.end(End::Closed, |end| end.is_none())
    }

    /// closes the connection and drops its output even when the client gave it up
    pub(super) fn evict(&self) -> bool {
        self.end(End::Closed, |end| end != Some(End::Closed))
    }

    fn end(&self, how: End, from: impl Fn(Option<End>) -> bool) -> bool {
        let mut state = self.state.lock().expect("output");
        if !from(state.end) {
            return false;
        }
        state.end = Some(how);
        let dropped = if closed(Some(how)) {
            // before anybody sees it closed: a closed client has no part in the total
            self.account.close();
            std::mem::take(&mut state.items)
        } else {
            LinkedList::new()
        };
        drop(state);
        if !dropped.is_empty() {
            free(dropped);
        }
        self.changed.notify_waiters();
        true
    }

    /// what the client has not taken
    pub(super) fn unread(&mut self) -> LinkedList<Item> {
        std::mem::take(&mut self.state.get_mut().expect("output").items)
    }

    /// whether the client ended it, and not the node or the backend
    pub(super) fn given_up(&self) -> bool {
        matches!(
            self.state.lock().expect("output").end,
            Some(End::Left | End::Gone)
        )
    }

    pub(crate) fn is_open(&self) -> bool {
        self.state.lock().expect("output").end.is_none()
    }

    pub(crate) fn is_closed(&self) -> bool {
        closed(self.state.lock().expect("output").end)
    }

    /// waits until the client gave the connection up or it was closed
    pub(super) async fn ended(&self) {
        self.until(|end| end.is_some()).await;
    }

    pub(crate) async fn closed(&self) {
        self.until(closed).await;
    }

    async fn until(&self, reached: impl Fn(Option<End>) -> bool) {
        loop {
            let changed = self.changed.notified();
            if reached(self.state.lock().expect("output").end) {
                return;
            }
            changed.await;
        }
    }
}
