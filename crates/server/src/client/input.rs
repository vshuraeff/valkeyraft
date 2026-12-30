//! what a client sends, up to the commands in it, and the memory that this takes (decisions B4).
//!
//! three places of a connection hold requests: the read buffer, the request in hand (its arguments, from
//! the first one that arrived until the command has its reply) and the queue of MULTI. they count together
//! in one total of the node, each allocation before it is made. a client that asks for more than is left
//! is refused; nobody else is closed for it.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::AsyncReadExt;
use valkeyraft_resp::{ProtocolError, RequestParser, block};

use super::{MAX_REQUEST_BYTES, READ};

pub(super) const NO_MEMORY: &str = "ERR max request memory reached";
/// of each connection this much does not count: small commands are served when the total is used up
pub(super) const FREE: usize = 16 * 1024;
/// a queue of MULTI leaves this much of it to the buffer and the next command, which must be read before
/// it can be answered
const READING: usize = 12 * 1024;
/// a growing request asks for this much at a time, and not for each small argument. one step fits into
/// READING beside the buffer
const STEP: usize = READING - block(READ);
/// a queued command beside its arguments: its place in a list that grows by doubling, while the list moves
const QUEUED: usize = 5 * size_of::<Vec<Bytes>>();

/// the bytes that count for all connections of the node
pub(crate) struct RequestMemory {
    limit: usize,
    used: AtomicUsize,
}

impl RequestMemory {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        let used = AtomicUsize::new(0);
        Arc::new(Self { limit, used })
    }

    /// counts `now` bytes in place of `before`; false, and nothing changes, when there is no room
    pub(super) fn replace(&self, before: usize, now: usize) -> bool {
        if now <= before {
            if now < before {
                self.used.fetch_sub(before - now, Ordering::Relaxed);
            }
            return true;
        }
        let add = |used: usize| Some(used + (now - before)).filter(|used| *used <= self.limit);
        let added = self
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, add);
        added.is_ok()
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Copy, Default)]
struct Held {
    buffer: usize,
    request: usize,
    queue: usize,
}

impl Held {
    fn counted(self) -> usize {
        (self.queue + (self.buffer + self.request).max(READING)).saturating_sub(FREE)
    }
}

/// what one connection holds
pub(super) struct Account {
    total: Arc<RequestMemory>,
    held: Mutex<Held>,
}

impl Account {
    pub(super) fn new(total: Arc<RequestMemory>) -> Arc<Self> {
        let held = Mutex::default();
        Arc::new(Self { total, held })
    }

    /// false, and nothing changes, when the total has no room for the change
    fn change(&self, change: impl FnOnce(&mut Held)) -> bool {
        let mut held = self.held.lock().expect("held");
        let mut now = *held;
        change(&mut now);
        let fits = self.total.replace(held.counted(), now.counted());
        if fits {
            *held = now;
        }
        fits
    }
}

/// the part of an account that ends with its owner, however that ends
pub(super) struct Share {
    account: Arc<Account>,
    /// sets the part to nothing
    clear: fn(&mut Held),
}

impl Share {
    /// for the commands that a MULTI queues
    pub(super) fn queue(account: Arc<Account>) -> Self {
        let clear = |held: &mut Held| held.queue = 0;
        Self { account, clear }
    }

    /// for the read buffer and the request in hand
    fn input(account: Arc<Account>) -> Self {
        let clear = |held: &mut Held| (held.buffer, held.request) = (0, 0);
        Self { account, clear }
    }

    /// the request in hand moves to the queue in one step; false when the total has no room for what it
    /// takes there besides
    pub(super) fn take_request(&self) -> bool {
        self.account.change(|held| {
            held.queue += held.request + QUEUED;
            held.request = 0;
        })
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        self.account.change(self.clear);
    }
}

/// why a request is not read on
#[derive(Debug)]
pub(super) enum End {
    Protocol(ProtocolError),
    /// what has arrived is as much as a request may have
    TooLarge,
    NoMemory,
    Lost(io::Error),
}

/// the reading side of a connection
pub(super) struct Input {
    parser: RequestParser,
    pub(super) bytes: BytesMut,
    /// what was allocated for `bytes`, which does not tell it once its front was consumed
    size: usize,
    /// of the request in hand, as counted
    request: usize,
    /// after the memory that it stands for, because fields are dropped in their order
    share: Share,
}

impl Input {
    pub(super) fn new(account: Arc<Account>) -> Self {
        Self {
            parser: RequestParser::default(),
            bytes: BytesMut::new(),
            size: 0,
            request: 0,
            share: Share::input(account),
        }
    }

    /// the next request; `Ok(None)` when it is not whole. it counts until `command_done`
    pub(super) fn parse(&mut self, large: bool) -> Result<Option<(Vec<Bytes>, usize)>, End> {
        let account = &self.share.account;
        let (mut granted, mut full) = (self.request, false);
        let mut rest = &self.bytes[..];
        let (parsed, held) = self.parser.parse_within(&mut rest, large, &mut |bytes| {
            if bytes <= granted {
                return true;
            }
            let step = bytes.next_multiple_of(STEP);
            let fits = account.change(|held| held.request = step);
            if fits {
                granted = step;
            }
            full |= !fits;
            fits
        });
        // not more than was granted
        account.change(|now| now.request = held);
        self.request = held;
        let consumed = self.bytes.len() - rest.len();
        self.consume(consumed);
        if full {
            return Err(End::NoMemory);
        }
        parsed.map_err(End::Protocol)
    }

    /// the arguments of the last request are gone
    pub(super) fn command_done(&mut self) {
        self.share.account.change(|held| held.request = 0);
        self.request = 0;
    }

    /// reads what is there, up to READ bytes; 0 at the end of the stream. cancel-safe
    pub(super) async fn read(
        &mut self,
        stream: &mut (impl tokio::io::AsyncRead + Unpin),
    ) -> Result<usize, End> {
        let left = MAX_REQUEST_BYTES.saturating_sub(self.parser.taken() + self.bytes.len());
        if left == 0 {
            return Err(End::TooLarge);
        }
        // up to a multiple of READ, so that the rest of a small command does not make the buffer grow
        let room = left.min(READ - self.bytes.len() % READ);
        if !self.reserve(room) {
            return Err(End::NoMemory);
        }
        let mut free = (&mut self.bytes).limit(room);
        stream.read_buf(&mut free).await.map_err(End::Lost)
    }

    /// makes room in the buffer; false when the total has none
    fn reserve(&mut self, more: usize) -> bool {
        let free = self.bytes.capacity() - self.bytes.len();
        free >= more || self.bytes.try_reclaim(more) || self.resize(self.bytes.len() + more)
    }

    /// moves the bytes to a buffer for `len` of them; false when the total has no room for that. no more
    /// than READ bytes wait on the stack until the old buffer is gone, so that a small command never needs
    /// two. of more bytes both places count
    fn resize(&mut self, len: usize) -> bool {
        let size = len.next_power_of_two().max(READ);
        let (from, to) = (block(self.size), block(size));
        let most = if self.bytes.len() <= READ {
            from.max(to)
        } else {
            from + to
        };
        if !self.share.account.change(|held| held.buffer = most) {
            return false;
        }
        let mut old = std::mem::take(&mut self.bytes);
        let mut aside = [0; READ];
        let bytes: &[u8] = match aside.get_mut(..old.len()) {
            Some(aside) => {
                aside.copy_from_slice(&old);
                old = BytesMut::new();
                aside
            }
            None => &old,
        };
        self.bytes = BytesMut::with_capacity(size);
        self.bytes.extend_from_slice(bytes);
        drop(old);
        self.size = size;
        self.share.account.change(|held| held.buffer = to)
    }

    /// takes `len` bytes out of the buffer, and gives back what a long line or a pipeline made it grow to
    fn consume(&mut self, len: usize) {
        self.bytes.advance(len);
        if self.size > READ && self.bytes.len() <= (self.size / 4).max(READ) {
            // without room for both it stays large until the next request
            self.resize(self.bytes.len());
        }
    }
}
