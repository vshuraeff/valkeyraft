//! the writing side of a client connection. a connection without a pinned backend connection only
//! writes replies. with one (decisions B4) it also writes the pushes of that connection, in backend
//! order, while a command of the client runs as well as while it waits for the next one, and it puts
//! each reply at the mark of its command (crate::pinned).
//!
//! what is held for a pinned client is limited there. here a client is closed whose socket accepts no
//! byte for WRITE_STALL while output waits for it. any other end of the pinned connection
//! leaves the client's connection until the command in hand has its reply.

use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use super::Writer;
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use tokio::io::AsyncWriteExt;
use tokio::time::{Instant, timeout_at};

use crate::pinned::{
    Charge, FRAME_COST, Ineligible, Item, Subscription, UnitId, full_invalidation, needs_resp3,
    redirected_message,
};

pub(super) const WRITE_STALL: Duration = Duration::from_secs(60);

pub(super) struct Relay {
    out: Out,
    pushes: Option<Arc<Subscription>>,
    /// the next item is written only after the reply that belongs here
    at_mark: Option<UnitId>,
    closed: bool,
}

/// the socket and the frame being written to it
struct Out {
    writer: Writer,
    owner: Arc<Subscription>,
    prefix: Bytes,
    /// what is left of the frame, and what it is counted as
    frame: Bytes,
    charge: Option<Charge>,
    monitor: Option<MonitorCursor>,
    /// the frame is written to its end: part of it has left, or it is a reply
    begun: bool,
    /// when the socket must have accepted a byte of it. it outlives a cancelled write, and starts
    /// again with every byte; None while nothing waits for the socket
    deadline: Option<Instant>,
    /// after the pinned connection was closed: when the last reply must have left, however slowly the
    /// client reads
    last: Option<Instant>,
    /// the client reads RESP2: a message read before the pinned connection switched is an array
    resp2: bool,
    subscribed: bool,
    deferred_reset: Option<bool>,
    suppress_replies: bool,
    written: usize,
}

struct MonitorCursor {
    batch: Arc<crate::monitor::Batch>,
    next: usize,
    _charge: Charge,
}

impl Out {
    fn defer_reset(&mut self, redirected: bool) {
        *self.deferred_reset.get_or_insert(false) |= redirected;
    }

    /// writes the rest of the frame in hand; cancel-safe
    async fn flush(&mut self) -> Result<()> {
        while self.begun || !self.prefix.is_empty() || !self.frame.is_empty() {
            let stall = self.writer.stall;
            let stalled = self.deadline.get_or_insert_with(|| Instant::now() + stall);
            if let Some(at) = self.writer.progress.lock().unwrap().take() {
                *stalled = (*stalled).max(at + stall);
            }
            let limit = self.last.or_else(|| self.owner.account.soft_deadline());
            let deadline = limit.map_or(*stalled, |limit| limit.min(*stalled));
            let remaining = if self.prefix.is_empty() {
                &mut self.frame
            } else {
                &mut self.prefix
            };
            let stream = &mut self.writer.stream;
            let write = async {
                if remaining.is_empty() {
                    stream.flush().await?;
                    return Ok(None);
                }
                match stream.write_buf(remaining).await? {
                    0 => Err(io::Error::from(io::ErrorKind::WriteZero)),
                    n => Ok(Some(n)),
                }
            };
            let charged = self.charge.is_some() || self.monitor.is_some();
            let result = if charged || self.last.is_some() {
                match timeout_at(deadline, write).await {
                    Ok(result) => result,
                    // A pending flush can have made progress since we armed the timer.
                    Err(_)
                        if limit.is_none_or(|at| at > Instant::now())
                            && self
                                .writer
                                .progress
                                .lock()
                                .unwrap()
                                .is_some_and(|at| at + stall > Instant::now()) =>
                    {
                        continue;
                    }
                    Err(timeout) => {
                        if charged {
                            self.owner
                                .close_origin_for(crate::pinned::SubscriberClose::Slow);
                        } else {
                            self.owner.close_origin();
                        }
                        return Err(timeout).context("the client does not read");
                    }
                }
            } else {
                write.await
            };
            let Some(written) = result.inspect_err(|_| self.owner.client_left())? else {
                break;
            };
            self.written += written;
            self.begun = true;
        }
        self.put(Bytes::new(), None);
        Ok(())
    }

    /// the next frame to write; the last one is flushed or given up, and its memory is freed
    fn put(&mut self, frame: Bytes, charge: Option<Charge>) {
        self.put_split(Bytes::new(), frame, charge);
    }

    fn put_split(&mut self, prefix: Bytes, frame: Bytes, charge: Option<Charge>) {
        self.prefix = prefix;
        self.frame = frame;
        self.charge = charge;
        self.begun = false;
        self.deadline = None;
    }

    /// after the pinned connection was closed: no message is begun any more, what was begun is
    /// finished, for a reply can still follow it
    fn give_up(&mut self) {
        self.monitor = None;
        if !self.begun {
            self.put(Bytes::new(), None);
        }
    }

    /// writes the queue up to a mark: Ok(false) when it ends before one; cancel-safe
    async fn pour(&mut self, pushes: &Subscription) -> Result<Option<UnitId>> {
        loop {
            tokio::select! {
                biased;
                () = pushes.output.closed() => return Ok(None),
                flushed = self.flush() => flushed?,
            }
            if let Some(monitor) = &mut self.monitor {
                tokio::task::yield_now().await;
                if pushes.output.is_closed() {
                    return Ok(None);
                }
                if let Some(frame) = monitor.batch.frame(monitor.next) {
                    monitor.next += 1;
                    self.put(frame, None);
                    continue;
                }
                self.monitor = None;
            }
            match pushes.output.next().await {
                Some(Item::Monitor(batch, charge)) => {
                    self.monitor = Some(MonitorCursor {
                        batch,
                        next: 0,
                        _charge: charge,
                    });
                }
                Some(Item::Reply(_, _)) if self.suppress_replies => {}
                Some(Item::Frame(frame, _)) if self.resp2 && needs_resp3(&frame) => {}
                Some(Item::Redirected(frame, charge)) => {
                    if !self.resp2 || self.subscribed {
                        let (prefix, frame) = redirected_message(frame, !self.resp2);
                        self.put_split(prefix, frame, Some(charge));
                    } else {
                        self.defer_reset(true);
                    }
                }
                Some(Item::Invalidate {
                    redirected,
                    ineligible,
                    charge,
                }) => {
                    if !self.resp2 || (redirected && self.subscribed) {
                        self.put(full_invalidation(!self.resp2), Some(charge));
                    } else if ineligible == Ineligible::Close {
                        pushes.close_origin();
                        return Ok(None);
                    } else if ineligible == Ineligible::Defer {
                        self.defer_reset(redirected);
                    }
                }
                Some(Item::Frame(frame, charge) | Item::Reply(frame, charge)) => {
                    let frame = if self.resp2 && frame.first() == Some(&b'>') {
                        // in place: nothing else refers to the frame
                        let mut array = BytesMut::from(frame);
                        array[0] = b'*';
                        array.freeze()
                    } else {
                        frame
                    };
                    self.put(frame, Some(charge));
                }
                Some(Item::Mark(id)) => return Ok(Some(id)),
                None => return Ok(None),
            }
        }
    }
}

impl Relay {
    pub(super) async fn notify(&mut self) {
        if self.out.writer.tls && !self.closed {
            super::socket::notify(&mut self.out.writer.stream).await;
        }
    }

    pub(super) fn new(writer: Writer, owner: Arc<Subscription>) -> Relay {
        Relay {
            out: Out {
                writer,
                owner: owner.clone(),
                prefix: Bytes::new(),
                frame: Bytes::new(),
                charge: None,
                monitor: None,
                begun: false,
                deadline: None,
                last: None,
                resp2: true,
                subscribed: false,
                deferred_reset: None,
                suppress_replies: false,
                written: 0,
            },
            pushes: Some(owner),
            at_mark: None,
            closed: false,
        }
    }

    pub(super) fn set_view(&mut self, resp3: bool, subscribed: bool) {
        if !self.out.resp2
            && !resp3
            && let Some(pushes) = &self.pushes
            && let Some(redirected) = pushes.own_cache()
            && !(redirected && subscribed)
        {
            self.out.defer_reset(redirected);
        }
        self.out.resp2 = !resp3;
        self.out.subscribed = subscribed;
        if self
            .out
            .deferred_reset
            .is_some_and(|redirected| resp3 || (redirected && subscribed))
        {
            self.out.deferred_reset = None;
            let frame = full_invalidation(resp3);
            let charge = self.out.owner.account.owe(frame.len() + FRAME_COST);
            self.out.put(frame, Some(charge));
        }
    }

    pub(super) fn suppress_replies(&mut self, suppress: bool) {
        self.out.suppress_replies = suppress;
    }

    pub(super) fn written(&self) -> usize {
        self.out.written
    }

    /// whether the pinned connection ended under the client: it is closed once its command in hand
    /// has its reply
    pub(super) fn closed(&self) -> bool {
        self.closed
    }

    /// its queue is dropped, as valkey drops the output of a client it closes
    fn end(&mut self) {
        self.out.give_up();
        self.pushes = None;
        self.closed = true;
    }

    /// writes pushes as they come, up to a mark. returns once the pinned connection was closed, also
    /// in the middle of a write, or with the error of a client that is gone or does not read;
    /// cancel-safe
    pub(super) async fn run(&mut self) -> Result<()> {
        let Some(pushes) = &self.pushes else {
            return std::future::pending().await;
        };
        tokio::select! {
            biased;
            () = pushes.output.closed() => {}
            poured = async {
                if self.at_mark.is_none() {
                    self.at_mark = self.out.pour(pushes).await?;
                }
                std::future::pending::<Result<()>>().await
            } => return poured,
        }
        self.end();
        Ok(())
    }

    /// runs a command of the client, or waits for its write, with the pushes flowing meanwhile. a
    /// pinned connection that ends does not end the command: its reply is still owed
    pub(super) async fn during<T>(&mut self, work: impl Future<Output = T>) -> Result<T> {
        let mut work = pin!(work);
        tokio::select! {
            biased;
            done = &mut work => return Ok(done),
            ended = self.run() => ended?,
        }
        Ok(work.await)
    }

    /// writes the frame in hand to its end. once the pinned connection is closed, before or meanwhile,
    /// the client has WRITE_STALL in all for that frame and for the reply, however slowly it reads
    async fn finish(&mut self) -> Result<()> {
        if let Some(pushes) = &self.pushes {
            tokio::select! {
                biased;
                () = pushes.output.closed() => {}
                flushed = self.out.flush() => return flushed,
            }
            self.end();
        }
        if self.closed {
            let last = || Instant::now() + self.out.writer.stall;
            self.out.last.get_or_insert_with(last);
        }
        self.out.flush().await
    }

    /// writes a reply: where the command's mark is, or after the frame in hand when it has none
    pub(super) async fn reply(
        &mut self,
        unit: Option<UnitId>,
        reply: Bytes,
        pinned: bool,
    ) -> Result<()> {
        if let Some(pushes) = &self.pushes
            && let Some(unit) = unit
        {
            let found = match self.at_mark.take() {
                Some(mark) => Some(mark),
                None => self.out.pour(pushes).await?,
            };
            if let Some(found) = found {
                ensure!(found == unit, "out of order frontend reply boundary");
            } else {
                self.end();
            }
        }
        self.finish().await?;
        if pinned && self.closed {
            return Ok(());
        }
        let (reply, charge) = if self.closed || self.out.owner.has_pinned_output() {
            // a reply is cut from a buffer that can hold those of a whole batch: a client that
            // reads slowly keeps a copy of its own part only
            let charge = self.out.owner.account.owe(reply.len() + FRAME_COST);
            (Bytes::copy_from_slice(&reply), Some(charge))
        } else {
            (reply, None)
        };
        self.out.put(reply, charge);
        self.out.begun = !pinned;
        self.finish().await
    }
}

#[tokio::test(start_paused = true)]
async fn tls_keeps_the_charge_and_deadline_until_the_socket_accepts_bytes() {
    use crate::transport::tests::certificates::{load, trial};
    use tokio::io::{AsyncReadExt, duplex};
    let dir = trial();
    let server = load(&dir, 0);
    let client = load(&dir, 1);
    for stall in [false, true] {
        let (a, b) = duplex(256);
        let (server_side, other) = tokio::join!(
            server.acceptor.accept(a),
            client.connector.connect(server.name(0), b)
        );
        let stream: Box<dyn crate::tls::Duplex + Sync> = Box::new(server_side.unwrap());
        let (_reader, stream) = tokio::io::split(stream);
        let writer = Writer {
            stream,
            progress: Arc::default(),
            stall: WRITE_STALL,
            tls: true,
        };
        let owner = crate::pinned::Subscribers::new(0).add(1);
        let mut relay = Relay::new(writer, owner.clone());
        let out = &mut relay.out;
        let data = vec![42; 2048];
        out.put(
            Bytes::copy_from_slice(&data),
            Some(owner.account.owe(data.len() + FRAME_COST)),
        );
        // The transport took its last bytes before this write. rustls can
        // take the whole frame while its encrypted record cannot fit.
        let end = Instant::now() + Duration::from_secs(3);
        out.deadline = Some(end);
        let mut other = other.unwrap();
        tokio::select! {
            biased;
            result = out.flush() => panic!("early flush {result:?}"),
            () = std::future::ready(()) => {}
        }
        assert!(out.frame.is_empty() && out.begun && out.charge.is_some());
        assert_eq!(out.deadline, Some(end));
        if stall {
            assert!(out.flush().await.is_err());
            assert_eq!(Instant::now(), end);
        } else {
            let mut got = vec![0; data.len()];
            let read = async {
                for part in got.chunks_mut(7) {
                    other.read_exact(part).await.unwrap();
                }
            };
            let (result, ()) = tokio::join!(out.flush(), read);
            result.unwrap();
            assert_eq!(got, data);
            assert!(out.charge.is_none() && out.deadline.is_none());
        }
    }
}
