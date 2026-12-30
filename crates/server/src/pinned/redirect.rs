//! stable backend recipients for redirects (B5). a recipient serves a frontend output,
//! independently of that connection's session and its optional command pin.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::JoinHandle;
use valkeyraft_backend::{Pinned, READ_BUFFER};

use crate::private_keys::filter_invalidation;

use super::{FRAME_COST, Item, Subscribers, Subscription, read_frame};

pub(super) const INVALIDATE: &[u8] = b">2\r\n$10\r\ninvalidate\r\n";
pub(super) const REDIRECT_BROKEN: &[u8] = b">2\r\n$21\r\ntracking-redir-broken\r\n";
const CHANNEL_MESSAGE: &[u8] = b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n";

pub(crate) fn needs_resp3(frame: &[u8]) -> bool {
    frame.starts_with(INVALIDATE) || frame.starts_with(REDIRECT_BROKEN)
}

pub(crate) fn full_invalidation(resp3: bool) -> Bytes {
    if resp3 {
        Bytes::from_static(b">2\r\n$10\r\ninvalidate\r\n_\r\n")
    } else {
        Bytes::from_static(b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n$-1\r\n")
    }
}

pub(crate) fn redirected_message(frame: Bytes, resp3: bool) -> (Bytes, Bytes) {
    if resp3 {
        return (Bytes::new(), frame);
    }
    let payload = frame.slice(INVALIDATE.len()..);
    if payload == b"_\r\n".as_slice() {
        return (Bytes::new(), full_invalidation(false));
    }
    (Bytes::from_static(CHANNEL_MESSAGE), payload)
}

pub(crate) struct RedirectSink {
    pub(crate) backend_id: i64,
    pub(super) generation: u64,
    task: JoinHandle<()>,
    closed: watch::Receiver<()>,
    failed: Arc<AtomicBool>,
}

impl Drop for RedirectSink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RedirectSink {
    pub(crate) fn start(
        conn: Pinned,
        mut generation: watch::Receiver<u64>,
        slot: OwnedSemaphorePermit,
        destination: Arc<Subscription>,
        subscribers: Arc<Subscribers>,
    ) -> Arc<Self> {
        let backend_id = conn.client_id();
        let generation_id = *generation.borrow();
        let (alive, closed) = watch::channel(());
        let failed = Arc::<AtomicBool>::default();
        let failure = failed.clone();
        let task = tokio::spawn(async move {
            let _alive = alive;
            let _slot = slot;
            let _fixed = destination.account.owe(2 * READ_BUFFER);
            tokio::select! {
                biased;
                () = destination.output.closed() => {}
                _ = generation.changed() => {}
                result = forward(conn, &destination, &subscribers) => {
                    if let Err(error) = result {
                        // the native sender may already have consumed a registration
                        // for a discarded frame. reset that cache before reporting loss.
                        failure.store(true, Ordering::Release);
                        subscribers.end_redirects(backend_id, generation_id);
                        tracing::debug!(%error, "tracking recipient closed");
                    }
                }
            }
        });
        Arc::new(Self {
            backend_id,
            generation: generation_id,
            task,
            closed,
            failed,
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.has_changed().is_err()
    }

    pub(crate) fn closed(&self) -> watch::Receiver<()> {
        self.closed.clone()
    }

    pub(super) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn fake(backend_id: i64) -> Arc<Self> {
        let (alive, closed) = watch::channel(());
        let task = tokio::spawn(async move { alive.closed().await });
        Arc::new(Self {
            backend_id,
            generation: 0,
            task,
            closed,
            failed: Arc::default(),
        })
    }

    #[cfg(test)]
    pub(super) fn stop(&self) {
        self.task.abort();
    }
}

async fn forward(
    mut conn: Pinned,
    destination: &Subscription,
    subscribers: &Subscribers,
) -> Result<()> {
    let reserve = |bytes, replaced| subscribers.reserve(destination, bytes, replaced);
    let mut large = None;
    loop {
        let (frame, buffer) =
            read_frame(&mut conn, &mut large, &destination.account, reserve).await?;
        if !frame.starts_with(INVALIDATE) {
            continue;
        }
        let replaced = buffer.as_ref().map_or(0, |charge| charge.bytes);
        let Some((frame, copied)) =
            filter_invalidation(frame, |size| reserve(size + FRAME_COST, replaced))?
        else {
            continue;
        };
        let buffer = copied.or(buffer);
        let bytes = frame.len() + FRAME_COST;
        let charge = match buffer {
            Some(mut buffer) if bytes <= buffer.bytes => {
                buffer.shrink(bytes);
                buffer
            }
            buffer => reserve(bytes, buffer.as_ref().map_or(0, |buffer| buffer.bytes))?,
        };
        if !destination.output.push(Item::Redirected(frame, charge)) {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resp2_uses_a_static_header_and_the_same_invalidation_payload() {
        let frame = Bytes::copy_from_slice(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n");
        let offset = frame.as_ptr().wrapping_add(INVALIDATE.len());
        let (header, payload) = redirected_message(frame, false);
        assert_eq!(header, CHANNEL_MESSAGE);
        assert_eq!(payload, b"*1\r\n$1\r\nk\r\n".as_slice());
        assert_eq!(payload.as_ptr(), offset);
    }
}
