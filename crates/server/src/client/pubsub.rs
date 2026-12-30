//! pub/sub on a client connection (decisions B4). a subscribing client gets its own unflagged
//! backend connection (crate::pinned) for as long as it holds a subscription. the proxy relays that
//! connection's replies and pushes verbatim (relay.rs), so confirmations, messages and the subscribed
//! state are valkey's. PUBLISH and SPUBLISH are ordinary ordered writes.
//!
//! every command passes the auth gate (B6) and the admission of the node first, as on any other
//! connection. the order on a subscribed connection is valkey's: a command that runs on the pinned
//! connection (subscribe family, PING, a RESP3 read) has it from the backend, and any other reply
//! follows the pushes of everything that completed before it. an entry of this client that can
//! publish takes a boundary: pushes of earlier entries, its reply, then its own
//! pushes. an async early +OK (A1) comes before its apply and carries no such promise.

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use valkeyraft_resp::encode;

use super::{Response, Session, auth::Gate};
use crate::api::Request;
use crate::pinned::{OpenPin, Pin};

#[derive(Default)]
pub(super) struct PubSub {
    /// the client's optional command pin for subscriptions or tracking
    pub(super) pin: Option<Pin>,
}

/// whether an ordered command can deliver messages to its own client; scripts can (B3)
pub(super) fn publishes(argv: &[Bytes]) -> bool {
    [
        b"publish".as_slice(),
        b"spublish",
        b"eval",
        b"evalsha",
        b"fcall",
    ]
    .iter()
    .any(|name| argv[0].eq_ignore_ascii_case(name))
        || valkeyraft_cmd::script::may_publish(argv)
}

/// SUBSCRIBE, PSUBSCRIBE or SSUBSCRIBE rather than one of their UNSUBSCRIBE forms
fn adds(argv: &[Bytes]) -> bool {
    !argv[0].to_ascii_lowercase().ends_with(b"unsubscribe")
}

impl Session {
    pub(super) fn subscribed(&self) -> bool {
        self.pubsub
            .pin
            .as_ref()
            .is_some_and(|pin| pin.subscription().subscribed())
    }

    /// the subscribed state of RESP2, in which valkey runs only the subscribe family, PING, QUIT and
    /// RESET
    pub(super) fn in_pubsub_context(&self) -> bool {
        self.subscribed() && !self.resp3
    }

    /// whether a command of the subscribe family needs a store turn, which has the node's admission.
    /// one that finds nothing to leave does not: the proxy answers it
    pub(super) fn subscribe_takes_fence(&self, argv: &[Bytes]) -> bool {
        match &self.pubsub.pin {
            Some(pin) => !pin.subscription().leaves_no_shard(argv),
            None => adds(argv),
        }
    }

    /// gives up the pinned connection, if any, with a reply placed after its pushes
    pub(super) async fn leave(&mut self, response: Response) -> Response {
        if let Some(monitor) = self.monitor.take() {
            let _permission = self.auth.acl().subscribers.monitor_gate.write().await;
            monitor.stop_monitoring();
        }
        if let Some(pin) = self.pubsub.pin.take() {
            if let Err(error) = pin.quiet_barrier().await {
                pin.subscription().close();
                pin.leave(true).await;
                return lost_pin(response, error);
            }
            pin.subscription()
                .set_tracking(&self.auth.acl().subscribers, false, None);
            self.tracking.unpinned();
            pin.retire(Vec::new()).await;
        } else {
            self.output.place_boundary();
        }
        response
    }

    /// places a response that did not run on the pinned connection after the pushes the backend has
    /// sent by now. if that connection is lost the reply is still sent, before the client is closed.
    /// an early +OK (A1) promises no place, and nothing holds it up
    pub(super) async fn ordered(&mut self, response: Response) -> Response {
        let placed =
            self.output.output.expects_boundary() || matches!(response, Response::Early(..));
        let Some(pin) = self.pubsub.pin.as_mut().filter(|_| !placed) else {
            return response;
        };
        match pin.barrier().await {
            Ok(()) => response,
            Err(error) => lost_pin(response, error),
        }
    }

    /// a command that the pinned connection answers itself
    pub(super) async fn on_pin(&mut self, argv: Vec<Bytes>) -> Result<Response> {
        let pin = self.pubsub.pin.as_mut().expect("pinned client");
        pin.run(
            vec![argv],
            tokio::time::Instant::now() + crate::pinned::PIN_TIMEOUT,
        )
        .await?;
        Ok(Response::Reply(Bytes::new()))
    }

    /// a read of a subscribed or tracking client under its store read fence
    pub(super) async fn read_on_pin(&mut self, argv: Vec<Bytes>) -> Result<Response> {
        let fence = match self
            .request(|reply| Request::Fence {
                open: None,
                script: None,
                reply,
            })
            .await?
        {
            Ok(fence) => fence,
            Err(refused) => return Ok(Response::Reply(refused)),
        };
        if self
            .tracking
            .mode
            .is_some_and(|mode| mode.caches(self.tracking.caching))
            && !valkeyraft_cmd::read_keys(&argv).is_empty()
        {
            self.track_reply(Some(fence.read_generation));
        }
        let db = self.db;
        let pin = self.pubsub.pin.as_mut().expect("pinned client");
        pin.read(db, argv, self.tracking.cache_command(), fence.deadline)
            .await?;
        Ok(Response::Reply(Bytes::new()))
    }

    /// HELLO on a pinned connection: the proxy's reply, in the place of the backend's when the
    /// pinned connection has to switch to RESP2 with the client
    pub(super) async fn hello_on_pin(&mut self, reply: Bytes) -> Result<Response> {
        if self.resp3
            && let Some(pin) = self.pubsub.pin.as_mut()
            && !pin.resp3()
        {
            pin.switch_to_resp3(true).await?;
            return Ok(Response::Reply(reply));
        }
        if !self.lags_protocol() {
            return Ok(Response::Reply(reply));
        }
        let pin = self.pubsub.pin.as_mut().expect("pinned client");
        pin.switch_to_resp2(true).await?;
        Ok(Response::PinnedReply(reply))
    }

    /// the client switched to RESP2 and its pinned connection did not yet
    fn lags_protocol(&self) -> bool {
        self.pubsub
            .pin
            .as_ref()
            .is_some_and(|p| p.resp3() && !self.resp3)
    }

    /// synchronizes the native connection after the frontend has switched protocol
    pub(super) async fn follow_protocol(&mut self) -> Result<()> {
        if self.resp3
            && let Some(pin) = self.pubsub.pin.as_mut()
            && !pin.resp3()
        {
            return pin.switch_to_resp3(false).await;
        }
        if !self.lags_protocol() {
            return Ok(());
        }
        let pin = self.pubsub.pin.as_mut().expect("pinned client");
        pin.switch_to_resp2(false).await
    }

    /// the subscribe family outside MULTI, past the auth gate. it runs inside a store turn, so the
    /// subscription and the record of it that a revocation reads change between entries, and a new
    /// pinned connection opens between them
    pub(super) async fn subscribe(&mut self, mut argv: Vec<Bytes>) -> Result<Response> {
        if !self.subscribe_takes_fence(&argv) {
            return Ok(Response::Push(nothing_to_leave(&argv, self.resp3)));
        }
        let mut fence = loop {
            let open = self.pin_open();
            let mut fence = match self
                .request(|reply| Request::Fence {
                    open,
                    script: None,
                    reply,
                })
                .await?
            {
                Ok(fence) => fence,
                Err(refused) => return Ok(Response::Reply(refused)),
            };
            // no ACL entry is applied while the fence is held. one that came between the permission
            // check and the fence is judged now, or the subscription would outlive its permission
            if self.auth.acl().generation() == self.auth.checked {
                break fence;
            }
            if let Some(pin) = fence.pin.take() {
                pin.leave(true).await;
            }
            drop(fence);
            argv = match self.permit(argv).await? {
                Gate::Pass(argv) => argv,
                Gate::Done(refused) => return Ok(refused),
            };
        };
        if let Some(pin) = fence.pin.take() {
            self.install_pin(pin);
        }
        let pin = self.pubsub.pin.as_mut().expect("pinned client");
        // recorded first: whatever the backend subscribes is known to a revocation
        let left = pin.subscription().record(&argv);
        self.refresh_client_info();
        let pin = self.pubsub.pin.as_mut().expect("pinned client");
        let retiring = !left && self.tracking.mode.is_none();
        let confirmations = pin.subscribe(argv, retiring, fence.deadline).await?;
        if retiring && let Some(pin) = self.pubsub.pin.take() {
            self.tracking.unpinned();
            pin.retire(confirmations).await;
        }
        Ok(Response::Reply(Bytes::new()))
    }

    pub(super) fn pin_open(&self) -> Option<OpenPin> {
        self.pubsub.pin.is_none().then(|| OpenPin {
            resp3: self.resp3,
            output: Some(self.monitor.clone().unwrap_or_else(|| self.output.clone())),
        })
    }

    pub(super) fn install_pin(&mut self, pin: Pin) {
        pin.subscription().set_user(&self.auth.user);
        self.pubsub.pin = Some(pin);
    }

    pub(super) async fn monitor(&mut self) -> Result<Response> {
        if self.monitor.is_none() {
            loop {
                let fence = match self
                    .request(|reply| Request::Fence {
                        open: None,
                        script: None,
                        reply,
                    })
                    .await?
                {
                    Ok(fence) => fence,
                    Err(reply) => return Ok(Response::Reply(reply)),
                };
                if self.auth.acl().generation() == self.auth.checked {
                    let existing = self
                        .pubsub
                        .pin
                        .as_ref()
                        .map_or_else(|| self.output.clone(), |pin| pin.subscription().clone());
                    let monitor = self
                        .auth
                        .acl()
                        .subscribers
                        .monitor(Some(existing), &self.auth.user);
                    self.monitor = Some(monitor);
                    break;
                }
                drop(fence);
                if let Gate::Done(response) =
                    self.permit(vec![Bytes::from_static(b"MONITOR")]).await?
                {
                    return Ok(response);
                }
            }
        }
        Ok(Response::Reply(super::OK))
    }
}

fn lost_pin(response: Response, error: anyhow::Error) -> Response {
    tracing::debug!(%error, "reply of a client whose pinned connection is lost");
    Response::Close(match response {
        Response::Reply(reply)
        | Response::Push(reply)
        | Response::Submitted(reply, _)
        | Response::Early(reply, _)
        | Response::Close(reply) => reply,
        Response::PinnedReply(_) => Bytes::new(),
        Response::Quit => super::OK,
    })
}

/// valkey's confirmations of an UNSUBSCRIBE form on a connection without any subscription
fn nothing_to_leave(argv: &[Bytes], resp3: bool) -> Bytes {
    let kind = argv[0].to_ascii_lowercase();
    let names: Vec<Option<&Bytes>> = if argv.len() > 1 {
        argv[1..].iter().map(Some).collect()
    } else {
        vec![None]
    };
    let mut buf = BytesMut::new();
    for name in names {
        buf.extend_from_slice(if resp3 { b">3\r\n" } else { b"*3\r\n" });
        encode::bulk(&mut buf, &kind);
        match name {
            Some(name) => encode::bulk(&mut buf, name),
            None => encode::null(&mut buf, resp3),
        }
        encode::integer(&mut buf, 0);
    }
    buf.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// probed on 9.2.2: one confirmation per argument, repeated ones included, or one with a null name
    #[test]
    fn unsubscribe_without_a_subscription_is_confirmed_natively() {
        let argv = |words: &[&'static str]| {
            words
                .iter()
                .map(|w| Bytes::from_static(w.as_bytes()))
                .collect::<Vec<_>>()
        };
        for (words, resp3, want) in [
            (
                ["UNSUBSCRIBE"].as_slice(),
                false,
                "*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n",
            ),
            (
                &["SUNSUBSCRIBE"],
                true,
                ">3\r\n$12\r\nsunsubscribe\r\n_\r\n:0\r\n",
            ),
            (
                &["PUnsubscribe", "a", "a"],
                true,
                ">3\r\n$12\r\npunsubscribe\r\n$1\r\na\r\n:0\r\n>3\r\n$12\r\npunsubscribe\r\n$1\r\na\r\n:0\r\n",
            ),
        ] {
            assert_eq!(nothing_to_leave(&argv(words), resp3), want.as_bytes());
        }
    }
}
