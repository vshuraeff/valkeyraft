use anyhow::Result;
use bytes::Bytes;

use super::{Response, Session, auth::Verdict};

impl Session {
    pub(super) async fn pause_monitor_for_user(&self, user: &Bytes) {
        if let Some(monitor) = &self.monitor
            && !monitor.monitor_user_is(user)
        {
            let _permission = self.auth.acl().subscribers.monitor_gate.write().await;
            monitor.pause_monitoring();
        }
    }

    pub(super) async fn before_own_monitor_lines(&self) {
        if self.monitor.is_none() || self.output.output.expects_boundary() {
            return;
        }
        if let Some(pin) = &self.pubsub.pin
            && pin.quiet_barrier().await.is_err()
        {
            self.output.close();
            return;
        }
        self.output.place_boundary();
    }

    pub(super) async fn monitor_line(&self, db: u8, argv: &[Bytes]) {
        let subscribers = &self.auth.acl().subscribers;
        if subscribers.has_monitors() {
            self.before_own_monitor_lines().await;
            let _permission = subscribers.monitor_gate.read().await;
            if !self.clients.is_over() {
                subscribers.monitor_line(db, self.peer, argv);
            }
        }
    }

    /// a client changing its identity keeps the feed only with the new user's permission
    pub(super) async fn reauthorize_monitor(&self) -> Result<()> {
        let Some(monitor) = &self.monitor else {
            return Ok(());
        };
        if monitor.monitor_user_is(&self.auth.user) {
            return Ok(());
        }
        monitor.pause_monitoring();
        let acl = self.auth.acl();
        loop {
            let generation = acl.generation();
            let command = [Bytes::from_static(b"MONITOR")];
            let allowed = matches!(
                self.verdict(&self.auth.user, &command).await?,
                Verdict::Allowed
            );
            let _permission = acl.subscribers.monitor_gate.read().await;
            if generation != acl.generation() {
                continue;
            }
            if allowed {
                monitor.start_monitoring(&self.auth.user);
            } else {
                monitor.end_monitor();
            }
            return Ok(());
        }
    }
}

/// node admission failures aren't executions. ACL edits with errors are kept out of the feed.
pub(super) fn admitted(response: &Response, argv: &[Bytes]) -> bool {
    let frame = match response {
        Response::Reply(frame)
        | Response::PinnedReply(frame)
        | Response::Push(frame)
        | Response::Close(frame)
        | Response::Submitted(frame, _) => frame,
        Response::Early(..) | Response::Quit => return true,
    };
    admitted_frame(frame, argv)
}

pub(super) fn admitted_frame(frame: &[u8], argv: &[Bytes]) -> bool {
    let gated = [
        b"-NOAUTH".as_slice(),
        b"-NOPERM",
        b"-LOADING",
        b"-CLUSTERDOWN",
    ];
    frame != crate::pinned::PINNED_FULL
        && !gated.iter().any(|code| frame.starts_with(code))
        && !(frame.starts_with(b"-")
            && (argv[0].eq_ignore_ascii_case(b"hello") || valkeyraft_cmd::acl::acl_write(argv)))
}
