//! the log that an arbiter keeps for the masters: when it is cut, and what the operator sees of it

use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;
use valkeyraft_core::Hold;
use valkeyraft_proto::{Kind, Slot};

use super::Node;
use crate::api::LOG_FULL;

/// each cut takes a sync, so it waits for this time since the last one, and for this many slots or bytes
const PAUSE: Duration = Duration::from_secs(1);
const SLOTS: Slot = 1024;
const BYTES: u64 = 16 << 20;

/// the last cut, and where the log began after it
#[derive(Default)]
pub(super) struct LastCut {
    at: Option<Instant>,
    base: Slot,
}

impl Node {
    /// before the records of a batch are written: the record of the cut goes with them. the core knows how far the
    /// disks of the masters are
    pub(super) fn cut_votes(&mut self) {
        let begins = self.core.base();
        let much = self.core.cursor() - begins >= SLOTS
            || self
                .core
                .retained_bytes()
                .is_some_and(|bytes| bytes >= BYTES);
        // the core gives the values below a jump with the next cut
        let jumped = begins != self.last_cut.base;
        let now = Instant::now();
        let waits = |at| now.duration_since(at) < PAUSE;
        if !(much || jumped) || self.last_cut.at.is_some_and(waits) {
            return;
        }
        let below = self.core.trim_arbiter();
        let base = self.core.base();
        self.last_cut = LastCut {
            at: Some(now),
            base,
        };
        if base > begins {
            tracing::debug!(
                event = "log_cut",
                base,
                slots = below.len(),
                "the log is cut"
            );
            self.collect_outputs();
        }
        if !below.is_empty() {
            // a million values take most of a second
            tokio::task::spawn_blocking(move || drop(below));
        }
    }

    /// for the admin listener
    pub(super) fn show_votes(&self) {
        let (core, status) = (&self.core, &self.status);
        let Some(log) = &status.arbiter else {
            return;
        };
        log.first_slot.store(core.base(), Relaxed);
        log.retained.set(core.retained_bytes());
        let hold = core.hold() == Hold::Arbiter;
        if log.hold.swap(hold, Relaxed) != hold {
            let bytes = core.retained_bytes();
            match hold {
                true => tracing::warn!(
                    event = "arbiter_full",
                    bytes,
                    limit = log.limit,
                    "the log of this arbiter is full: the other nodes take no writes until each of them has it on its disk"
                ),
                false => tracing::info!(
                    event = "arbiter_not_full",
                    bytes,
                    "the other nodes take writes again"
                ),
            }
        }
        log.behind.follow(core.behind_bases().is_some(), status);
    }
}

/// the side of a master
impl Node {
    /// why a new entry is not even tried now, for a client that hears it
    pub(super) fn brake(&self) -> Option<Bytes> {
        self.core.log_full()?;
        self.status.brake.refused.add(1);
        Some(Bytes::from_static(LOG_FULL))
    }

    /// for the admin listener and RING INFO
    pub(super) fn show_brake(&self) {
        let (core, status) = (&self.core, &self.status);
        let brake = &status.brake;
        // an arbiter takes no entry at all
        let held = !self.config.arbiter && core.log_full().is_some();
        if brake.since.follow(held, status) {
            match held {
                true => tracing::warn!(
                    event = "write_hold",
                    "the log of the arbiter is full: this node takes no new write until each node with data has it on its disk"
                ),
                false => tracing::info!(event = "write_hold_over", "this node takes writes again"),
            }
        }
        let (now, next) = core.table();
        let mut voters = next.unwrap_or(now).voters();
        let arbiter = voters.find(|m| m.kind == Kind::Arbiter && m.id != self.config.node_id);
        let there = arbiter
            .filter(|m| core.view().contains(&m.id))
            .and_then(|m| core.progress(m.id));
        brake
            .lag
            .set(there.map(|there| core.cursor().saturating_sub(there.cursor)));
        brake
            .lag_epochs
            .set(there.map(|there| now.epoch.saturating_sub(there.epoch).into()));
        let apart = core.apart();
        brake.apart_since.follow(!apart.is_empty(), status);
        *brake.apart.lock().unwrap() = apart;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use valkeyraft_core::config::{Base, ConfigBase};
    use valkeyraft_core::{Heartbeat, Msg};
    use valkeyraft_proto::{Op, Value};

    use super::super::cut::tests::entry;
    use super::super::tests::{change, joins, peer_test_config};
    use super::super::wal;
    use super::*;
    use crate::auth::Acl;
    use crate::config::Config;
    use crate::failpoints::Failpoints;
    use crate::status::Status;

    async fn open(config: &Config) -> Node {
        let status = Arc::new(Status::new(config));
        let opened = wal::open(config, &status).unwrap();
        // nobody reads this queue, as in the process
        let (to_store, _) = mpsc::unbounded_channel();
        let points = Arc::new(Failpoints::new(false));
        let acl = Arc::new(Acl::open());
        let node = Node::from_wal(config.clone(), to_store, points, acl, status, opened, None);
        node.await.unwrap()
    }

    /// what master 1 or 2 says: all below `end` is on its disk, and its log begins at `base`
    fn says(peer: u16, base: Slot, end: Slot) -> Msg {
        Msg::Heartbeat(Heartbeat {
            uid: peer.into(),
            cursor: end,
            durable: end,
            base,
            joined: true,
            born: true,
            fence: Some(0),
            witness: true,
            ..Heartbeat::default()
        })
    }

    fn hears(node: &mut Node, base: Slot, end: Slot) {
        for peer in [1, 2] {
            node.core
                .on_message(node.now_ms(), peer, says(peer, base, end));
        }
        node.collect_outputs();
    }

    /// the arbiter learns these slots from a master, and the next flush can cut them
    fn learns(node: &mut Node, slots: std::ops::Range<Slot>) {
        let slots: Vec<Slot> = slots.collect();
        // as many as an answer has
        for part in slots.chunks(512) {
            let entries = part.iter().map(|slot| (*slot, entry(*slot))).collect();
            let noops = Vec::new();
            node.core
                .on_message(node.now_ms(), 1, Msg::Entries { entries, noops });
        }
        node.collect_outputs();
        node.flush().unwrap();
        node.wal.make_durable().unwrap();
        node.core.wal_durable();
    }

    /// the masters have cut all below this table, and the arbiter goes on there
    fn jumps(node: &mut Node, log: ConfigBase) {
        let base = log.at;
        // it sees in one round that it is behind, and asks in the next
        for _ in 0..2 {
            node.start -= PAUSE;
            hears(node, base, base);
            node.core.tick(node.now_ms());
        }
        let now = node.now_ms();
        let answer = Base {
            now: log.clone(),
            log,
            birth: None,
            lineage: node.core.life().lineage,
        };
        for peer in [1, 2] {
            node.core
                .on_message(now, peer, Msg::Base(answer.clone().into()));
        }
        node.collect_outputs();
        node.flush().unwrap();
        assert_eq!((node.core.base(), node.core.cursor()), (base, base));
    }

    /// arbiter 0 of the masters 1 and 2
    async fn joined(dir: &tempfile::TempDir, peer: &TcpListener) -> (Config, Node) {
        let mut config = peer_test_config(dir, peer).await;
        (config.arbiter, config.first_arbiter) = (true, Some(0));
        let mut node = open(&config).await;
        // the pauses pass when the test says so, and not when the host is slow or fast
        tokio::time::pause();
        joins(&mut node, &[1, 2].map(|peer| (peer, says(peer, 0, 0))));
        (config, node)
    }

    /// 2 left the ring in the slots that the arbiter passes, and it said a high slot late
    #[tokio::test]
    async fn a_jump_before_the_first_readiness_reaches_the_target_that_it_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_, mut node) = joined(&dir, &peer).await;
        node.startup.heartbeat(1, true, 100, None);
        node.refresh_readiness();
        assert_eq!((node.startup.target(), node.ready_once), (Some(100), false));
        node.startup.heartbeat(2, true, 1 << 40, None);

        let mut log = node.core.config_at(0);
        let Value::Config(removal) = change(log.current.epoch, Op::Remove { id: 2 }) else {
            unreachable!()
        };
        log.current = log.current.change(1000, &removal).unwrap();
        log.at = log.current.start + 1;
        jumps(&mut node, log.clone());
        assert_eq!(node.core.table(), (&log.current, None));
        node.refresh_readiness();
        assert_eq!((node.startup.target(), node.ready_once), (Some(100), true));
    }

    #[tokio::test]
    async fn the_log_of_an_arbiter_goes_in_steps_and_with_a_jump() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut config, mut node) = joined(&dir, &peer).await;
        let shown = |node: &Node| {
            node.show_votes();
            let shown: serde_json::Value = serde_json::from_str(&node.status.json()).unwrap();
            shown["arbiter"].clone()
        };

        learns(&mut node, 0..SLOTS - 1);
        assert_eq!(node.core.cursor(), SLOTS - 1);
        hears(&mut node, 0, 2 * SLOTS);
        node.flush().unwrap();
        assert_eq!(node.core.base(), 0, "too few");
        learns(&mut node, SLOTS - 1..SLOTS);
        assert_eq!(
            node.core.base(),
            SLOTS - 1,
            "the last one was not on the disk yet"
        );
        learns(&mut node, SLOTS..2 * SLOTS);
        node.flush().unwrap();
        assert_eq!(node.core.base(), SLOTS - 1, "too soon");
        tokio::time::advance(PAUSE).await;
        node.flush().unwrap();
        assert_eq!(node.core.base(), 2 * SLOTS);
        assert_eq!(node.core.base_t_eff(), None, "it applies nothing");
        let there = shown(&node);
        assert_eq!(
            (&there["first_slot"], &there["behind_base_s"]),
            (&(2 * SLOTS).into(), &serde_json::Value::Null)
        );

        // both masters have dropped what comes next, and one slot is left here
        learns(&mut node, 2 * SLOTS..2 * SLOTS + 1);
        let base = 5 * SLOTS;
        hears(&mut node, base, base);
        shown(&node);
        // the status has a clock of its own
        std::thread::sleep(Duration::from_millis(20));
        let behind = shown(&node);
        let age = behind["behind_base_s"].as_f64();
        assert!(age >= Some(0.02), "since the first look: {behind}");
        let mut answer = node.core.config_at(node.core.cursor());
        answer.at = base;
        jumps(&mut node, answer);
        assert!(shown(&node)["behind_base_s"].is_null());
        // the values that it has passed go too, though the new log is short
        tokio::time::advance(PAUSE).await;
        node.flush().unwrap();
        assert!(node.core.trim_arbiter().is_empty());

        // the same from the log
        drop(node);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.peer_addr = listener.local_addr().unwrap().to_string();
        drop(listener);
        let mut node = open(&config).await;
        node.tick();
        node.flush().unwrap();
        assert_eq!((node.core.base(), node.core.cursor()), (base, base));
        assert_eq!(node.core.base_t_eff(), None);
        assert_eq!(shown(&node)["first_slot"], base);
    }
}
