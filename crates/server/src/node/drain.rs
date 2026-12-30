//! the end of the actor in a stop (crate::drain): S4 to S6

use std::collections::BTreeSet;
use std::sync::atomic::Ordering::Release;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::mpsc;
use tokio::time::interval;
use valkeyraft_core::Msg;

use super::{Node, TurnTimes};
use crate::api::StoreEvent;
use crate::drain::{State, reached};
use crate::failpoints::Failpoint;
use crate::transport::{PeerEvent, PeerLink};
use crate::wal::Wal;

/// how often it shows that it does not stand still
const TURN: Duration = Duration::from_millis(50);

impl Node {
    /// the core is not asked any more, so no heartbeat and no vote goes out, and nothing is written to the
    /// log. the last word on each link is `Leaving`, also when the stop is forced: the clients are gone, so no
    /// answer rests on the lease of this node any more. returns with the log closed
    pub(super) async fn leave(
        self,
        mut from_store: mpsc::UnboundedReceiver<StoreEvent>,
    ) -> Result<()> {
        let Node {
            mut transport,
            mut links,
            mut wal,
            status,
            failpoints,
            config,
            ..
        } = self;
        let drain = &status.drain;
        let mut states = drain.states();

        let mut open: BTreeSet<_> = links
            .iter()
            .map(|(&peer, link)| (peer, link.generation()))
            .collect();
        for (peer, link) in &mut links {
            // a peer that does not get it finds the silence, as after a crash
            if let Err(error) = link.try_message(Msg::Leaving) {
                tracing::debug!(peer, %error, "the peer does not hear of the stop");
            }
        }
        let _closing: Vec<_> = links.into_values().map(PeerLink::finish).collect();
        let closed = async {
            while !open.is_empty() {
                match transport.next_event().await {
                    Some(PeerEvent::LinkDown { peer, generation }) => {
                        open.remove(&(peer, generation));
                    }
                    Some(_) => {}
                    None => return,
                }
            }
        };
        tokio::select! {
            () = closed => {}
            () = reached(&mut states, State::StoreStop) => {}
        }
        drop(transport);
        for peer in status.peers() {
            peer.queued.set(0);
        }
        drain.links_closed.store(true, Release);

        // the wait for the peers above is no turn
        let slow = Duration::from_millis(config.suspect_ms) / 2;
        let mut times = TurnTimes::new(slow.max(2 * TURN));
        let mut turn_ends = |wal: &Wal| {
            status.wal_syncs.set(wal.syncs());
            status.wal_written.set(wal.written);
            times.ends(wal);
        };
        turn_ends(&wal);
        let mut turn = interval(TURN);
        loop {
            tokio::select! {
                biased;
                () = reached(&mut states, State::LogClose) => break,
                // before S5 a flush of the backend and the error of an apply wait for this answer
                Some(event) = from_store.recv() => if let StoreEvent::SyncLog(done) = event {
                    wal.make_durable()
                        .context("sync the log before a backend flush")?;
                    let _ = done.send(());
                },
                _ = turn.tick() => {
                    status.turn(status.look().turn);
                }
            }
            turn_ends(&wal);
        }
        failpoints
            .fails(Failpoint::FailLastSync)
            .and_then(|()| Ok(wal.sync_older_than(Duration::ZERO)?))
            .context("sync the log at the stop")?;
        turn_ends(&wal);
        drop(wal);
        drain.log_closed.store(true, Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::time::{Instant, timeout};
    use valkeyraft_cmd::Command;
    use valkeyraft_core::config::LEAD;
    use valkeyraft_core::peers::{PeerRecord, Why};
    use valkeyraft_core::{Ballot, Output, WalRecord};
    use valkeyraft_proto::{EntryKind, Mode, Op, Slot, Value};

    use super::super::tests::{
        accept_peer, change, entry, heartbeat, install_next_link, open, peer_test_config, read_msg,
        send_msg, serving_node,
    };
    use super::super::wal::{self, persist};
    use super::*;
    use crate::api::{LOADING, REMOVED, Reply, Request};
    use crate::status::Status;
    use crate::testing::WAIT;
    use crate::transport::{LAST_WORD, tests::buffered_link};
    use crate::wal::tests::until_free;

    fn open_slots(node: &mut Node) -> Vec<Slot> {
        node.publish();
        let shown = node.status.drain.json();
        serde_json::from_value(shown["open_slots"].clone()).unwrap()
    }

    /// what a peer has learned about the slot
    fn learn(node: &mut Node, slot: Slot, value: Value) {
        let msg = Msg::Entries {
            entries: vec![(slot, value)],
            noops: Vec::new(),
        };
        node.core.on_message(node.now_ms(), 1, msg);
        node.collect_outputs();
    }

    /// what an own proposal of the core holds, as it goes to a peer
    fn proposed(node: &Node) -> (Slot, Value) {
        let sent = node.outputs.iter().find_map(|output| match output {
            Output::Send {
                msg: Msg::Propose { slot, value, .. },
                ..
            } => Some((*slot, value.clone())),
            _ => None,
        });
        sent.expect("a proposal")
    }

    fn write(node: &mut Node, reply: Reply) -> oneshot::Receiver<Option<Slot>> {
        let (applied, notified) = oneshot::channel();
        node.client(Request::Submit {
            db: 0,
            resp3: false,
            mode: Mode::Async,
            kind: EntryKind::Cmd,
            commands: vec![Command::Plain(["SET", "k", "v"].map(Bytes::from).to_vec())],
            watch: Vec::new(),
            reply,
            applied,
            early: Arc::default(),
            retry_eval: None,
            boundary: None,
            candidates: Default::default(),
            registration: None,
            read_admission: None,
        })
        .unwrap();
        notified
    }

    /// A7: the client has its +OK and is gone, so `pending` forgets the write, and no other node may have it
    #[tokio::test]
    async fn a_stop_waits_for_the_slot_of_a_write_whose_client_has_left() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.status.drain.set(State::Closing);
        let (reply, response) = oneshot::channel();
        drop(write(&mut node, reply));
        let (first, value) = proposed(&node);
        node.flush().unwrap();
        assert_eq!(response.await.unwrap(), "+OK\r\n");
        node.finish_waiters(false);
        assert!(node.pending.is_empty(), "no client waits");
        assert_eq!(open_slots(&mut node), [first]);

        // the slot is lost, and the entry gets another one
        learn(&mut node, first, Value::Noop);
        let (second, again) = proposed(&node);
        assert!(second > first && again == value);
        assert_eq!(open_slots(&mut node), [second]);

        // nothing new comes meanwhile
        node.status.drain.set(State::Settling);
        let (reply, mut response) = oneshot::channel();
        drop(write(&mut node, reply));
        assert_eq!(response.try_recv().unwrap(), LOADING);
        assert_eq!(open_slots(&mut node), [second]);
        learn(&mut node, second, value);
        assert_eq!(open_slots(&mut node), [0; 0]);
    }

    /// a node that hears nothing more never learns the end of its open write, whatever ended its service. so the
    /// slot stays open and holds the stop, which then ends with code 3
    #[tokio::test]
    async fn an_open_write_stays_open_when_the_service_ends() {
        type End = fn(&mut Node);
        let ends: [(&str, End); 4] = [
            ("a refusal as removed", |node| {
                node.core.on_removed(node.now_ms())
            }),
            ("a lost log", |node| {
                node.stop_voting(PeerRecord::Lost { peer: 1, named: 5 });
            }),
            ("a log that is rolled back", |node| {
                let why = Why::Votes { had: 4, seen: 8 };
                node.stop_voting(PeerRecord::RolledBack { peer: 1, why });
            }),
            ("no majority", |node| {
                node.unlink(1);
                node.unlink(2);
                node.refresh_readiness();
            }),
        ];
        for (case, end) in ends {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            let (reply, response) = oneshot::channel();
            drop(write(&mut node, reply));
            node.flush().unwrap();
            assert_eq!(response.await.unwrap(), "+OK\r\n");
            end(&mut node);
            node.collect_outputs();
            node.tell_removal();
            node.status.drain.set(State::Settling);
            assert_eq!(open_slots(&mut node), [0], "{case}");
            assert_eq!(node.status.drain.json()["lost_writes"], 0, "{case}");
        }
    }

    /// a write with a +OK gets no slot after the removal of its node, which counts it when the last
    /// slot of its ring is decided. it serves nobody then, and also after a restart it dials nobody
    #[tokio::test]
    async fn a_removed_node_counts_the_writes_that_it_lost() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let (reply, response) = oneshot::channel();
        drop(write(&mut node, reply));
        node.flush().unwrap();
        assert_eq!(response.await.unwrap(), "+OK\r\n");
        node.quorum_held = true;
        let removal = change(0, Op::Remove { id: 0 });
        let entries = (0..).zip([Value::Noop, removal].into_iter().chain(noops(LEAD + 8)));
        let now = node.now_ms();
        for part in entries.collect::<Vec<_>>().chunks(512) {
            let (entries, noops) = (part.to_vec(), Vec::new());
            node.core
                .on_message(now, 1, Msg::Entries { entries, noops });
            node.collect_outputs();
            node.flush().unwrap();
            node.tell_removal();
            assert_eq!(node.admission(), Some(Bytes::from_static(REMOVED)));
            // the others need its votes up to there, so the end of its lease closes no link
            node.links.insert(1, buffered_link().0);
            node.refresh_readiness();
            assert!(node.links.remove(&1).is_some());
        }
        assert_eq!(node.core.cursor(), 1 + LEAD);
        let shown = |node: &mut Node| {
            node.publish();
            let shown: serde_json::Value = serde_json::from_str(&node.status.json()).unwrap();
            assert_eq!(shown["reason"], "removed");
            shown["removed"].clone()
        };
        let counts = json!({ "lost_writes": 1, "open_writes": 0, "safe_to_stop": false });
        assert_eq!(shown(&mut node), counts);
        // the code of its stop says it too
        node.status.drain.set(State::Settling);
        assert_eq!(open_slots(&mut node), [0; 0]);
        assert_eq!(node.status.drain.json()["lost_writes"], 1);

        let config = node.config.clone();
        drop(node);
        until_free(&config.wal_dir);
        while timeout(Duration::from_millis(50), peer.accept())
            .await
            .is_ok()
        {}
        let mut node = open(config).await;
        node.tell_removal();
        assert_eq!(shown(&mut node)["lost_writes"], serde_json::Value::Null);
        // the lowest id dials at once if it dials at all
        let dialed = timeout(Duration::from_millis(400), peer.accept()).await;
        assert!(dialed.is_err());
    }

    fn noops(count: u64) -> impl Iterator<Item = Value> {
        (0..count).map(|_| Value::Noop)
    }

    #[tokio::test]
    async fn a_stop_waits_for_a_slot_that_an_earlier_life_left_open() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = peer_test_config(&dir, &peer).await;
        let value = Value::Entry(entry(1, &["SET", "k", "v"]).into());
        let (mut log, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
        let accept = |slot| {
            Output::Persist(WalRecord::Accept {
                ballot: Ballot::implicit(0),
                owner: 0,
                from: slot,
                to: slot + 1,
                values: vec![(slot, value.clone())],
            })
        };
        let decided = Output::Persist(WalRecord::Decided {
            values: vec![(0, value.clone())],
        });
        persist(&mut log, &[accept(0), accept(3), decided]).unwrap();
        drop(log);
        until_free(&config.wal_dir);

        let mut node = open(config).await;
        node.status.drain.set(State::Settling);
        assert_eq!(open_slots(&mut node), [3]);
        learn(&mut node, 3, value);
        assert_eq!(open_slots(&mut node), [0; 0]);
    }

    /// what waits on the link goes first, a vote among it, and nothing comes after `Leaving`, also not at once the
    /// end of the link
    #[tokio::test]
    async fn the_last_word_on_each_link_is_leaving() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let _first = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        // the target of the sign-in closes the links here, and not in the turn below
        node.refresh_readiness();
        assert!(node.links.is_empty());
        let mut link = accept_peer(&peer, 1).await;
        install_next_link(&mut node).await;
        node.status.drain.set(State::Leaving);
        // the turn that sees S4 takes both, and the vote leaves with it
        send_msg(&mut link, &heartbeat(1, None, true)).await;
        let value = Value::Noop;
        let (slot, skip_from, ring) = (1, 1, 0);
        let propose = Msg::Propose {
            slot,
            skip_from,
            value,
            ring,
        };
        send_msg(&mut link, &propose).await;
        while node.transport.waiting() < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let (_clients, requests) = crate::api::clients(1);
        let (_events, from_store) = mpsc::unbounded_channel();
        let started = Instant::now();
        let actor = tokio::spawn(super::super::serve(node, requests, from_store));
        let mut said = Vec::new();
        let read = async {
            // the link ends after the last frame
            while link.readable().await.is_ok() && link.peek(&mut [0]).await.unwrap() > 0 {
                said.push(read_msg(&mut link).await);
            }
        };
        tokio::time::timeout(WAIT, read).await.unwrap();
        assert!(started.elapsed() >= LAST_WORD);
        assert_eq!(said.pop(), Some(Msg::Leaving));
        assert!(said.iter().any(|msg| matches!(msg, Msg::Heartbeat(_))));
        assert!(
            said.iter()
                .any(|msg| matches!(msg, Msg::Accepted { slot: 1, .. }))
        );
        assert!(!said.contains(&Msg::Leaving));
        actor.abort();
    }

    /// the store can ask for a durable log until it hears of S5
    #[tokio::test]
    async fn the_actor_answers_the_store_until_the_log_is_closed() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = serving_node(&dir, &peer).await;
        let status = node.status.clone();
        let (_clients, requests) = crate::api::clients(1);
        let (events, from_store) = mpsc::unbounded_channel();
        let actor = tokio::spawn(super::super::serve(node, requests, from_store));
        status.drain.set(State::Leaving);
        let until = async |fact: &std::sync::atomic::AtomicBool| {
            while !fact.load(std::sync::atomic::Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let ended = async {
            until(&status.drain.links_closed).await;
            status.drain.set(State::StoreStop);
            let (done, synced) = oneshot::channel();
            events.send(StoreEvent::SyncLog(done)).ok().unwrap();
            synced.await.unwrap();
            assert!(!actor.is_finished());
            status.drain.set(State::LogClose);
            until(&status.drain.log_closed).await;
            actor.await.unwrap().unwrap();
        };
        tokio::time::timeout(WAIT, ended).await.unwrap();
        until_free(dir.path());
    }
}
