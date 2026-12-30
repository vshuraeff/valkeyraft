//! this node as a donor of base files (docs/decisions.md C11). the actor says from which slots on it has files, and
//! the bytes of a file travel beside it

use std::sync::atomic::Ordering;

use tokio::sync::{mpsc, oneshot};
use valkeyraft_proto::Slot;

use super::Node;
use crate::api::StoreRequest;
use crate::store::expected;
use crate::transfer::Supply;
use crate::transport::Transfer;

impl Node {
    /// a log that has ended is no proof for another node, nor one that has not reached the marker of its backend. a
    /// node whose backend is kept or is built again has more to do than to take files
    pub(super) fn gives_files(&self) -> bool {
        self.status.ended.get().is_none()
            && self.store_started
            && self.backend_online
            && self.status.backend_confirmed.load(Ordering::Acquire)
    }

    /// what the heartbeats say of the newest file
    pub(super) fn tell_newest_file(&mut self) {
        let gives = self.gives_files();
        // a connection of before asks for its file later
        self.status.donor.gives(gives);
        let have = self
            .status
            .bases
            .read()
            .have(self.core.cursor())
            .filter(|_| gives);
        self.core.set_have(have);
    }

    pub(super) fn donate(&self, transfer: Transfer) {
        let (peer, supply) = (transfer.peer, self.supply());
        let (donor, to_store) = (self.status.donor.clone(), self.to_store.clone());
        tokio::spawn(async move {
            let served = transfer.with(|stream| async move {
                let take = |lowest| asks_for_a_take(to_store.clone(), lowest);
                let served = donor.serve(stream, peer, supply, take).await;
                if served.is_err() {
                    // the file itself can be the damaged one, and it can have been the only one
                    let _ = to_store.send(StoreRequest::LookAtFiles);
                }
                served
            });
            if let Err(error) = served.await {
                crate::log::limited!(warn, Some(peer), peer, %error, "base file not sent as a whole");
            }
        });
    }

    fn supply(&self) -> Option<Supply> {
        let lineage = self.journal.header.lineage.filter(|_| self.gives_files())?;
        let dir = self.journal.bases.clone()?;
        Some(Supply {
            dir,
            expected: expected(&self.config, lineage),
            base: self.core.base(),
            cursor: self.core.cursor(),
            applied_next: self.applied.map_or(0, |applied| applied + 1),
        })
    }
}

/// the store knows when C8 permits a take for a peer. one that opens its backend answers after that
async fn asks_for_a_take(to_store: mpsc::UnboundedSender<StoreRequest>, lowest: Slot) -> bool {
    let (reply, answer) = oneshot::channel();
    let _ = to_store.send(StoreRequest::TakeForPeer { lowest, reply });
    answer.await.unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::net::TcpListener;
    use tokio::time::{Instant, timeout};
    use valkeyraft_core::peers::{PeerRecord, Why};

    use super::super::fetch::tests::publish;
    use super::super::tests::serving_node;
    use super::*;
    use crate::api::StoreEvent;
    use crate::basefile::{BaseDir, WalState};
    use crate::failpoints::Failpoints;
    use crate::status::File;
    use crate::transfer::{BaseNone, Need, Outcome, Reason, Requester};

    /// C11: a node that waits for its backend, or whose log has ended, tells of no file and offers none
    #[tokio::test]
    async fn only_a_node_that_runs_its_backend_gives_files() {
        type Change = fn(&mut Node);
        let cases: [(&str, bool, Change); 5] = [
            ("it serves", true, |_| ()),
            ("a marker above the log", false, |node| {
                let confirmed = &node.status.backend_confirmed;
                confirmed.store(false, Ordering::Release);
            }),
            ("a kept backend", false, |node| {
                node.store(StoreEvent::Waiting).unwrap();
            }),
            ("a recovery", false, |node| {
                node.store(StoreEvent::Recovering).unwrap();
            }),
            ("a log that is rolled back", false, |node| {
                let why = Why::Votes { had: 4, seen: 8 };
                node.stop_voting(PeerRecord::RolledBack { peer: 1, why });
            }),
        ];
        for (case, gives, change) in cases {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            node.store_started = true;
            let confirmed = &node.status.backend_confirmed;
            confirmed.store(true, Ordering::Release);
            let newest = Some(File {
                next: 0,
                bytes: 1,
                local_only: false,
            });
            node.status.bases.change(|known| known.newest = newest);
            change(&mut node);
            assert_eq!(node.gives_files(), gives, "{case}");
            let supply = node.supply();
            assert_eq!(supply.is_some(), gives, "{case}");
        }
    }

    /// the store can go into a recovery while a peer that was let in says nothing. what counts is whether this node
    /// gives files when it makes the offer
    #[tokio::test]
    async fn a_request_that_comes_late_finds_what_the_node_gives_then() {
        type Change = fn(&mut Node);
        let cases: [(&str, Change); 3] = [
            ("a file", |_| ()),
            ("none", |node| {
                node.store(StoreEvent::Recovering).unwrap();
                node.store(StoreEvent::Waiting).unwrap();
            }),
            ("none", |node| {
                let why = Why::Votes { had: 4, seen: 8 };
                node.stop_voting(PeerRecord::RolledBack { peer: 1, why });
            }),
        ];
        for (answer, change) in cases {
            let dir = tempfile::tempdir().unwrap();
            let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut node = serving_node(&dir, &peer).await;
            node.store_started = true;
            node.status.backend_confirmed.store(true, Ordering::Release);
            publish(&node, 20);
            let supply = Supply {
                cursor: 30,
                ..node.supply().expect("it gives files")
            };
            let (own, other) = tokio::io::duplex(4096);
            let donor = node.status.donor.clone();
            let served = donor.serve(own, 2, Some(supply), |_| async { false });
            tokio::pin!(served);
            assert!(timeout(Duration::ZERO, &mut served).await.is_err());
            change(&mut node);
            let theirs = tempfile::tempdir().unwrap();
            let bases = BaseDir::open(theirs.path(), WalState::New).unwrap();
            let lineage = node.journal.header.lineage.unwrap();
            let requester = Requester::new(
                Arc::new(bases),
                Some(expected(&node.config, lineage)),
                Arc::default(),
                Arc::new(Failpoints::new(false)),
            );
            let need = Need {
                lowest: 10,
                reason: Reason::Behind,
            };
            let (served, got) = tokio::join!(served, requester.fetch(other, need, 9, None));
            served.unwrap();
            let got = match got.unwrap() {
                Outcome::Ready(_) => "a file",
                Outcome::None(BaseNone::None) => "none",
                _ => "something else",
            };
            assert_eq!(got, answer);
            assert_eq!(
                donor.limits(Instant::now(), 30, 0).keep.is_empty(),
                answer == "none"
            );
        }
    }
}
