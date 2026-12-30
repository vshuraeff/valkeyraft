//! the cut of the log to a base file (decisions C8). the store has read the file in full in the same step and
//! asks. here is judged what only the actor knows, and nothing is dropped without the synced `Base` record

use anyhow::Result;
use tokio::sync::oneshot;
use tokio::time::Instant;
use valkeyraft_core::config::ConfigBase;

use super::Node;
use crate::status::NoCut;

/// what the store asked for, by the file that it has read
pub(super) struct Cut {
    pub(super) config: Box<ConfigBase>,
    pub(super) t_eff: u64,
    pub(super) reply: oneshot::Sender<Result<(), NoCut>>,
}

/// the answer, for the time when the `Base` record is synced and the last segment below it is gone
pub(super) struct Answer(oneshot::Sender<Result<(), NoCut>>, Result<(), NoCut>);

impl Answer {
    pub(super) fn tell(self) {
        let Self(reply, answer) = self;
        // a store that began to open its backend no longer waits
        let _ = reply.send(answer);
    }
}

impl Node {
    /// before the records of a batch are written: the record of the cut goes with them
    pub(super) fn cut_log(&mut self) -> Option<Answer> {
        let Cut {
            config,
            t_eff,
            reply,
        } = self.cut.take()?;
        let to = config.at;
        let may = self.may_cut(&config, t_eff);
        if may.is_ok() && to > self.core.base() {
            let below = self.core.trim(to, Some(t_eff));
            tracing::info!(
                event = "log_cut",
                base = to,
                slots = below.len(),
                "the log is cut"
            );
            // a million values take most of a second
            tokio::task::spawn_blocking(move || drop(below));
            self.collect_outputs();
        }
        Some(Answer(reply, may))
    }

    fn may_cut(&self, config: &ConfigBase, t_eff: u64) -> Result<(), NoCut> {
        let to = config.at;
        // an open is judged by the base that it was told, and its store starts there. it says `Recovering` or
        // `Waiting` before it asks, so `backend_online` is false until it is over
        let opens = !self.looks.is_empty() || self.start_at.is_some() || self.start_log.is_some();
        let applied = self.applied.map_or(0, |applied| applied + 1);
        let highest = match (self.store_started, self.backend_online) {
            (true, true) => applied,
            // a store that waits has no log. it asks for this between two opens, and its backend is kept or judged
            // by the new base
            (false, false) => self.core.cursor(),
            _ => 0,
        };
        if opens || to > highest {
            return Err(NoCut::NotApplied);
        }
        let ours = to.checked_sub(1).and_then(|last| self.core.t_eff_at(last));
        let same_table = to < self.core.base() || self.core.config_at(to) == *config;
        if !same_table || ours.is_some_and(|ours| ours != t_eff) {
            return Err(NoCut::OtherHistory);
        }
        // the store chose its file by the holds of then, and a peer can have come since. the last check, because a
        // cut that is permitted here has to come
        let (now, donor) = (Instant::now(), &self.status.donor);
        match to <= self.core.base() || donor.permits(now, self.core.cursor(), to) {
            true => Ok(()),
            false => Err(NoCut::Held),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::time::Instant;

    use tokio::net::TcpListener;
    use valkeyraft_core::peers::{PeerRecord, Why};
    use valkeyraft_core::{Core, WalRecord};
    use valkeyraft_proto::{Entry, EntryId, EntryKind, Mode, Op, Slot, Value};

    use super::super::tests::{change, serving_node};
    use super::super::wal::core_config;
    use super::*;
    use crate::api::StoreEvent;

    /// slot s has the time 100 + s
    pub(in crate::node) fn entry(slot: Slot) -> Value {
        let key = bytes::Bytes::from(format!("key:{slot}"));
        let set = vec!["SET".into(), key.clone(), vec![b'x'; 64].into()];
        let entry = Entry {
            id: EntryId {
                origin: 1,
                incarnation: 1,
                seq: slot,
            },
            ts_ms: 100 + slot,
            seed: 0,
            db: 0,
            kind: EntryKind::Cmd,
            mode: Mode::Quorum,
            keys: vec![key],
            cmds: vec![set],
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        };
        Value::Entry(entry.into())
    }

    /// a node with this log, whose backend has applied so many slots of it
    pub(in crate::node) async fn node_with(
        dir: &tempfile::TempDir,
        values: Vec<Value>,
        applied: Slot,
    ) -> Node {
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(dir, &peer).await;
        let values = (0..).zip(values).collect();
        let records = [WalRecord::joined(0, 0), WalRecord::Decided { values }];
        let config = core_config(&node.config, 7);
        node.core = Core::recover(config, None, records);
        node.core.drain();
        node.applied = applied.checked_sub(1);
        node.store_started = true;
        node
    }

    #[tokio::test]
    async fn a_store_gets_one_prefix_while_new_decisions_go_to_its_queue() {
        use super::super::START_BATCH;
        use crate::api::StoreRequest;
        use valkeyraft_core::Msg;

        let dir = tempfile::tempdir().unwrap();
        let end = 2 * START_BATCH as Slot + 7;
        let mut node = node_with(&dir, (0..end).map(entry).collect(), end).await;
        let (to_store, mut queue) = tokio::sync::mpsc::unbounded_channel();
        node.to_store = to_store;
        let begin = |node: &mut Node, next| {
            let (log, answer) = oneshot::channel();
            node.store(StoreEvent::Started {
                next,
                t_eff: 0,
                log,
            })
            .unwrap();
            node.flush().unwrap();
            answer
        };
        node.store(StoreEvent::Waiting).unwrap();
        let mut abandoned = begin(&mut node, 0);
        assert_eq!(
            node.start_log.as_ref().unwrap().deliveries.len(),
            START_BATCH
        );
        node.store(StoreEvent::Waiting).unwrap();
        assert!(matches!(
            abandoned.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        let mut log = begin(&mut node, 3);
        assert_eq!(
            node.start_log.as_ref().unwrap().next,
            3 + START_BATCH as Slot
        );
        let mut cut = asks(&mut node, 5, 104);
        node.core.on_link_up(1, 1);
        node.core.on_message(
            2,
            1,
            Msg::Entries {
                entries: vec![(end, entry(end))],
                noops: Vec::new(),
            },
        );
        node.collect_outputs();
        node.flush().unwrap();
        assert_eq!(cut.try_recv().unwrap(), Err(NoCut::NotApplied));
        assert!(matches!(
            log.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(
            node.start_log.as_ref().unwrap().deliveries.len(),
            2 * START_BATCH
        );
        node.flush().unwrap();
        let prefix = log.try_recv().unwrap();
        assert!(prefix.iter().map(|d| d.slot).eq(3..end));
        let StoreRequest::Apply(live) = queue.try_recv().unwrap() else {
            panic!("the new decision")
        };
        assert!(live.iter().map(|d| d.slot).eq([end]));
        assert!(node.start_log.is_none() && queue.try_recv().is_err());
    }

    fn asks_for(
        node: &mut Node,
        config: ConfigBase,
        t_eff: u64,
    ) -> oneshot::Receiver<Result<(), NoCut>> {
        let (reply, answer) = oneshot::channel();
        let config = Box::new(config);
        node.store(StoreEvent::Cut {
            config,
            t_eff,
            reply,
        })
        .unwrap();
        answer
    }

    fn asks(node: &mut Node, to: Slot, t_eff: u64) -> oneshot::Receiver<Result<(), NoCut>> {
        let mut config = node.core.config_at(to.max(node.core.base()));
        config.at = to;
        asks_for(node, config, t_eff)
    }

    pub(in crate::node) fn cut(node: &mut Node, to: Slot, t_eff: u64) -> Result<(), NoCut> {
        let mut answer = asks(node, to, t_eff);
        node.flush().unwrap();
        answer
            .try_recv()
            .expect("an answer at the end of the batch")
    }

    /// the record has the t_eff of the file, and the store hears of it when it is in the log
    #[tokio::test]
    async fn the_log_begins_at_the_file_and_has_its_t_eff() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
        let syncs = node.wal.syncs();
        let mut answer = asks(&mut node, 6, 105);
        assert_eq!(node.core.base(), 0, "before the end of the batch");
        answer.try_recv().unwrap_err();
        node.flush().unwrap();
        assert_eq!(answer.try_recv().unwrap(), Ok(()));
        assert!(node.wal.syncs() > syncs);
        assert_eq!((node.core.base(), node.core.base_t_eff()), (6, Some(105)));
        assert_eq!(node.core.decided(6).count(), 4);
        // once more, and at a file below it: there is nothing to do
        for (to, t_eff) in [(6, 105), (4, 103)] {
            assert_eq!(cut(&mut node, to, t_eff), Ok(()));
            assert_eq!(node.core.base(), 6);
        }
        node.publish();
        assert_eq!(node.status.bases.read().first_slot, 6);
        // the bytes of the record that a start reads
        let log = std::fs::read(node.config.wal_dir.join("log/0000000000000000.seg")).unwrap();
        let record = WalRecord::Base {
            base: 6,
            t_eff: Some(105),
            config: None,
        };
        let record = postcard::to_allocvec(&record).unwrap();
        assert!(log.windows(record.len()).any(|bytes| bytes == record));
    }

    /// C8, LL5: each of these would drop slots that somebody still needs, or end the node
    #[tokio::test]
    async fn a_log_that_somebody_still_needs_is_not_cut() {
        type Change = fn(&mut Node);
        let cases: [(&str, Change, u64, NoCut); 7] = [
            (
                "above the applied slot",
                |node| node.applied = Some(4),
                105,
                NoCut::NotApplied,
            ),
            (
                "a store in recovery",
                |node| node.store(StoreEvent::Recovering).unwrap(),
                105,
                NoCut::NotApplied,
            ),
            (
                "an open of a store that waits",
                |node| {
                    node.store(StoreEvent::Waiting).unwrap();
                    node.looks.push((Vec::new(), oneshot::channel().0));
                },
                105,
                NoCut::NotApplied,
            ),
            (
                "an open that asks",
                |node| node.looks.push((Vec::new(), oneshot::channel().0)),
                105,
                NoCut::NotApplied,
            ),
            (
                "a store with a start",
                |node| node.start_at = Some((4, 103, oneshot::channel().0)),
                105,
                NoCut::NotApplied,
            ),
            (
                "a peer that came after the choice",
                |node| node.status.donor.sent(1, 4, 5),
                105,
                NoCut::Held,
            ),
            (
                "a file of another history",
                |_| {},
                106,
                NoCut::OtherHistory,
            ),
        ];
        for (case, change, t_eff, why) in cases {
            let dir = tempfile::tempdir().unwrap();
            let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
            change(&mut node);
            assert_eq!(cut(&mut node, 6, t_eff), Err(why), "{case}");
            assert_eq!(node.core.base(), 0, "{case}");
        }

        // a store that waits has no log and applies nothing: the cursor is the limit (C12, adopt)
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
        node.store(StoreEvent::Waiting).unwrap();
        assert_eq!(cut(&mut node, 10, 109), Ok(()));
        assert_eq!(node.core.base(), 10);

        // a log that is given up gets no record, so its base does not move either
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
        let mut answer = asks(&mut node, 6, 105);
        let why = Why::Votes { had: 4, seen: 8 };
        node.stop_voting(PeerRecord::RolledBack { peer: 1, why });
        node.flush().unwrap();
        answer.try_recv().unwrap_err();
        assert_eq!(node.core.base(), 0);
    }

    /// C5: the file has the table of its slot, a pending ring with it, and a file with another table is of
    /// another history. what the cut leaves gives the same table again
    #[tokio::test]
    async fn a_cut_keeps_the_table_of_its_slot() {
        let mut values: Vec<_> = (0..10).map(entry).collect();
        let addr = "127.0.0.1:1".to_owned();
        values[2] = change(0, Op::SetAddr { id: 1, addr });
        values[4] = change(1, Op::Remove { id: 2 });
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, values, 8).await;
        let mut at = Vec::new();
        for slot in [2, 6] {
            let (reply, mut answer) = oneshot::channel();
            node.store(StoreEvent::ConfigAt { slot, reply }).unwrap();
            at.push(answer.try_recv().unwrap());
        }
        let epochs = |config: &ConfigBase| {
            let pending = config.pending.as_ref().map(|state| state.epoch);
            (config.at, config.current.epoch, pending)
        };
        assert_eq!(
            (epochs(&at[0]), epochs(&at[1])),
            ((2, 0, None), (6, 1, Some(2)))
        );

        let mut others = [at[1].clone(), at[1].clone()];
        others[0].pending = None;
        others[1].current = at[0].current.clone();
        for other in others {
            let mut answer = asks_for(&mut node, other, 105);
            node.flush().unwrap();
            assert_eq!(answer.try_recv().unwrap(), Err(NoCut::OtherHistory));
            assert_eq!(node.core.base(), 0);
        }
        assert_eq!(cut(&mut node, 6, 105), Ok(()));
        assert_eq!(
            (node.core.base(), node.core.config_at(6)),
            (6, at[1].clone())
        );
        let config = core_config(&node.config, 7);
        let (head, states, open) = node.core.checkpoint();
        let again = Core::recover(config, Some((head, states)), open);
        assert_eq!(again.config_at(6), at[1]);
    }

    /// each segment takes a sync, and the peers wait for the actor meanwhile. so one goes in a batch, the first one
    /// in that of the record, and the store hears of the cut when the last one is gone
    #[tokio::test]
    async fn the_segments_go_one_in_a_batch() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
        for _ in 0..3 {
            node.journal.is_full();
            node.flush().unwrap();
        }
        let log = node.config.wal_dir.join("log");
        let segments = || {
            let names = std::fs::read_dir(&log).unwrap().map(|e| e.unwrap().path());
            names
                .filter(|path| path.extension().is_some_and(|e| e == "seg"))
                .count()
        };
        assert_eq!(segments(), 4);
        let mut answer = asks(&mut node, 6, 105);
        for left in [3, 2] {
            node.flush().unwrap();
            assert_eq!((node.core.base(), segments()), (6, left));
            answer.try_recv().unwrap_err();
        }
        node.flush().unwrap();
        assert_eq!((answer.try_recv().unwrap(), segments()), (Ok(()), 1));
        node.flush().unwrap();
        assert_eq!(segments(), 1);
    }

    /// C8: the actor stands still for the time of one cut. run by hand in a release build:
    /// cargo test --release -p valkeyraft-server --lib -- --ignored a_cut_of_a_million_slots
    #[tokio::test]
    #[ignore = "a measurement"]
    async fn a_cut_of_a_million_slots_holds_the_actor_for_milliseconds() {
        const SLOTS: Slot = 1_000_000;
        let dir = tempfile::tempdir().unwrap();
        let values = (0..SLOTS + 100_000).map(entry).collect();
        let mut node = node_with(&dir, values, SLOTS).await;
        let mut answer = asks(&mut node, SLOTS, 99 + SLOTS);
        let begun = Instant::now();
        let told = node.cut_log().unwrap();
        let held = begun.elapsed();
        told.tell();
        let begun = Instant::now();
        node.flush().unwrap();
        println!(
            "the cut {held:?}, and the rest of the batch with its sync {:?}",
            begun.elapsed()
        );
        assert_eq!(answer.try_recv().unwrap(), Ok(()));
        assert!(held.as_millis() < 10, "{held:?}");
    }
}
