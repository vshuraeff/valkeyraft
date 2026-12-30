use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{mpsc, oneshot};
use valkeyraft_cmd::Command;
use valkeyraft_core::config::ConfigBase;
use valkeyraft_core::{Heartbeat, Msg, Output, Skip, WalRecord};
use valkeyraft_proto::{EntryId, EntryKind, Mode, NodeId, Slot, Value};

use super::super::wal::{self, persist};
use super::*;
use crate::api::{Request, StoreEvent, StoreRequest};
use crate::auth::Acl;
use crate::config::Config;
use crate::failpoints::Failpoints;
use crate::status::Status;
use crate::transport::Arrival;
use crate::wal::tests::until_free;

const OK: &[u8] = b"+OK\r\n";

struct Harness {
    node: Node,
    store: mpsc::UnboundedReceiver<StoreRequest>,
    _dir: tempfile::TempDir,
}

/// node `id` of 3 with silent links, ready as soon as it hears both peers. its clock moves only with the
/// sleeps of the test from here on: no lease ends while a busy disk keeps a write to the WAL waiting
async fn harness(id: u8) -> Harness {
    harness_after(id, &[]).await
}

/// the same with these records in its log
async fn harness_after(id: u8, records: &[Output]) -> Harness {
    harness_of(id, records, "", "").await
}

/// `keys`: more lines for the node, `last`: and for member 2
async fn harness_of(id: u8, records: &[Output], keys: &str, last: &str) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let members: String = (0..3)
        .map(|peer| format!("[[members]]\nid = {peer}\naddr = \"127.0.0.1:1\"\n"))
        .chain([last.to_owned()])
        .collect();
    let mut config = Config::parse(&format!(
        "cluster_name = \"test\"\nnode_id = {id}\nclient_addr = \"127.0.0.1:7000\"\npeer_addr = \"127.0.0.1:7100\"\n\
         backend_addr = \"127.0.0.1:6380\"\nwal_dir = {:?}\nheartbeat_ms = 30\nsuspect_ms = 100\nlease_ms = 400\n{keys}{members}",
        dir.path().display().to_string()
    ))
    .unwrap();
    config.peer_addr = "127.0.0.1:0".into();
    let (mut wal, _, _) = wal::open(&config, &Status::new(&config)).unwrap();
    persist(&mut wal, records).unwrap();
    drop(wal);
    until_free(&config.wal_dir);
    let (to_store, store) = mpsc::unbounded_channel();
    let points = Arc::new(Failpoints::new(false));
    // what a peer said of its clock counts for a lease of real time, and the disk can hold an entry up for longer
    let long = Config {
        lease_ms: 60_000,
        ..config.clone()
    };
    let status = Arc::new(Status::new(&long));
    let node = Node::open(config, to_store, points, Arc::new(Acl::open()), status)
        .await
        .unwrap();
    tokio::time::pause();
    Harness {
        node,
        store,
        _dir: dir,
    }
}

impl Harness {
    fn hear(&mut self, peers: &[NodeId]) {
        self.hear_ways(peers, &[]);
    }

    /// `ways`: those of them that give way
    fn hear_ways(&mut self, peers: &[NodeId], ways: &[NodeId]) {
        let now = self.node.now_ms();
        let beat = |peer: NodeId| {
            Msg::Heartbeat(Heartbeat {
                uid: peer.into(),
                witness: true,
                joined: true,
                fence: Some(0),
                born: true,
                wall_ms: crate::node::wall_ms(),
                gives_way: ways.contains(&peer),
                ..Heartbeat::default()
            })
        };
        let beats: Vec<_> = peers.iter().map(|&peer| (peer, beat(peer))).collect();
        if self.node.core.fence().is_none() {
            super::super::tests::joins(&mut self.node, &beats);
        }
        for (peer, beat) in beats {
            self.node.peer_message(now, Arrival::now(), peer, 0, beat);
        }
        self.step();
    }

    /// one turn of the actor loop without its queues
    fn step(&mut self) {
        self.node.core.tick(self.node.now_ms());
        self.node.collect_outputs();
        self.node.flush().unwrap();
        self.node.refresh_readiness();
        self.node.finish_waiters(false);
    }

    fn turn(&mut self) -> bool {
        self.turn_after(0)
    }

    fn turn_after(&mut self, failed_passes: u32) -> bool {
        let (reply, mut answer) = oneshot::channel();
        let request = Request::ReapTurn {
            failed_passes,
            reply,
        };
        self.node.client(request).unwrap();
        answer.try_recv().unwrap()
    }

    fn submit(&mut self, db: u8, keys: &[&'static str]) -> oneshot::Receiver<Bytes> {
        self.propose(db, Mode::Quorum, EntryKind::Reap, keys).0
    }

    /// the reply of an entry of one command, and whether the node sent it ahead of the apply
    fn propose(
        &mut self,
        db: u8,
        mode: Mode,
        kind: EntryKind,
        words: &[&'static str],
    ) -> (oneshot::Receiver<Bytes>, Arc<AtomicBool>) {
        let (reply, response) = oneshot::channel();
        let (applied, _) = oneshot::channel();
        let early = Arc::new(AtomicBool::new(false));
        let words = words.iter().map(|w| Bytes::from_static(w.as_bytes()));
        self.node
            .client(Request::Submit {
                db,
                resp3: false,
                mode,
                kind,
                commands: vec![Command::Plain(words.collect())],
                watch: Vec::new(),
                reply,
                applied,
                registration: None,
                read_admission: None,
                early: early.clone(),
                retry_eval: None,
                boundary: None,
                candidates: Default::default(),
            })
            .unwrap();
        self.step();
        (response, early)
    }

    /// peer 1 accepts every slot of this node that was proposed, peers skip theirs, and the store
    /// reports each delivery applied with `reply`
    fn decide(&mut self, t_eff: u64, reply: &'static [u8]) -> Vec<valkeyraft_proto::SharedEntry> {
        let now = self.node.now_ms();
        let owners = self.node.core.table().0.owners().count() as u64;
        for slot in (0..=self.node.core.max_seen().unwrap()).filter(|slot| slot % owners == 0) {
            for peer in [1, 2] {
                let accepted = Msg::Accepted {
                    slot,
                    ballot: valkeyraft_core::Ballot::implicit(0),
                    skip: Skip::new(0, slot + 3),
                };
                self.node.core.on_message(now, peer, accepted);
            }
        }
        self.step();
        let mut entries = Vec::new();
        while let Ok(StoreRequest::Apply(deliveries)) = self.store.try_recv() {
            for delivery in deliveries {
                let entry = match delivery.value {
                    Value::Entry(entry) => Some(entry),
                    _ => None,
                };
                let replies = vec![Bytes::from_static(reply)];
                self.node
                    .store(StoreEvent::Applied {
                        slot: delivery.slot,
                        id: entry.as_ref().map(|entry| entry.id),
                        replies: Some(AppliedReplies::Backend(replies)),
                        t_eff,
                    })
                    .unwrap();
                entries.extend(entry);
            }
        }
        self.step();
        entries
    }
}

fn answer(response: &mut oneshot::Receiver<Bytes>) -> Bytes {
    response.try_recv().expect("answered")
}

/// B8: a node reaps when it is ready and holds the lowest id of its view; a partition takes the turn
/// away, the death of the lower node gives it
#[tokio::test]
async fn the_lowest_ready_node_of_the_view_reaps() {
    let mut h = harness(0).await;
    h.hear(&[1, 2]);
    assert!(!h.turn(), "the backend is not verified yet");
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    assert!(h.turn());
    h.node.store(StoreEvent::Recovering).unwrap();
    assert!(!h.turn(), "the backend is being reopened");
    assert_eq!(&answer(&mut h.submit(0, &["k"]))[..], crate::api::LOADING);
    h.node.store(StoreEvent::Recovered).unwrap();
    assert!(h.turn());
    h.node.store(StoreEvent::Waiting).unwrap();
    assert!(!h.turn(), "the backend is kept for the log");
    assert_eq!(&answer(&mut h.submit(0, &["k"]))[..], crate::api::LOADING);
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    assert!(h.turn());
    tokio::time::sleep(std::time::Duration::from_millis(450)).await;
    assert!(!h.turn(), "no quorum");
    assert_eq!(&answer(&mut h.submit(0, &["k"]))[..], crate::api::FENCED);

    tokio::time::resume();
    let mut h = harness(1).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[0, 2]);
    assert!(h.node.ready_once && !h.turn(), "node 0 is in the view");
    assert_eq!(&answer(&mut h.submit(0, &["k"]))[..], NOT_REAPING);
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    h.hear(&[2]);
    assert!(h.turn(), "node 0 left the view");
    h.hear(&[0]);
    assert!(!h.turn(), "node 0 is back");
}

/// B8, R17: a reap entry of a node that gives way would pay for the slots that it passes
#[tokio::test]
async fn a_node_that_gives_way_reaps_only_when_no_other_one_can() {
    let mut far = harness_of(0, &[], "give_way = true\n", "").await;
    far.node.store(StoreEvent::Online { marker: None }).unwrap();
    for (ways, turn) in [
        (&[][..], false),
        (&[1], false),
        (&[2], false),
        (&[1, 2], true),
        (&[2], false),
    ] {
        far.hear_ways(&[1, 2], ways);
        assert_eq!(far.turn(), turn, "{ways:?}");
        assert_eq!(far.node.reap_refusal(0).is_none(), turn);
    }
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    far.hear_ways(&[2], &[2]);
    assert!(far.turn(), "node 1 left the view");

    tokio::time::resume();
    let mut near = harness(1).await;
    near.node
        .store(StoreEvent::Online { marker: None })
        .unwrap();
    for (ways, turn) in [
        (&[][..], false),
        (&[0], true),
        (&[0, 2], true),
        (&[2], false),
    ] {
        near.hear_ways(&[0, 2], ways);
        assert_eq!(near.turn(), turn, "{ways:?}");
    }
}

/// node 1 has started again without the key, and node 0 has only its old word: both take themselves for the one that
/// reaps. both propose the same key, and "the guard makes the second entry a no-op" (B8). the next heartbeat ends it
#[tokio::test]
async fn two_nodes_reap_at_once_until_the_next_heartbeat() {
    let mut far = harness_of(0, &[], "give_way = true\n", "").await;
    tokio::time::resume();
    let mut near = harness(1).await;
    for h in [&mut far, &mut near] {
        h.node.store(StoreEvent::Online { marker: None }).unwrap();
    }
    near.hear_ways(&[0, 2], &[0, 2]);
    far.hear_ways(&[1, 2], &[1, 2]);
    assert!(near.turn() && far.turn());
    let mut answers = [near.submit(3, &["k"]), far.submit(3, &["k"])];
    for answer in &mut answers {
        assert!(answer.try_recv().is_err(), "proposed");
    }

    far.hear_ways(&[1, 2], &[2]);
    assert!(near.turn() && !far.turn());
    assert_eq!(&answer(&mut far.submit(4, &["k"]))[..], NOT_REAPING);
    // the entry that is on its way ends as each other one
    let entries = far.decide(1000, b"*0\r\n");
    assert_eq!(entries.len(), 1);
    assert_eq!(
        (entries[0].kind, &entries[0].keys[..]),
        (EntryKind::Reap, &["k".into()][..])
    );
    assert_eq!(&answer(&mut answers[1])[..], OK);
    assert!(far.node.reaps.under_way.is_empty() && far.node.reaps.keys == 0);
}

/// A9, A13: the node learns the time of the marker it resumed at only when that slot is applied here,
/// so it proposes nothing before
#[tokio::test]
async fn nothing_is_proposed_before_the_slot_of_the_marker_is_applied() {
    let mut h = harness(0).await;
    h.node
        .store(StoreEvent::Online { marker: Some(0) })
        .unwrap();
    h.hear(&[1, 2]);
    assert_eq!(&answer(&mut h.submit(0, &["k"]))[..], crate::api::LOADING);
    h.node.applied = Some(0);
    h.hear(&[1, 2]);
    assert!(h.submit(0, &["k"]).try_recv().is_err(), "proposed");
}

/// one Reap entry per database is under way until it is applied here; its waiter's answer (a lost
/// quorum) does not free the database, the apply does, so entries never pile up and never block
/// for ever. the apply's deadlines give the metrics, and an entry of an earlier process gives none
#[tokio::test]
async fn one_reap_entry_per_database_is_under_way_until_applied() {
    let mut h = harness(0).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    let mut first = h.submit(3, &["b", "a", "b"]);
    assert!(first.try_recv().is_err(), "waits for its apply");
    assert_eq!(&answer(&mut h.submit(3, &["c"]))[..], UNDER_WAY);
    let mut other = h.submit(4, &["c"]);
    assert!(other.try_recv().is_err(), "another database is free");

    tokio::time::sleep(std::time::Duration::from_millis(450)).await;
    h.step();
    assert_eq!(&answer(&mut first)[..], crate::api::FENCED);
    h.hear(&[1, 2]);
    assert_eq!(&answer(&mut h.submit(3, &["c"]))[..], UNDER_WAY);

    let entries = h.decide(1000, b"*2\r\n:900\r\n:0\r\n");
    assert_eq!(entries.len(), 2);
    assert_eq!((entries[0].db, entries[0].kind), (3, EntryKind::Reap));
    assert_eq!(entries[0].keys, ["a", "b"].map(Bytes::from));
    assert!(entries[0].cmds.is_empty() && entries[0].touches.is_empty());
    assert_eq!(h.node.reaps.keys, 4);
    assert_eq!(h.node.reaps.latencies, [100, 1000, 100, 1000]);
    assert!(h.node.reaps.under_way.is_empty());
    let mut again = h.submit(3, &["c"]);
    h.decide(1000, b"*0\r\n");
    assert_eq!(&answer(&mut again)[..], OK);
    assert_eq!(h.node.reaps.keys, 4, "nothing was due");

    let foreign = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    let replies = AppliedReplies::Backend(vec![Bytes::from_static(b"*1\r\n:1\r\n")]);
    h.node.reaps.applied(foreign, Some(&replies), 1000);
    assert_eq!(h.node.reaps.keys, 4);
}

/// the store has a start and works again. the deliveries of the log that it gets
fn starts(h: &mut Harness, next: Slot) -> Vec<crate::api::Delivery> {
    let (log, mut given) = oneshot::channel();
    let t_eff = 1000;
    h.node
        .store(StoreEvent::Started { next, t_eff, log })
        .unwrap();
    h.step();
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    assert!(h.turn());
    given.try_recv().unwrap()
}

/// B8, C9: a lost quorum has answered the waiter, and then a base file passes the slot of its entry. the core has
/// dropped it without a word, so its database is free. one that is not below the file, and one without a slot, the
/// core still proposes
#[tokio::test]
async fn an_install_frees_the_database_of_an_entry_that_it_passes() {
    let mut h = harness(0).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    let mut waiters = [h.submit(3, &["a"]), h.submit(4, &["b"])];
    let slots: Vec<_> = h.node.pending.values().map(|p| p.slot).collect();
    assert_eq!(slots, [Some(0), Some(3)]);
    let unplaced = EntryId {
        origin: 0,
        incarnation: h.node.incarnation,
        seq: 99,
    };
    h.node.reaps.proposed(unplaced, 5);
    tokio::time::sleep(std::time::Duration::from_millis(450)).await;
    h.step();
    for waiter in &mut waiters {
        assert_eq!(&answer(waiter)[..], crate::api::FENCED);
    }
    assert!(h.node.pending.is_empty());

    h.node.store(StoreEvent::Recovering).unwrap();
    let config = ConfigBase {
        at: 3,
        ..h.node.core.config_at(0)
    };
    let (reply, mut installed) = oneshot::channel();
    h.node
        .store(StoreEvent::Install {
            config: Box::new(config),
            t_eff: 1000,
            reply,
        })
        .unwrap();
    h.step();
    assert!(installed.try_recv().unwrap());
    assert_eq!(h.node.core.base(), 3);
    assert!(starts(&mut h, 3).is_empty());
    while h.store.try_recv().is_ok() {}

    let mut next = h.submit(3, &["a"]);
    assert_eq!(next.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    for db in [4, 5] {
        assert_eq!(&answer(&mut h.submit(db, &["b"]))[..], UNDER_WAY, "{db}");
    }
    let dbs: Vec<_> = h.decide(1000, b"*0\r\n").iter().map(|e| e.db).collect();
    assert_eq!(dbs, [4, 3]);
    assert_eq!(&answer(&mut next)[..], OK);
    assert!(h.submit(4, &["b"]).try_recv().is_err(), "proposed");
}

/// the same at a load: the store starts above the slot, so nothing reports its apply. one at or above the start is
/// under way through the wait of the store and until its apply, though its waiter was answered
#[tokio::test]
async fn a_start_of_the_store_frees_the_databases_below_it_only() {
    let mut h = harness(0).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    let mut below = h.submit(3, &["a"]);
    tokio::time::sleep(std::time::Duration::from_millis(450)).await;
    h.step();
    assert_eq!(&answer(&mut below)[..], crate::api::FENCED);
    h.hear(&[1, 2]);
    let mut above = h.submit(4, &["b"]);
    h.node.store(StoreEvent::Waiting).unwrap();
    assert_eq!(&answer(&mut above)[..], super::super::REPLY_LOST);
    assert!(h.decide(1000, OK).is_empty(), "the store has no start");

    let given = starts(&mut h, 3);
    let mut next = h.submit(3, &["a"]);
    assert_eq!(next.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    let mut again = h.submit(4, &["b"]);
    assert_eq!(again.try_recv().as_deref(), Ok(UNDER_WAY));
    for delivery in given {
        let id = match &delivery.value {
            Value::Entry(entry) => Some(entry.id),
            _ => None,
        };
        let replies = Some(AppliedReplies::Backend(vec![Bytes::from_static(
            b"*1\r\n:900\r\n",
        )]));
        let slot = delivery.slot;
        h.node
            .store(StoreEvent::Applied {
                slot,
                id,
                replies,
                t_eff: 1000,
            })
            .unwrap();
    }
    assert_eq!(h.node.reaps.keys, 1);
    assert!(h.submit(4, &["b"]).try_recv().is_err(), "proposed");
}

/// RING INFO shows how many passes in a row failed, as the reaper last said
#[tokio::test]
async fn ring_info_shows_failed_passes() {
    let mut h = harness(0).await;
    for failed in [7, 0] {
        h.turn_after(failed);
        let info = String::from_utf8(h.node.info().to_vec()).unwrap();
        let line = format!("\r\nreap_failed_passes:{failed}\r\n");
        assert!(info.contains(&line), "{info}");
    }
}

/// an entry the core refuses (it settles the slots of its previous life first) frees its database
#[tokio::test]
async fn a_refused_entry_frees_its_database() {
    let life = [
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Reserved(9),
    ];
    let [joined, born, reserved] = life.map(Output::Persist);
    let life = [Output::Lineage([1; 16]), joined, born, reserved];
    let mut h = harness_after(0, &life).await;
    h.node.backend_online = true;
    h.node.ready_once = true;
    h.hear(&[1]);
    assert_eq!(&answer(&mut h.submit(0, &["k"]))[..], crate::api::LOADING);
    assert!(h.node.reaps.under_way.is_empty());
}

/// A13: a node whose clock is behind log time within max_skew_ms still proposes, stamped with log
/// time; beyond it the entry is refused like any write
#[tokio::test]
async fn a_clock_within_the_skew_is_admitted() {
    let mut h = harness(0).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    let ahead = crate::node::wall_ms() + h.node.config.max_skew_ms - 500;
    h.node.t_eff = ahead;
    let mut response = h.submit(0, &["k"]);
    assert_eq!(h.decide(ahead, b"*0\r\n")[0].ts_ms, ahead);
    assert_eq!(&answer(&mut response)[..], OK);
    h.node.t_eff = ahead + 10_000;
    assert!(answer(&mut h.submit(0, &["k"])).starts_with(b"-ERR local clock is behind"));
    assert!(h.node.reaps.under_way.is_empty());
}

#[tokio::test]
async fn a_clock_jump_refuses_reap_turns_and_entries_then_recovers_with_one_read() {
    let mut h = harness(0).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    assert!(h.turn());

    h.node.status.wall.set_offset(86_400_000);
    assert!(!h.turn());
    let mut refused = h.submit(0, &["k"]);
    assert_eq!(
        &answer(&mut refused)[..],
        b"-ERR local clock is ahead of the cluster\r\n"
    );
    assert_eq!(h.node.status.clock_ahead.get(), 1);
    assert!(h.node.reaps.under_way.is_empty());

    h.node.status.wall.set_offset(0);
    assert!(h.turn());
    let reads = h.node.status.wall_reads.get();
    let before = crate::node::wall_ms();
    let mut response = h.submit(0, &["k"]);
    let after = crate::node::wall_ms();
    assert_eq!(h.node.status.wall_reads.get(), reads + 1);
    let entries = h.decide(after, b"*0\r\n");
    assert!((before..=after).contains(&entries[0].ts_ms));
    assert_eq!(&answer(&mut response)[..], OK);
}

/// A1: the node says with an early +OK that it is one. in async mode too a command with a reply of its
/// own is answered by its apply
#[tokio::test]
async fn an_early_ok_is_told_from_the_reply_of_an_apply() {
    let mut h = harness(0).await;
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    for (mode, words, sent_early) in [
        (Mode::Async, ["SET", "k", "1"].as_slice(), true),
        (Mode::Async, &["INCR", "k"], false),
        (Mode::Quorum, &["SET", "k", "1"], false),
    ] {
        let (mut reply, early) = h.propose(0, mode, EntryKind::Cmd, words);
        assert_eq!(reply.try_recv().is_ok(), sent_early, "{mode:?} {words:?}");
        h.decide(0, OK);
        assert_eq!(early.load(Ordering::Relaxed), sent_early);
        assert!(sent_early || &answer(&mut reply)[..] == OK);
    }
}

/// the log of the arbiter is full: nothing new gets to the core, and what is there goes on. the word of the arbiter
/// alone begins and ends that
#[tokio::test]
async fn a_full_arbiter_stops_what_a_master_would_propose() {
    use crate::api::{BlockRequest, LOG_FULL, NOT_PROPOSED};
    use valkeyraft_core::Hold;

    let mut h = harness_of(0, &[], "", "role = \"arbiter\"\n").await;
    h.hear(&[1, 2]);
    h.node.store(StoreEvent::Online { marker: None }).unwrap();
    h.hear(&[1, 2]);
    let says = |h: &mut Harness, hold, hears: Vec<(NodeId, u8)>| {
        let word = Heartbeat {
            uid: 2,
            witness: true,
            joined: true,
            fence: Some(0),
            born: true,
            hold,
            hears,
            wall_ms: crate::node::wall_ms(),
            ..Heartbeat::default()
        };
        let now = h.node.now_ms();
        h.node
            .peer_message(now, Arrival::now(), 2, 0, Msg::Heartbeat(word));
        h.step();
        h.node.publish();
    };
    let check = |h: &mut Harness, write: bool| {
        let (reply, mut answer) = oneshot::channel();
        let request = match write {
            true => Request::CheckWrite(reply),
            false => Request::Check(reply),
        };
        h.node.client(request).unwrap();
        answer.try_recv().unwrap()
    };
    let set = |h: &mut Harness| {
        h.propose(0, Mode::Quorum, EntryKind::Cmd, &["SET", "k", "v"])
            .0
    };
    assert!(h.turn() && check(&mut h, true) == OK);
    let mut before = set(&mut h);
    let mut other = set(&mut h);

    says(&mut h, Hold::Arbiter, Vec::new());
    let sequence = h.node.sequence;
    for kind in [EntryKind::Cmd, EntryKind::Barrier] {
        let words: &[&str] = if kind == EntryKind::Cmd {
            &["PFCOUNT", "k"]
        } else {
            &[]
        };
        for mode in [Mode::Async, Mode::Quorum] {
            let (mut refused, early) = h.propose(0, mode, kind, words);
            assert_eq!(answer(&mut refused), LOG_FULL, "{words:?}");
            assert!(!early.load(Ordering::Relaxed));
        }
    }
    assert_eq!(h.node.sequence, sequence, "no entry was made");
    assert_eq!(
        (check(&mut h, true), check(&mut h, false)),
        (LOG_FULL.into(), OK.into())
    );
    // one that waits hears nothing of it and tries again
    let (reply, mut popped) = oneshot::channel();
    let pop = BlockRequest::Pop {
        id: 1,
        judged: h.node.acl.generation(),
        ahead: Vec::new(),
        deadline: None,
        db: 0,
        resp3: false,
        mode: Mode::Quorum,
        command: Command::Plain(["LPOP", "list"].map(Bytes::from).to_vec()),
        boundary: None,
        start: oneshot::channel().0,
        reply,
        applied: oneshot::channel().0,
    };
    h.node.client(Request::Blocking(pop)).unwrap();
    assert_eq!(answer(&mut popped), NOT_PROPOSED);
    assert!(!h.turn(), "the reaps wait");
    assert_eq!(answer(&mut h.submit(0, &["k"])), NOT_REAPING);
    assert_eq!(
        h.node.status.brake.refused.get(),
        5,
        "the reap is no client"
    );
    assert!(before.try_recv().is_err(), "it still waits");
    let shown: serde_json::Value = serde_json::from_str(&h.node.status.json()).unwrap();
    assert_eq!(shown["write_hold"], "arbiter_log_full");
    assert!(
        shown["write_hold_seconds"].is_number() && shown["ready"] == true,
        "{shown:#}"
    );
    let info = String::from_utf8(h.node.info().to_vec()).unwrap();
    for line in [
        "write_hold:arbiter_log_full\r\n",
        "write_hold_refused_total:5\r\n",
        "quorum_apart:none\r\n",
    ] {
        assert!(info.contains(line), "{line} {info}");
    }
    h.decide(1, OK);
    assert_eq!(
        (answer(&mut before), answer(&mut other)),
        (OK.into(), OK.into())
    );

    says(&mut h, Hold::None, Vec::new());
    assert!(h.turn() && check(&mut h, true) == OK);
    let mut after = set(&mut h);
    h.decide(2, OK);
    assert_eq!(answer(&mut after), OK);

    // the core refuses an entry that it never saw, should the node have let it pass. the write before it goes on
    let mut goes_on = set(&mut h);
    says(&mut h, Hold::Arbiter, Vec::new());
    h.node.sequence += 1;
    let id = EntryId {
        origin: 0,
        incarnation: h.node.incarnation,
        seq: h.node.sequence,
    };
    let words = ["SET", "k", "v"].map(Bytes::from).to_vec();
    let (entry, plan) = crate::proposal::prepare(
        id,
        crate::node::wall_ms(),
        0,
        Mode::Quorum,
        EntryKind::Cmd,
        vec![Command::Plain(words)],
    )
    .ok()
    .unwrap();
    let (reply, mut late) = oneshot::channel();
    let record = crate::node::Pending {
        reply: Some(reply),
        applied: None,
        plan,
        early: None,
        retry_eval: None,
        full: false,
        resp3: false,
        boundary: None,
        registration: None,
        proposed_at: None,
        write_started: None,
        slot: None,
        chosen: false,
        local_reply: None,
        syncs_at: 0,
        accept_held: false,
        decision_held: false,
        pop: None,
    };
    h.node.pending.insert(id, record);
    h.node.core.propose(h.node.now_ms(), entry);
    h.step();
    assert_eq!(answer(&mut late), LOG_FULL);
    assert_eq!(h.node.status.brake.refused.get(), 6);
    assert_eq!(h.node.pending.len(), 1, "only that one is over");
    h.decide(3, OK);
    assert_eq!(answer(&mut goes_on), OK);

    // the link to node 1 is down, and the arbiter hears it
    let apart = |h: &Harness| {
        let shown: serde_json::Value = serde_json::from_str(&h.node.status.json()).unwrap();
        (
            shown["quorum_apart"].clone(),
            shown["quorum_apart_seconds"].is_number(),
        )
    };
    assert_eq!(apart(&h), (serde_json::Value::Null, false));
    tokio::time::advance(std::time::Duration::from_millis(200)).await;
    says(&mut h, Hold::None, vec![(1, 3)]);
    assert_eq!(apart(&h), ("1".into(), true));
    h.hear(&[1, 2]);
    h.node.publish();
    assert_eq!(apart(&h), (serde_json::Value::Null, false));

    // the way out: node 1 is lost, and its removal gets a slot during the hold
    tokio::time::advance(std::time::Duration::from_millis(200)).await;
    says(&mut h, Hold::Arbiter, Vec::new());
    assert_eq!(check(&mut h, true), LOG_FULL);
    let last = h.node.core.max_seen();
    let (reply, mut end) = oneshot::channel();
    let op = valkeyraft_proto::Op::Remove { id: 1 };
    h.node.client(Request::Change { op, reply }).unwrap();
    h.step();
    assert!(end.try_recv().is_err(), "it is on its way");
    assert!(h.node.core.max_seen() > last, "{last:?}");
}
