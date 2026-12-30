use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use valkeyraft_core::config::{Base, Birth, ConfigBase, ConfigState, First, LEAD, Role, Void};
use valkeyraft_core::peers::Why;
use valkeyraft_core::{ConfigRefusal, CoreConfig, LeaveRefusal, WalRecord};
use valkeyraft_proto::{Kind, NO_NODE, Op};

use super::super::tests::{
    accept_peer, asked, bad_wal, change, heartbeat, install_next_link, joins, meets, next_event,
    open, peer_test_config, send_msg, serves, serving_node, welcome_as,
};
use super::*;
use crate::api::{ChangeEnd, ENDED, ReadBatch};
use crate::config::Fsync;
use crate::hello::{Facts, Hello};
use crate::status::Reason;
use crate::testing::WAIT;
use crate::wal::power::Disk;
use crate::wal::tests::until_free;

fn shown(node: &mut Node) -> serde_json::Value {
    node.publish();
    serde_json::from_str(&node.status.json()).unwrap()
}

/// the node learns from peer 1 what its first open slot holds, and ends the batch
fn learns(node: &mut Node, value: Value) {
    let entries = Msg::Entries {
        entries: vec![(node.core.cursor(), value)],
        noops: Vec::new(),
    };
    node.core.on_message(node.now_ms(), 1, entries);
    node.collect_outputs();
    node.flush().unwrap();
}

/// peer 1 answers the next hello of the node with this, and the node has it in its queue
async fn refuse_next(node: &mut Node, listener: &TcpListener, refusal: Refusal) {
    let (mut link, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    hello::read(&mut link).await.unwrap();
    hello::write(&mut link, &Hello::refused(&refusal))
        .await
        .unwrap();
    let event = next_event(node).await;
    assert!(matches!(event, PeerEvent::Refused { peer: 1, .. }));
    node.peer(event).unwrap();
}

/// what the node left on this link: whole frames, and at the end the reason for which it gave the link up
async fn last_word(link: &mut TcpStream) -> (String, Facts) {
    let mut rest = Vec::new();
    timeout(WAIT, link.read_to_end(&mut rest))
        .await
        .expect("the link closes")
        .unwrap();
    let at = rest.windows(4).position(|bytes| bytes == b"VRP8");
    match hello::decode(&rest[at.expect("a last word")..]).unwrap() {
        Hello::Refused {
            reason,
            facts,
            detail,
        } => {
            let named = detail.ends_with("the id belongs to uid 0000000000000001");
            assert_eq!(named, reason == "lost_log", "{detail}");
            (reason, facts)
        }
        other => panic!("{other:?}"),
    }
}

/// a12: the core says `Joined` and `Born` before they are written. no hello, no heartbeat and no answer to a
/// client may, whatever `fsync` is, and a power loss takes nothing back of what they said
#[tokio::test]
async fn the_node_says_of_its_log_only_what_is_on_the_disk() {
    let disk = Disk::start();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = peer_test_config(&disk, &peer).await;
    config.fsync = Fsync::Never;
    let mut node = open(config.clone()).await;
    node.store(StoreEvent::Online { marker: None }).unwrap();
    let says = |node: &Node| {
        let head = node.head.borrow();
        let fence = head.progress.fence.unwrap().is_some();
        assert_eq!(head.epoch.is_some(), head.digest.is_some());
        [
            head.joined,
            head.lineage.is_some(),
            head.digest.is_some(),
            fence,
            head.born,
        ]
    };
    let synced = |node: &mut Node| {
        let syncs = node.wal.syncs();
        node.flush().unwrap();
        node.wal.syncs() - syncs
    };
    assert_eq!(says(&node), [false; 5]);
    assert!(node.head.borrow().first.is_some());

    meets(&mut node, &[1, 2], None);
    node.tick();
    node.collect_outputs();
    let birth = asked(&node).unwrap().lineage("test");
    assert_eq!(synced(&mut node), 1);
    for peer in [1, 2] {
        let now = node.now_ms();
        node.core.on_message(now, peer, Msg::JoinAck { birth });
    }
    node.collect_outputs();
    assert!(node.core.life().joined);
    assert_eq!(says(&node), [false; 5]);
    assert_eq!(synced(&mut node), 1);
    assert_eq!(says(&node), [true, true, true, true, false]);

    meets(&mut node, &[1, 2], Some(birth));
    // the records wait in the core, and the turn ends without them
    node.flush().unwrap();
    assert_eq!(says(&node), [true, true, true, true, false]);
    node.collect_outputs();
    assert!(node.core.life().born);
    assert_eq!(says(&node), [true, true, true, true, false]);
    assert_eq!(shown(&mut node)["born"], false);
    assert_eq!(node.status.look().reason, Some(Reason::Joining));
    for peer in [1, 2] {
        let beat = heartbeat(peer, None, true);
        node.peer_message(node.now_ms(), Arrival::now(), peer, 0, beat);
    }
    node.refresh_readiness();
    assert!(!node.ready_once);
    assert_eq!(synced(&mut node), 1);
    node.refresh_readiness();
    assert!(node.ready_once);
    assert_eq!(says(&node), [true; 5]);
    assert_eq!(shown(&mut node)["born"], true);
    assert_ne!(node.status.look().reason, Some(Reason::Joining));

    drop(node);
    let restored = Disk::lose_power();
    config.wal_dir = restored
        .path()
        .join(config.wal_dir.strip_prefix(disk.path()).unwrap());
    let (_, core, journal) = wal::open(&config, &Status::new(&config)).unwrap();
    assert!(journal.joined && journal.born && core.life().born);
    assert_eq!(journal.header.lineage, Some(birth));
}

/// a12: each record of a life is synced on its own, and a learned value is not
#[tokio::test]
async fn the_join_and_the_birth_wait_for_no_later_sync() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = peer_test_config(&dir, &peer).await;
    config.fsync = Fsync::Never;
    let points = Failpoints::new(false);
    let (mut log, _, mut journal) = wal::open(&config, &Status::new(&config)).unwrap();
    let values = vec![(0, valkeyraft_proto::Value::Noop)];
    for (record, synced) in [
        (WalRecord::joined(0, 0), 1),
        (WalRecord::Born, 1),
        (WalRecord::Decided { values }, 0),
    ] {
        let syncs = log.syncs();
        let output = [Output::Persist(record)];
        journal.commit(&mut log, &config, &output, &points).unwrap();
        assert_eq!(log.syncs(), syncs + synced);
    }
}

/// what a recovery queues is on the disk before the first hello can say it, and the rest is left for the first
/// turn. then the birth is found in the checkpoint alone, when the segment that held it is gone
#[tokio::test]
async fn a_birth_that_the_recovery_made_is_synced_before_the_first_hello() {
    let disk = Disk::start();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = peer_test_config(&disk, &peer).await;
    config.fsync = Fsync::Never;
    let points = Failpoints::new(false);
    let (mut log, mut core, mut journal) = wal::open(&config, &Status::new(&config)).unwrap();
    let first = core.life().first;
    let birth = Birth {
        first: first.unwrap(),
        uids: vec![(0, journal.header.uid), (1, 1), (2, 2)],
    };
    let lineage = birth.lineage("test");
    let meet = |core: &mut Core, lineage: Option<_>| {
        for peer in [1, 2] {
            let life = Life {
                uid: peer.into(),
                joined: lineage.is_some(),
                born: false,
                first,
                lineage,
            };
            core.on_hello(0, peer, life).unwrap();
        }
    };
    meet(&mut core, None);
    let question = Msg::Join { birth };
    core.on_message(0, 1, question);
    core.tick(0);
    for peer in [1, 2] {
        let birth = lineage;
        core.on_message(0, peer, Msg::JoinAck { birth });
    }
    meet(&mut core, Some(lineage));
    let left = lives::settle(&mut core, &mut log, &mut journal, &config, &points).unwrap();
    assert!(journal.joined && journal.born && core.drain().is_empty());
    assert!(left.iter().any(|out| matches!(out, Output::Send { .. })));
    assert!(!left.iter().any(|out| matches!(
        out,
        Output::Persist(_) | Output::Remember(_) | Output::Lineage(_)
    )));
    drop((log, journal));

    let restored = Disk::lose_power();
    config.wal_dir = restored
        .path()
        .join(config.wal_dir.strip_prefix(disk.path()).unwrap());
    let (mut log, mut core, mut journal) = wal::open(&config, &Status::new(&config)).unwrap();
    assert!(journal.joined && journal.born);
    // a checkpoint can stand without segment zero only after the base has moved.
    let at = ConfigBase {
        at: core.cursor() + 1,
        current: core.table().0.clone(),
        pending: None,
    };
    core.install(1, at, Some(0));
    lives::settle(&mut core, &mut log, &mut journal, &config, &points).unwrap();
    journal
        .rotate(&mut log, &config, core.checkpoint(), &points)
        .unwrap();
    drop((log, journal));
    until_free(&config.wal_dir);
    std::fs::remove_file(config.wal_dir.join("log/0000000000000000.seg")).unwrap();
    let status = Arc::new(Status::new(&config));
    let opened = wal::open(&config, &status).unwrap();
    let (to_store, _store) = mpsc::unbounded_channel();
    let node = Node::from_wal(
        config,
        to_store,
        points.into(),
        Acl::open().into(),
        status,
        opened,
        None,
    )
    .await
    .unwrap();
    let head = node.head.borrow();
    assert!(head.joined && head.born && head.lineage == Some(lineage));
}

/// a11, a12: the `Base` of an install says that this log was promoted, and the crash came behind it or behind
/// `Born`. the core says both at once, so what it adds is synced before a node is made of it, and with that
/// before a hello, a heartbeat, a vote or an answer. this test recovers the core
/// beside the log
#[tokio::test]
async fn a_promotion_that_an_install_brought_is_synced_before_there_is_a_node() {
    for born in [false, true] {
        let disk = Disk::start();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&disk, &peer).await;
        config.fsync = Fsync::Never;
        let points = Failpoints::new(false);
        let (mut log, _, mut journal) = wal::open(&config, &Status::new(&config)).unwrap();
        let mut cfg = CoreConfig::candidate(0, journal.header.uid);
        cfg.lineage = Some([7; 16]);
        let mut at = ConfigBase {
            at: 10,
            ..ConfigBase::genesis(3)
        };
        at.current.members[0].uid = Some(cfg.uid);
        let mut records = vec![WalRecord::Base {
            base: 10,
            t_eff: Some(1),
            config: Some(at),
        }];
        let mut written = vec![Output::Lineage([7; 16])];
        if born {
            records.push(WalRecord::Born);
            written.push(Output::Persist(WalRecord::Born));
        }
        journal
            .commit(&mut log, &config, &written, &points)
            .unwrap();
        let mut core = Core::recover(cfg, None, records);
        assert!(core.life().joined && core.life().born);
        assert_eq!((journal.joined, journal.born), (false, born));
        lives::settle(&mut core, &mut log, &mut journal, &config, &points).unwrap();
        assert!(journal.joined && journal.born);
        drop((log, journal));
        let restored = Disk::lose_power();
        config.wal_dir = restored
            .path()
            .join(config.wal_dir.strip_prefix(disk.path()).unwrap());
        let (_, _, journal) = wal::open(&config, &Status::new(&config)).unwrap();
        assert!(journal.joined && journal.born);
    }
}

/// a12: an empty directory under the id of a voter. a node that is born names another log for it, so this one
/// ends: the record, then the links, and after a restart it asks nobody
#[tokio::test]
async fn an_empty_directory_under_a_voter_id_ends_for_good() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = peer_test_config(&dir, &peer).await;
    let mut node = open(config.clone()).await;
    let born = Some([1; 16]);
    refuse_next(&mut node, &peer, Refusal::LostLog { named: 77, born }).await;
    assert_eq!(node.status.ended.get(), None, "before the record");
    node.flush().unwrap();
    for _ in 0..2 {
        let record = PeerRecord::Lost { peer: 1, named: 77 };
        assert_eq!(node.status.ended.get(), Some(&record));
        assert!(node.transport.reset_links().is_empty());
        node.tick();
        node.collect_outputs();
        node.flush().unwrap();
        assert!(node.outputs.is_empty() && node.links.is_empty());
        assert_eq!(node.head.borrow().link.unwrap().votes, 0);
        assert_eq!(node.admission(), Some(Bytes::from_static(FENCED)));
        let shown = shown(&mut node);
        assert_eq!(shown["reason"], "lost_log");
        assert_eq!(shown["lost"]["named_uid"], "000000000000004d");
        assert_eq!(shown["quorum"]["votes"], 0);
        assert_eq!(shown["quorum"]["held"], false);
        drop(node);
        until_free(&config.wal_dir);
        node = open(config.clone()).await;
    }
}

/// nobody is born where the refusal comes from, so nothing can be lost: the node says what to do and goes on, and
/// a link with that peer ends it
#[tokio::test]
async fn a_refuser_that_is_not_born_ends_no_log() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = open(peer_test_config(&dir, &peer).await).await;
    let detail = |node: &mut Node| {
        node.tick();
        shown(node)["detail"].to_string()
    };
    let born = None;
    refuse_next(&mut node, &peer, Refusal::LostLog { named: 77, born }).await;
    node.flush().unwrap();
    assert_eq!(node.status.ended.get(), None);
    let told = detail(&mut node);
    assert!(told.contains("bound to uid 000000000000004d"), "{told}");
    let _link = accept_peer(&peer, 1).await;
    install_next_link(&mut node).await;
    let told = detail(&mut node);
    assert!(told.contains("no open link of nodes [2]"), "{told}");
}

/// b9: a hello was stamped before `Joined`, and its answer comes after it. the first lineage closes each link
/// and drops each dial, so the answer counts for nothing, and the next hello says the join
#[tokio::test]
async fn a_hello_from_before_the_join_is_not_used_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = open(peer_test_config(&dir, &peer).await).await;
    let (mut held, _) = timeout(WAIT, peer.accept()).await.unwrap().unwrap();
    let Hello::Hello(old) = hello::read(&mut held).await.unwrap() else {
        panic!("a hello")
    };
    assert_eq!((old.joined, old.lineage, old.digest), (false, None, None));
    let beats = [1, 2].map(|peer| (peer, heartbeat(peer, None, true)));
    joins(&mut node, &beats);
    node.flush().unwrap();
    let refusal = Hello::refused(&Refusal::RolledBack(Why::SaidLess));
    // the node can have closed it before
    let _ = hello::write(&mut held, &refusal).await;
    hello::read(&mut held).await.unwrap_err();
    let _link = welcome_as(&peer, 1, |head| assert!(head.joined && head.born)).await;
    install_next_link(&mut node).await;
    assert_eq!(node.transport.take_refusal(), None);
    node.flush().unwrap();
    assert_eq!(node.status.ended.get(), None);
}

/// a12: the core refuses a link that is open already, by the hello of it or by a heartbeat. nothing of the other
/// log counts, and the peer hears why after the sync of the turn
#[tokio::test]
async fn a_link_with_another_log_ends_with_the_reason() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    // else the first pass reopens the links
    node.sign_in.ready = true;
    node.beats.clear();
    let lineage = node.head.borrow().lineage;
    let named = Some(1);
    let lost = Facts::LostLog { named, lineage };
    // a heartbeat of another wal than the one of its hello did not come over this link
    for (by_beat, uid, word, facts) in [
        (false, 77, "lost_log", lost),
        (true, 1, "have_link", Facts::None),
    ] {
        // the handshake was done before the table named the log
        node.transport.names(1, uid);
        node.status.forget(1);
        let mut link = welcome_as(&peer, 1, |head| head.uid = uid).await;
        install_next_link(&mut node).await;
        if by_beat {
            assert!(node.links.contains_key(&1));
            let Msg::Heartbeat(mut beat) = heartbeat(1, Some(900), true) else {
                unreachable!()
            };
            (beat.uid, beat.votes) = (77, 900);
            send_msg(&mut link, &Msg::Heartbeat(beat)).await;
            while node.links.contains_key(&1) {
                let event = next_event(&mut node).await;
                node.peer(event).unwrap();
            }
        }
        assert!(node.links.is_empty() && !node.beats.contains_key(&1));
        // neither a contact, which makes an old clock sample of the true one count again, nor a build
        assert!(!node.status.peer_inside_lease(1, node.status.now()));
        let build = shown(&mut node)["peers"][0]["build"].clone();
        assert_eq!(build.as_str(), by_beat.then_some("build of?1"));
        // what a refusal says rests on the records of its turn, and these do not reach the disk
        let bad = tempfile::tempdir().unwrap();
        let wal = std::mem::replace(&mut node.wal, bad_wal(&bad));
        let record = Output::Persist(WalRecord::NextOwnSlot(1 << 20));
        node.outputs.push(record);
        node.flush().unwrap_err();
        node.wal = wal;
        assert_eq!(node.given_up.len(), 1);
        node.flush().unwrap();
        assert_eq!(last_word(&mut link).await, (word.to_string(), facts));
        let refused = shown(&mut node)["peers"][0]["refused"].clone();
        assert_eq!(refused.as_str(), (!by_beat).then_some(word));
    }
}

/// b7: node 0 is in the view and has joined, and it is not born. it holds no copy for WAIT, and no turn to reap
/// waits for it
#[tokio::test]
async fn a_voter_that_is_not_born_holds_no_copy() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = open(peer_test_config(&dir, &peer).await).await;
    meets(&mut node, &[1, 2], None);
    let now = node.now_ms();
    node.core.tick(now);
    node.collect_outputs();
    let birth = asked(&node).unwrap().lineage("test");
    for peer in [1, 2] {
        node.core.on_message(now, peer, Msg::JoinAck { birth });
    }
    for (peer, born) in [(1, false), (2, true)] {
        let life = Life {
            uid: peer.into(),
            joined: true,
            born,
            first: node.core.life().first,
            lineage: Some(birth),
        };
        node.core.on_hello(now, peer, life).unwrap();
        let Msg::Heartbeat(mut beat) = heartbeat(peer, None, true) else {
            unreachable!()
        };
        (beat.born, beat.applied) = (born, born.then_some(9));
        node.core.on_message(now, peer, Msg::Heartbeat(beat));
    }
    assert!(node.core.life().born);
    assert!(node.core.view().contains(&1));
    node.core.on_local_applied(9);
    assert!(blocking::everywhere(&node.core, 9) && !blocking::everywhere(&node.core, 10));
    for since in [None, Some(9)] {
        assert_eq!(blocking::replicas(&node.core, 0, since), 1);
    }
}

/// a learner id said something from one disk, and the table then names another one for it, with no link open. no
/// fact of the first disk stays as one of the second
#[tokio::test]
async fn the_words_of_one_log_do_not_stay_for_another() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    for (id, uid) in [(1, 1), (2, 77)] {
        node.reports.insert(id, uid);
        node.status.heartbeat(id, 5, true);
        node.status.peer_build(id, "0.1");
        assert!(node.beats.contains_key(&id));
    }
    node.judge_reports();
    assert_eq!(node.reports, BTreeMap::from([(1, 1)]));
    assert!(node.beats.contains_key(&1) && !node.beats.contains_key(&2));
    let peers = &shown(&mut node)["peers"];
    assert_eq!(peers[0]["first_open_slot"], 5);
    assert_eq!(peers[0]["build"], "0.1");
    for name in ["first_open_slot", "build"] {
        assert_eq!(peers[1][name], serde_json::Value::Null);
    }
}

async fn candidate(dir: &tempfile::TempDir, peer: &TcpListener) -> (Node, Config) {
    let mut config = peer_test_config(dir, peer).await;
    (config.node_id, config.join, config.peers) = (3, true, Vec::new());
    let mut node = open(config.clone()).await;
    node.backend_online = true;
    (node, config)
}

fn adds_3() -> Value {
    let (addr, kind) = ("h:1".into(), Kind::Data);
    change(0, Op::Add { id: 3, addr, kind })
}

/// where nobody listens
const NOWHERE: &str = "127.0.0.1:1";

/// peer 1, whose log begins at this slot, hears the question of node 3 and answers it with this newest table
fn gets_a_table(node: &mut Node, log: Slot) -> ConfigBase {
    gets_a_table_with(node, log, Kind::Data)
}

/// as above, with this kind for node 3
fn gets_a_table_with(node: &mut Node, log: Slot, own: Kind) -> ConfigBase {
    let mut first = ConfigState::genesis(3);
    first.members[1].addr = NOWHERE.into();
    let birth = Birth {
        first: First::of(&first, None),
        uids: vec![(0, 0), (1, 1), (2, 2)],
    };
    let Value::Config(mut add) = adds_3() else {
        unreachable!()
    };
    if let Op::Add { kind, .. } = &mut add.op {
        *kind = own;
    }
    let at = |at, current: &ConfigState| ConfigBase {
        at,
        current: current.clone(),
        pending: None,
    };
    let newest = at(20, &first.change(12, &add).unwrap());
    let base = Base {
        log: at(log, &first),
        now: newest.clone(),
        lineage: Some(birth.lineage(&node.config.cluster_name)),
        birth: Some(birth),
    };
    // it says and asks something once in a heartbeat
    let now = node.now_ms() + node.config.heartbeat_ms;
    for peer in [1, 2] {
        node.core.on_link_up(now, peer);
        node.core.on_message(now, peer, heartbeat(peer, None, true));
        node.fetch.heard(peer, 0);
    }
    node.core.tick(now);
    node.core.on_message(now, 1, Msg::Base(Box::new(base)));
    newest
}

/// a table that names a new node with the other role ends it before a record of that table is written
#[tokio::test]
async fn a_new_node_does_not_take_a_table_of_another_role() {
    for (arbiter, kind, log) in [false, true].into_iter().flat_map(|arbiter| {
        // from slot 9 on the node needs a base file, or it begins there as an arbiter
        let logs = [
            (Kind::Data, 0),
            (Kind::Arbiter, 0),
            (Kind::Data, 9),
            (Kind::Arbiter, 9),
        ];
        logs.map(|(kind, log)| (arbiter, kind, log))
    }) {
        let fits = arbiter == (kind == Kind::Arbiter);
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&dir, &peer).await;
        (config.node_id, config.join, config.peers) = (3, true, Vec::new());
        config.arbiter = arbiter;
        let mut node = open(config.clone()).await;
        let written = node.wal.written;
        gets_a_table_with(&mut node, log, kind);
        node.collect_outputs();
        let ended = node.flush();
        assert_eq!(ended.is_ok(), fits, "{arbiter} {kind:?} {log}: {ended:?}");
        assert_eq!(node.wal.written > written, fits);
        if let Err(error) = ended {
            assert!(error.to_string().starts_with("role: the table"), "{error}");
            drop(node);
            until_free(&config.wal_dir);
            config.arbiter = !arbiter;
            let node = open(config).await;
            assert_eq!(node.core.table_wait(), Some(NoTable::NotAdded));
        }
    }
}

/// what a node was does not count, and neither does the newest table. from its promotion on it is a voter of a
/// ring that begins later, and it serves nobody before. a node that came in by a base file is no other one
#[tokio::test]
async fn a_promoted_node_serves_nobody_before_its_ring() {
    for cut in [false, true] {
        is_promoted(cut).await;
    }
}

async fn is_promoted(cut: bool) {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut node, _) = candidate(&dir, &peer).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let table = gets_a_table(&mut node, if cut { 9 } else { 0 });
    node.collect_outputs();
    node.flush().unwrap();
    if cut {
        assert_eq!(node.admission(), Some(Bytes::from_static(LOADING)));
        let (reply, mut installed) = oneshot::channel();
        node.store(StoreEvent::Install {
            config: Box::new(ConfigBase { at: 14, ..table }),
            t_eff: 7,
            reply,
        })
        .unwrap();
        node.flush().unwrap();
        assert!(installed.try_recv().unwrap());
        assert_eq!((node.core.base(), node.core.cursor()), (14, 14));
    }
    let uid = node.head.borrow().uid;
    let waits = |node: &mut Node| {
        node.ready_once = true;
        for peer in [1, 2] {
            let beat = heartbeat(peer, None, true);
            node.core.on_message(node.now_ms(), peer, beat);
        }
        assert_eq!(node.admission(), Some(Bytes::from_static(LOADING)));
        assert_eq!(shown(node)["reason"], "learner");
        let info = String::from_utf8(node.info().to_vec()).unwrap();
        assert!(info.contains("\r\nready:0\r\n"), "{info}");
    };
    if !cut {
        learns(&mut node, adds_3());
    }
    waits(&mut node);
    learns(&mut node, change(1, Op::Promote { id: 3, uid }));
    assert!(node.core.role() == Role::Member && node.journal.joined);
    let start = node.core.table().1.expect("a ring change").start;
    while node.core.cursor() < start {
        waits(&mut node);
        let from = node.core.cursor();
        let entries = Msg::Entries {
            entries: (from..start.min(from + 512))
                .map(|slot| (slot, Value::Noop))
                .collect(),
            noops: Vec::new(),
        };
        node.core.on_message(node.now_ms(), 1, entries);
        node.collect_outputs();
        node.flush().unwrap();
    }
    assert_ne!(node.admission(), Some(Bytes::from_static(LOADING)));
}

/// a node with an empty log that is to be added: it knows nobody, so nothing is a majority. a member with a log that
/// was cut gives it the history and no table
#[tokio::test]
async fn a_node_without_a_table_waits_and_says_for_what() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut node, config) = candidate(&dir, &peer).await;
    let ends = |node: &mut Node| {
        node.tick();
        node.collect_outputs();
        node.flush().unwrap();
        node.refresh_readiness();
        let shown = shown(node);
        assert_eq!(node.admission(), Some(Bytes::from_static(LOADING)));
        assert_eq!(
            (node.startup.target(), &shown["ready"]),
            (None, &false.into())
        );
        shown["reason"].as_str().unwrap().to_owned()
    };
    assert_eq!(ends(&mut node), "not_added");

    gets_a_table(&mut node, 9);
    assert_eq!(ends(&mut node), "log_cut");
    for _ in 0..2 {
        assert_eq!(ends(&mut node), "log_cut");
        assert_eq!(
            shown(&mut node)["detail"],
            "without a table of members: node 1 lets nobody begin below slot 9, so this node needs a base file, and \
             no member has offered a suitable file yet"
        );
        assert_eq!(shown(&mut node)["base_files"]["base_fetch"], "ask");
        assert!(node.journal.header.lineage.is_some());
    }
    // the answer named the members and their addresses
    let peers = Vec::from_iter(node.peers.borrow().iter().map(|peer| peer.id));
    assert_eq!(peers, [0, 1, 2]);
    assert!(node.transport.dial_transfer(1).is_some());

    // it asks again after a restart. until an answer names it, it takes no file for whatever reason
    drop(node);
    until_free(&config.wal_dir);
    let mut node = open(config).await;
    node.backend_online = true;
    let now = node.now_ms();
    node.core.on_link_up(now, 1);
    let Msg::Heartbeat(beat) = heartbeat(1, None, true) else {
        unreachable!()
    };
    let have = Some(30);
    let beat = Msg::Heartbeat(Heartbeat { have, ..beat });
    node.core.on_message(now, 1, beat);
    assert_eq!(node.core.donors(1), [(1, 30)]);
    node.status.bases.change(|known| {
        (known.failed, known.written) = (3, Some(0));
    });
    node.status.wal_written.add(1 << 40);
    assert_eq!(ends(&mut node), "not_added");
    assert_eq!(shown(&mut node)["base_files"]["base_fetch"], "idle");
}

/// a8: a new node hears two witnesses without a hello, then with one that names no history, as its own does, and then
/// as members of another cluster. when it gets its history and the table, these words fix no target, and those of its
/// own history do, after a restart too
#[tokio::test]
async fn a_witness_of_another_history_fixes_no_target() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut node, config) = candidate(&dir, &peer).await;
    let hears = |node: &mut Node, accepted| {
        for peer in [1, 2] {
            let beat = heartbeat(peer, Some(accepted), true);
            node.peer_message(node.now_ms(), Arrival::now(), peer, 0, beat);
        }
        node.startup.target()
    };
    assert_eq!(hears(&mut node, 9), None);
    meets(&mut node, &[1, 2], None);
    assert_eq!(hears(&mut node, 9), None);
    meets(&mut node, &[1, 2], Some([9; 16]));
    assert_eq!(hears(&mut node, 9), None);
    for peer in [1, 2] {
        node.core.on_link_down(peer);
    }

    gets_a_table(&mut node, 0);
    node.collect_outputs();
    node.flush().unwrap();
    let own = node.core.life().lineage;
    assert!(own.is_some() && node.core.table_wait().is_none());
    assert_eq!(node.startup.target(), None);
    meets(&mut node, &[1, 2], own);
    assert_eq!(hears(&mut node, 40), Some(41));

    drop(node);
    until_free(&config.wal_dir);
    let mut node = open(config).await;
    assert_eq!(hears(&mut node, 60), None);
    meets(&mut node, &[1, 2], own);
    assert_eq!(hears(&mut node, 60), Some(61));
}

/// each member names another first slot. a donor that fails is followed by the next one all the same
#[tokio::test]
async fn a_new_node_asks_the_members_for_a_file_in_turn() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut node, _) = candidate(&dir, &peer).await;
    let (to_store, mut store) = mpsc::unbounded_channel();
    node.to_store = to_store;
    node.fetch.heard(0, 0);
    gets_a_table(&mut node, 9);
    node.collect_outputs();
    node.flush().unwrap();
    for (peer, lowest) in [(0, 9), (1, 11), (2, 9)] {
        let fetch = |node: &mut Node| {
            let files = &shown(node)["base_files"];
            (files["base_fetch"] == "ask").then(|| files["base_fetch_from"].clone())
        };
        let asked = async {
            loop {
                if let Some(asked) = fetch(&mut node) {
                    return asked;
                }
                node.needs_a_base(lowest, &[]);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        assert_eq!(timeout(WAIT, asked).await.unwrap(), peer);
        let Some(StoreRequest::Stands(reply)) = store.recv().await else {
            panic!("no question");
        };
        reply.send(crate::api::Stand::Runs).unwrap();
        let ended = timeout(WAIT, node.fetch.event()).await.unwrap();
        node.fetched(ended).unwrap();
    }
}

/// the link ends, the peer hears why, and it is an error for the operator
#[tokio::test]
async fn a_peer_with_another_table_of_the_same_epoch_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let _link = accept_peer(&peer, 1).await;
    install_next_link(&mut node).await;
    let Msg::Heartbeat(beat) = heartbeat(1, None, true) else {
        unreachable!()
    };
    let digest = beat.digest ^ 1;
    let now = node.now_ms();
    node.core
        .on_message(now, 1, Msg::Heartbeat(Heartbeat { digest, ..beat }));
    node.collect_outputs();
    assert!(!node.links.contains_key(&1));
    assert_eq!(shown(&mut node)["peers"][0]["refused"], "members");
}

/// each end of an order
#[tokio::test]
async fn an_order_of_a_change_ends_once() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    node.sign_in.ready = true;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let order = |node: &mut Node, op| {
        let (reply, end) = oneshot::channel();
        node.client(Request::Change { op, reply }).unwrap();
        end
    };
    let addr = "127.0.0.1:1".to_owned();
    let promote = Op::Promote { id: 9, uid: 1 };
    let mut end = order(&mut node, promote);
    let refused = ChangeEnd::Refused(ConfigRefusal::NotLearner);
    assert_eq!(end.try_recv(), Ok(refused));

    // node 1 is asked, and what node 2 says is no answer
    let mut end = order(&mut node, Op::Remove { id: 1 });
    let asked = node.outputs.iter().find_map(|output| match output {
        Output::Send {
            to: 1,
            msg: Msg::Leave { id, .. },
            ..
        } => Some(*id),
        _ => None,
    });
    let reason = LeaveRefusal::NotJoined;
    let id = asked.expect("a question");
    node.does_not_leave(2, id, reason);
    assert!(end.try_recv().is_err());
    node.does_not_leave(1, id, reason);
    assert_eq!(end.try_recv(), Ok(ChangeEnd::CannotLeave(reason)));

    // no answer comes. the change can still come, so this ends the wait alone
    let mut end = order(&mut node, Op::Remove { id: 1 });
    node.end_orders();
    assert!(end.try_recv().is_err());
    node.has_waited_too_long();
    node.end_orders();
    assert_eq!(end.try_recv(), Ok(ChangeEnd::NoAnswer));

    // its slot goes to nothing
    let set = Op::SetAddr { id: 1, addr };
    let mut end = order(&mut node, set.clone());
    learns(&mut node, Value::Noop);
    assert_eq!(end.try_recv(), Ok(ChangeEnd::Void(Void::Revoked)));

    // decided, and not in effect here before the first slot of its state
    let mut end = order(&mut node, set);
    let Value::Config(add) = adds_3() else {
        unreachable!()
    };
    let start = node.core.cursor() + 1;
    let state = node.core.table().0.change(start - 1, &add).unwrap();
    let id = node.orders.last().expect("the order").id;
    node.decided(id, &Ok(state));
    node.has_waited_too_long();
    node.end_orders();
    assert!(end.try_recv().is_err());
    learns(&mut node, Value::Noop);
    node.end_orders();
    let done = |epoch, start| ChangeEnd::Done {
        epoch,
        start,
        unheard: Vec::new(),
        arbiter: None,
        uncovered: None,
    };
    assert_eq!(end.try_recv(), Ok(done(1, start)));

    // the leave of this node itself: nobody is served until it has ended
    node.take_outputs(vec![Output::Leaving]);
    assert_eq!(node.admission(), Some(Bytes::from_static(LEAVING)));
    assert_eq!(shown(&mut node)["reason"], "leaving");
    let mut end = order(&mut node, Op::Remove { id: 2 });
    let closed = ChangeEnd::Closed(Bytes::from_static(LEAVING));
    assert_eq!(end.try_recv(), Ok(closed));
    node.take_outputs(vec![Output::LeaveEnded]);
    assert_eq!(node.admission(), None);

    // the log ends for good. the cursor has come to the start of the one state, and never comes to that of the other
    let set = |addr: &str| Op::SetAddr {
        id: 1,
        addr: addr.into(),
    };
    let mut ends = [0, LEAD].map(|ahead| {
        let end = order(&mut node, set("127.0.0.1:2"));
        let mut state = node.core.table().0.clone();
        (state.epoch, state.start) = (7, node.core.cursor() + ahead);
        let id = node.orders.last().expect("the order").id;
        node.decided(id, &Ok(state));
        end
    });
    let start = node.core.cursor();
    node.refused(1, Refusal::RolledBack(Why::SaidLess));
    node.flush().unwrap();
    assert!(node.status.ended.get().is_some());
    let ends = ends.each_mut().map(|end| end.try_recv().expect("an end"));
    assert_eq!(ends, [done(7, start), ChangeEnd::Unknown]);
}

/// an admitted WAIT goes on without a quorum, and ends when this node serves nobody again
#[tokio::test]
async fn a_wait_ends_with_the_service_and_not_with_the_lease() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let polls = |node: &mut Node| {
        let (reply, mut count) = oneshot::channel();
        let asks = BlockRequest::Replicas { since: None, reply };
        node.client(Request::Blocking(asks)).unwrap();
        count.try_recv().expect("an answer")
    };
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(node.admission(), Some(FENCED.into()));
    assert!(polls(&mut node).is_ok());
    node.take_outputs(vec![Output::Leaving]);
    assert_eq!(polls(&mut node), Err(LEAVING.into()));
    node.take_outputs(vec![Output::LeaveEnded]);
    assert!(polls(&mut node).is_ok());
    node.refused(1, Refusal::RolledBack(Why::SaidLess));
    node.flush().unwrap();
    assert_eq!(polls(&mut node), Err(ENDED.into()));

    // the read of a turn and the pop too, which wait on behind every other refusal
    let (reply, mut frames) = oneshot::channel();
    let batch = ReadBatch {
        reads: Vec::new(),
        first_room: None,
        pin: None,
        reply,
    };
    node.client(Request::Blocking(BlockRequest::Reads { db: 0, batch }))
        .unwrap();
    assert_eq!(frames.try_recv(), Ok(Err(ENDED.into())));
}

/// what the log would keep for ever is refused before it gets there: an address in clear or none at all, and an id
/// that uses up the others
#[tokio::test]
async fn a_wrong_address_or_id_comes_into_no_log() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    node.sign_in.ready = true;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let wrong = |node: &mut Node, op| {
        let (reply, mut end) = oneshot::channel();
        node.client(Request::Change { op, reply }).unwrap();
        match end.try_recv() {
            Ok(ChangeEnd::Wrong(_, why)) => Some(why),
            _ => None,
        }
    };
    let add = |id, addr: &str| Op::Add {
        id,
        addr: addr.into(),
        kind: Kind::Data,
    };
    let set = |addr: &str| Op::SetAddr {
        id: 1,
        addr: addr.into(),
    };
    for secure in [false, true] {
        if secure {
            node.config.allow_insecure.insert("peers".into());
        }
        for op in [add(9, "x"), set("x"), set("")] {
            let why = wrong(&mut node, op).expect("a refusal");
            assert!(why.contains("a host:port address"), "{why}");
        }
        for op in [add(9, "localhost:1"), set("localhost:1")] {
            let why = wrong(&mut node, op);
            assert_eq!(why.is_some(), !secure, "{why:?}");
        }
        assert_eq!(wrong(&mut node, add(1_003, "127.0.0.1:1")), None);
        for id in [1_004, NO_NODE - 1] {
            let why = wrong(&mut node, add(id, "127.0.0.1:1"));
            assert_eq!(why.as_deref(), Some("the id must be from 3 to 1003"));
        }
    }
}

/// the file of a node is not all that it dials: the log can name an address that the file does not
#[tokio::test]
async fn an_open_address_in_the_table_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let (addr, kind) = ("localhost:1".into(), Kind::Data);
    learns(
        &mut node,
        change(
            0,
            Op::Add {
                id: 300,
                addr,
                kind,
            },
        ),
    );
    node.wal.make_durable().unwrap();
    let config = node.config.clone();
    drop(node);
    until_free(&config.wal_dir);
    let starts = async |config: Config| {
        let (status, wal_dir) = (Arc::new(Status::new(&config)), config.wal_dir.clone());
        let points = Arc::new(Failpoints::new(false));
        let (to_store, _store) = mpsc::unbounded_channel();
        let node = Node::open(config, to_store, points, Arc::new(Acl::open()), status).await;
        let end = node.map(drop).map_err(|error| error.to_string());
        until_free(&wal_dir);
        end
    };
    let refused = starts(config.clone()).await.unwrap_err();
    assert!(refused.contains("an address of node 300"), "{refused}");
    let mut here = config.clone();
    here.peer_addrs.insert("300".into(), "127.0.0.1:1".into());
    let mut open = config;
    open.allow_insecure.insert("peers".into());
    for config in [here, open] {
        starts(config).await.unwrap();
    }
}

/// a removed node can be one with a stolen key. while it hears the last words it gets no base file and gives none,
/// also over a connection from before its removal
#[tokio::test]
async fn a_removed_node_gets_no_base_file_and_gives_none() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let there = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = peer_test_config(&dir, &peer).await;
    let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
    config.peer_addr = free.local_addr().unwrap().to_string();
    drop(free);
    let mut node = serves(open(config).await);
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let (addr, kind) = (there.local_addr().unwrap().to_string(), Kind::Data);
    learns(
        &mut node,
        change(
            0,
            Op::Add {
                id: 300,
                addr,
                kind,
            },
        ),
    );

    let mut head = node.head.borrow().clone();
    (head.to, head.from, head.uid) = (0, 300, 300);
    (head.channel, head.link) = (hello::TRANSFER.into(), None);
    let calls = async |node: &Node| {
        let mut link = TcpStream::connect(&node.config.peer_addr).await.unwrap();
        let hello = Hello::Hello(head.clone());
        hello::write(&mut link, &hello).await.unwrap();
        let answer = timeout(WAIT, hello::read(&mut link)).await.unwrap();
        (link, answer.unwrap())
    };
    let (mut asks, answer) = calls(&node).await;
    assert!(matches!(answer, Hello::Welcome { .. }));
    loop {
        let event = next_event(&mut node).await;
        let came = matches!(event, PeerEvent::Transfer(_));
        node.peer(event).unwrap();
        if came {
            break;
        }
    }
    let dial = node.transport.dial_transfer(300).expect("a member");
    let gives = async {
        loop {
            let (mut link, _) = there.accept().await.unwrap();
            let hello = hello::read(&mut link).await.unwrap();
            if matches!(hello, Hello::Hello(asked) if asked.channel == hello::TRANSFER) {
                let (head, state) = (head.clone(), "member".into());
                let welcome = Hello::Welcome { head, state };
                hello::write(&mut link, &welcome).await.unwrap();
                return link;
            }
        }
    };
    let (fetches, _gives) = timeout(WAIT, async { tokio::join!(dial, gives) })
        .await
        .unwrap();

    learns(&mut node, change(1, Op::Remove { id: 300 }));
    // `BaseGet` from slot 1 on. without the end of the connection it gets an answer
    let _ = asks.write_all(&[0, 0, 0, 3, 1, 0, 0]).await;
    let mut got = Vec::new();
    let _ = timeout(WAIT, asks.read_to_end(&mut got)).await.unwrap();
    assert!(got.is_empty(), "{got:?}");
    let never = |_| std::future::pending::<Result<()>>();
    let end = timeout(WAIT, fetches.unwrap().with(never)).await.unwrap();
    assert!(end.unwrap_err().to_string().contains("cut off"));
    let (_, answer) = calls(&node).await;
    assert!(matches!(answer, Hello::Refused { reason, .. } if reason == "removed"));
    assert!(node.transport.dial_transfer(300).is_none());
    assert!(node.parts(300), "before the last words are over");
}

/// nor does it end the log here, or tell this node that it was removed, while it hears the last words and after them
#[tokio::test]
async fn what_a_removed_node_says_of_this_log_counts_for_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let there = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let (addr, kind) = (there.local_addr().unwrap().to_string(), Kind::Data);
    learns(
        &mut node,
        change(
            0,
            Op::Add {
                id: 300,
                addr,
                kind,
            },
        ),
    );
    learns(&mut node, change(1, Op::Remove { id: 300 }));
    let removed = Hello::Refused {
        reason: "removed".into(),
        detail: String::new(),
        facts: Facts::None,
    };
    let told = async {
        while !node.transport.refused().contains(&(300, "removed")) {
            let (mut link, _) = there.accept().await.unwrap();
            hello::read(&mut link).await.unwrap();
            hello::write(&mut link, &removed).await.unwrap();
            let _ = link.read(&mut [0]).await;
        }
    };
    timeout(WAIT, told).await.unwrap();
    node.tick();
    assert_eq!(node.core.role(), Role::Member);

    let born = node.head.borrow().lineage;
    let lost = Refusal::LostLog { named: 77, born };
    node.refused(300, lost);
    assert_eq!(node.core.stopped(), None);
    tokio::time::pause();
    tokio::time::advance(LAST_WORDS).await;
    node.say_last_words();
    assert!(!node.parts(300));
    node.refused(300, lost);
    assert_eq!(node.core.stopped(), None);
    node.refused(1, lost);
    assert!(node.core.stopped().is_some());
}

/// RING ADD can bring in any host. the refusal of one that has no vote ends no log here and removes nobody, and the
/// same words of a voter do
#[tokio::test]
async fn a_host_without_a_vote_ends_no_service() {
    for removes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let there = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let (addr, kind) = (there.local_addr().unwrap().to_string(), Kind::Data);
        let id = 300;
        learns(&mut node, change(0, Op::Add { id, addr, kind }));
        let serves =
            |node: &Node| node.core.stopped().is_none() && node.core.role() == Role::Member;
        for (from, listener) in [(id, &there), (1, &peer)] {
            assert!(serves(&node));
            let word = if removes { "removed" } else { "rolled_back" };
            let answers = async {
                while !node.transport.refused().contains(&(from, word)) {
                    let (mut link, _) = listener.accept().await.unwrap();
                    let Hello::Hello(head) = hello::read(&mut link).await.unwrap() else {
                        panic!("expected a hello");
                    };
                    let had = head.link.map_or(0, |link| link.votes);
                    let mut answer =
                        Hello::refused(&Refusal::RolledBack(Why::Votes { had, seen: had + 1 }));
                    if removes {
                        answer = Hello::Refused {
                            reason: word.into(),
                            detail: String::new(),
                            facts: Facts::None,
                        };
                    }
                    hello::write(&mut link, &answer).await.unwrap();
                    let _ = link.read(&mut [0]).await;
                }
            };
            timeout(WAIT, answers).await.unwrap();
            while let Some(event) = node.transport.try_next_event() {
                node.peer(event).unwrap();
            }
            node.tick();
            node.collect_outputs();
            node.flush().unwrap();
        }
        assert!(!serves(&node));
    }
}

/// the last words of each peer have their own end, whatever leaves after it
#[tokio::test]
async fn each_removed_node_has_its_own_time() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let (addr, kind) = ("127.0.0.1:1".to_owned(), Kind::Data);
    for (epoch, id) in [(0, 300), (1, 301)] {
        let addr = addr.clone();
        learns(&mut node, change(epoch, Op::Add { id, addr, kind }));
    }
    tokio::time::pause();
    let hear = async |node: &mut Node, after: u64| {
        tokio::time::advance(Duration::from_secs(after)).await;
        node.outputs.clear();
        node.say_last_words();
        let words = node.outputs.drain(..).filter_map(|output| match output {
            Output::Send { to, .. } => Some(to),
            _ => None,
        });
        Vec::from_iter(words)
    };
    learns(&mut node, change(2, Op::Remove { id: 300 }));
    assert_eq!(hear(&mut node, 0).await, [300]);
    assert_eq!(hear(&mut node, 9).await, [300]);
    learns(&mut node, change(3, Op::Remove { id: 301 }));
    assert_eq!(hear(&mut node, 0).await, [300, 301]);
    assert_eq!(hear(&mut node, 2).await, [301]);
    assert_eq!(hear(&mut node, 7).await, [301]);
    assert_eq!(hear(&mut node, 1).await, [0; 0]);
}

/// nodes 0 and 1 of three are the witnesses of slot 9
fn fixed() -> Startup {
    let mut target = Startup::new(0, Some(9), (&ConfigState::genesis(3), None));
    target.heartbeat(1, true, 9, None);
    assert_eq!(target.target(), Some(9));
    target
}

/// the peers of a removed node refuse it. it learns nothing more of the table, and dials nobody any more
#[tokio::test]
async fn a_node_that_a_peer_calls_removed_dials_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = open(peer_test_config(&dir, &peer).await).await;
    let (mut link, _) = timeout(WAIT, peer.accept()).await.unwrap().unwrap();
    hello::read(&mut link).await.unwrap();
    let removed = Hello::Refused {
        reason: "removed".into(),
        detail: String::new(),
        facts: Facts::None,
    };
    hello::write(&mut link, &removed).await.unwrap();
    let ends = async {
        while node.core.role() != Role::Removed {
            node.tick();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(WAIT, ends).await.unwrap();
    let pause = Duration::from_millis(400);
    // one more could have begun before the tick
    let _ = timeout(pause, peer.accept()).await;
    assert!(timeout(pause, peer.accept()).await.is_err());
}

/// the lists of a node are those of its table and not of its file: a member that is added is a peer from the slot
/// after the change on, and one that is removed goes with all that the node kept of it
#[tokio::test]
async fn a_change_of_the_table_moves_the_hello_and_the_peers() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let genesis = ConfigState::genesis(3).digest();
    let says = |node: &Node| {
        let head = node.head.borrow();
        (head.epoch.unwrap(), head.digest.unwrap())
    };
    let peers = |node: &mut Node| {
        let shown = shown(node);
        let shown: Vec<_> = shown["peers"].as_array().unwrap().iter().collect();
        let shown: Vec<_> = shown.iter().map(|p| p["id"].as_u64().unwrap()).collect();
        let listed = node.peers.borrow();
        let listed: Vec<u64> = listed.iter().map(|peer| peer.id.into()).collect();
        assert_eq!(shown, listed);
        listed
    };
    assert_eq!(says(&node), (0, genesis));
    assert_eq!(peers(&mut node), [1, 2]);
    // node 2 is a witness too, but a late one
    let late = || {
        let mut target = fixed();
        target.heartbeat(2, true, 90, None);
        target
    };
    node.startup = late();
    node.sign_in.begin(late(), BTreeMap::new());

    let add = Op::Add {
        id: 300,
        addr: "127.0.0.1:1".into(),
        kind: Kind::Data,
    };
    learns(&mut node, change(0, add));
    let (table, pending) = node.core.table();
    assert_eq!((table.epoch, pending), (1, None));
    assert_eq!(says(&node), (1, table.digest()));
    assert_eq!(peers(&mut node), [1, 2, 300]);
    // no other voters, so nobody asks for the late one
    assert_eq!(node.startup.target(), Some(9));
    assert_eq!(node.sign_in.target.as_ref().unwrap().target(), Some(9));
    assert_eq!(node.peers.borrow()[2].addr, "127.0.0.1:1");
    assert_eq!(node.status.bases.read().others, 3);
    let origins = node.acl.subscribers.origins.lock().unwrap().clone();
    assert_eq!(origins[&300], "127.0.0.1:1");
    // a learner is no voter
    let all = shown(&mut node);
    assert_eq!(
        (&all["nodes"], &all["quorum"]["size"]),
        (&3.into(), &2.into())
    );
    let info = String::from_utf8(node.info().to_vec()).unwrap();
    for line in [
        "nodes:3",
        "epoch:1",
        "voters:0,1,2",
        "next_node_id:301",
        "pending_ring:none",
        "peer_applied_300:-1",
    ] {
        assert!(info.contains(&format!("\r\n{line}\r\n")), "{line}: {info}");
    }

    node.beats.insert(300, Default::default());
    node.reports.insert(300, 300);
    learns(&mut node, change(1, Op::Remove { id: 300 }));
    assert_eq!((says(&node).0, peers(&mut node)), (2, vec![1, 2]));
    // the last words go to it over its next link: this one is down. whatever comes from there counts for nothing
    let (link, _) = crate::transport::tests::buffered_link();
    let arrival = Arrival::now();
    assert!(node.takes_life(0, 300, &link).is_ok());
    node.links.insert(300, link);
    let beat = heartbeat(300, None, true);
    node.peer_message(node.now_ms(), arrival, 300, 0, beat);
    assert!(!node.beats.contains_key(&300) && !node.reports.contains_key(&300));
    node.outputs.clear();
    node.say_last_words();
    let Some(Output::Send { to: 300, msg, .. }) = node.outputs.pop() else {
        panic!("no last word");
    };
    let Msg::Heartbeat(beat) = msg else {
        unreachable!()
    };
    assert_eq!((beat.epoch, beat.skip), (2, Default::default()));
    // a report names it again for a moment
    let members = node.core.participants();
    let named = [members.clone(), vec![(300, "127.0.0.1:1".into())]].concat();
    node.follow(&named);
    assert!(!node.parts(300) && !node.links.contains_key(&300));
    node.follow(&members);
    assert!(node.parts(300));
    let (link, _) = crate::transport::tests::buffered_link();
    node.links.insert(300, link);
    tokio::time::pause();
    node.say_last_words();
    tokio::time::advance(LAST_WORDS).await;
    assert!(node.links.contains_key(&300));
    node.say_last_words();
    assert!(!node.links.contains_key(&300));
    assert!(!node.beats.contains_key(&300) && !node.reports.contains_key(&300));
}

/// a8: a ring change takes effect LEAD slots above its own. until then a target needs a majority of both rings, one
/// that was fixed above the change included. a start after it counts by the table of the log and not by the file
#[tokio::test]
async fn the_targets_need_the_voters_of_both_rings() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let config = node.config.clone();
    node.startup = fixed();
    node.sign_in = SignIn::default();
    node.sign_in.begin(fixed(), BTreeMap::new());
    let _link = accept_peer(&peer, 1).await;
    install_next_link(&mut node).await;
    let generation = node.links[&1].generation();
    assert_eq!(node.sign_in.links, BTreeMap::from([(1, generation)]));
    learns(&mut node, change(0, Op::Remove { id: 1 }));
    let pending = node.core.table().1.expect("a ring change");
    assert_eq!(pending.start, LEAD + node.core.cursor() - 1);
    for target in [&mut node.startup, node.sign_in.target.as_mut().unwrap()] {
        assert_eq!(target.target(), None, "0 is no majority of 0 and 2");
        target.heartbeat(2, true, 9, None);
        assert_eq!(target.target(), Some(9));
    }
    let all = shown(&mut node);
    assert_eq!(
        (&all["nodes"], &all["quorum"]["size"]),
        (&2.into(), &2.into())
    );

    node.wal.make_durable().unwrap();
    drop(node);
    until_free(&config.wal_dir);
    let mut node = open(config).await;
    assert!(node.core.table().1.is_some());
    assert_eq!(node.head.borrow().epoch, Some(1));
    node.startup.own(Some(1));
    node.startup.heartbeat(1, true, 1, None);
    assert_eq!(node.startup.target(), None);
    node.startup.heartbeat(2, true, 1, None);
    assert_eq!(node.startup.target(), Some(1));
}

/// r7: until the new ring begins the old one decides too. node 0 of four hears only node 1, and node 3 leaves: two are
/// enough for the new ring and not for the old one, so the node refuses clients and says so
#[tokio::test]
async fn a_quorum_of_the_new_ring_alone_is_shown_as_none() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = peer_test_config(&dir, &peer).await;
    config.peers.push(Peer {
        id: 3,
        addr: "127.0.0.1:1".into(),
    });
    let mut node = open(config).await;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    joins(
        &mut node,
        &[1, 2, 3].map(|id| (id, heartbeat(id, None, true))),
    );
    learns(&mut node, change(0, Op::Remove { id: 3 }));
    node.publish();
    // each time is so far behind the one before it that nothing of that one counts
    for (after, heard, held, margin, missing) in [
        (60_000, [1].as_slice(), false, -1, 2),
        (120_000, &[1, 2], true, 0, 1),
    ] {
        let at = node.now_ms() + after;
        for &id in heard {
            node.core.on_message(at, id, heartbeat(id, None, true));
        }
        let turn = node.turn(at, &BTreeMap::new());
        node.status.turn(turn);
        let shown: serde_json::Value = serde_json::from_str(&node.status.json()).unwrap();
        let quorum = &shown["quorum"];
        assert_eq!(
            (&quorum["votes"], &quorum["size"]),
            (&(heard.len() + 1).into(), &2.into())
        );
        let lease = ["held", "margin", "missing"].map(|name| quorum[name].to_string());
        assert_eq!(
            lease,
            [held.to_string(), margin.to_string(), missing.to_string()]
        );
        assert_eq!(node.core.has_quorum(at), held);
    }
}
