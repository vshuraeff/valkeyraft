use tokio::time::timeout;
use valkeyraft_core::arbiter::{PromoteRefusal, Uncovered};
use valkeyraft_core::config::{LEAD, NoMajority};
use valkeyraft_core::peers::Why;

use super::super::tests::{heartbeat, open, peer_test_config, serves, serving_node, set_request};
use super::*;

fn add(id: NodeId, addr: &str, kind: Kind) -> Op {
    Op::Add {
        id,
        addr: addr.into(),
        kind,
    }
}

fn change_id(seq: u64) -> ChangeId {
    ChangeId {
        origin: 1,
        incarnation: 1,
        seq,
    }
}

fn after(state: &ConfigState, op: Op) -> ConfigState {
    let id = change_id(1);
    let expects = state.epoch;
    state
        .change(state.start, &ConfigChange { id, expects, op })
        .unwrap()
}

/// the refusals that the table alone decides. the others are ends of the core
#[test]
fn the_table_refuses_what_its_slot_would_refuse() {
    let three = ConfigState::genesis(3);
    let new = |id| add(id, "a:1", Kind::Data);
    let set = |id, addr: &str| Op::SetAddr {
        id,
        addr: addr.into(),
    };
    let long = "a".repeat(MAX_ADDR_LEN + 1);
    let used = "node id 2 was used before, use 3 or higher";
    let mut pair = after(&three, Op::Remove { id: 1 });
    for (op, word, why) in [
        (new(2), "id", used),
        (new(1_004), "id", "the id must be from 3 to 1003"),
        (add(3, &long, Kind::Data), "address", "address too long"),
        (set(1, &long), "address", "address too long"),
        (set(3, "a:1"), "not_member", "3 is not a member"),
        (Op::Remove { id: 3 }, "not_member", "3 is not a member"),
    ] {
        let refused = unfit(&three, None, &op).expect("a refusal");
        assert_eq!((refused.0, refused.1.as_str()), (word, why));
        assert!(crate::metrics::CHANGE_REFUSED.contains(&word));
    }
    let arbiter = |id| add(id, "a:1", Kind::Arbiter);
    for op in [
        new(3),
        new(1_003),
        arbiter(3),
        set(0, "a:1"),
        Op::Remove { id: 0 },
    ] {
        assert_eq!(unfit(&three, None, &op), None);
    }
    // the learner that it is first counts too, and one that is ordered twice hears it as well
    let with_one = after(&three, arbiter(3));
    for id in [3, 4] {
        let why = "arbiter 3 is there already, and a cluster has one".to_owned();
        assert_eq!(unfit(&with_one, None, &arbiter(id)), Some(("arbiter", why)));
    }
    assert_eq!(unfit(&with_one, None, &new(4)), None);
    // an id that is free again in the list was used
    assert_eq!(
        unfit(&pair, None, &new(1)).unwrap().1,
        used.replace("id 2", "id 1")
    );
    assert_eq!(
        unfit(&pair, None, &Op::Remove { id: 1 }).unwrap().1,
        "1 is not a member"
    );

    let pending = unfit(&three, Some(&pair), &set(0, "a:1")).unwrap();
    let why = format!(
        "a configuration change is in progress until slot {}",
        pair.start
    );
    assert_eq!(pending, ("pending", why));

    pair.start = 0;
    let mut one = after(&pair, Op::Remove { id: 2 });
    one = after(&one, new(3));
    assert_eq!(
        unfit(&one, None, &Op::Remove { id: 0 }).unwrap().1,
        "0 is the last data member"
    );
    assert_eq!(
        unfit(&one, None, &Op::Remove { id: 3 }),
        None,
        "a learner can leave"
    );

    let mut full = three;
    for id in 3..64 {
        assert_eq!(unfit(&full, None, &new(id)), None);
        full = after(&full, new(id));
    }
    assert_eq!(unfit(&full, None, &new(64)).unwrap().1, "limit: 64 members");
}

/// nothing that comes from the address gets into the answer but the fixed words
#[test]
fn a_probe_is_told_in_fixed_words() {
    let told = |word, kind| match found(word, kind, "a:1") {
        ChangeEnd::Wrong(count, why) => (count, why),
        end => panic!("{end:?}"),
    };
    let correct = "a:1 answers, but its file has role = \"arbiter\": repeat the command with ARBITER, or correct the file";
    let no_arbiter = "a:1 answers, but its file does not have role = \"arbiter\"";
    for kind in [Kind::Data, Kind::Arbiter] {
        for word in [probe::NOBODY, probe::TLS] {
            assert_eq!(told(word, kind), ("unreachable", "cannot reach a:1".into()));
        }
        for word in crate::transport::REFUSED {
            let (count, why) = told(word, kind);
            assert_eq!(count, "not_candidate");
            // it can be a member, whose log is needed
            assert!(!why.contains("wal_dir"), "{why}");
            match (word, kind) {
                ("role", Kind::Data) => assert_eq!(why, correct),
                ("role" | "initial_users", Kind::Arbiter) => assert_eq!(why, no_arbiter),
                _ => assert!(why.starts_with("a:1 answers as a node "), "{why}"),
            }
        }
    }
}

/// a change that is ordered has no refusal any more: without the quorum its end is open, decided or not. a state that is
/// in effect here has its +OK
#[tokio::test]
async fn an_order_ends_with_the_quorum_as_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    node.sign_in.ready = true;
    let (to_store, _backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    let mut ends = [None, Some(LEAD), Some(0)].map(|made| {
        let (reply, end) = oneshot::channel();
        let op = Op::SetAddr {
            id: 1,
            addr: "127.0.0.1:2".into(),
        };
        node.client(Request::Change { op, reply }).unwrap();
        if let Some(ahead) = made {
            let mut state = node.core.table().0.clone();
            state.start = node.core.cursor() + ahead;
            let id = node.orders.last().expect("the order").id;
            node.decided(id, &Ok(state));
        }
        end
    });
    node.finish_waiters(false);
    assert!(
        ends.iter_mut().all(|end| end.try_recv().is_err()),
        "it has its quorum"
    );
    assert!(node.unheard().is_empty());
    tokio::time::pause();
    // at lease_ms itself the lease still holds
    tokio::time::advance(Duration::from_millis(node.config.lease_ms + 1)).await;
    assert_eq!(node.admission(), Some(FENCED.into()));
    node.core.tick(node.now_ms());
    assert_eq!(node.unheard(), [1, 2]);
    node.finish_waiters(false);
    let [open, decided, in_effect] = ends.each_mut().map(|end| end.try_recv().expect("an end"));
    assert_eq!([open, decided], [ChangeEnd::Unknown, ChangeEnd::Unknown]);
    assert!(matches!(in_effect, ChangeEnd::Done { .. }), "{in_effect:?}");

    // and nothing new is ordered
    let (reply, mut end) = oneshot::channel();
    let op = Op::Remove { id: 1 };
    node.client(Request::Change { op, reply }).unwrap();
    assert_eq!(end.try_recv(), Ok(ChangeEnd::Closed(FENCED.into())));
    assert!(node.orders.is_empty());
}

/// node 0 with data beside master 1 and arbiter 2, ready for clients and with its log up to slot 5 on its disk
async fn beside_an_arbiter(
    dir: &tempfile::TempDir,
) -> (Node, mpsc::UnboundedReceiver<StoreRequest>) {
    of_three(dir, Some(2)).await
}

async fn of_three(
    dir: &tempfile::TempDir,
    arbiter: Option<NodeId>,
) -> (Node, mpsc::UnboundedReceiver<StoreRequest>) {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = peer_test_config(dir, &peer).await;
    (config.first_arbiter, config.suspect_ms) = (arbiter, 3000);
    let mut node = serves(open(config).await);
    node.sign_in.ready = true;
    let (to_store, backend) = mpsc::unbounded_channel();
    node.to_store = to_store;
    learns(&mut node, (0..5).map(|slot| (slot, Value::Noop)));
    (node, backend)
}

fn learns(node: &mut Node, slots: impl Iterator<Item = (Slot, Value)>) {
    let slots: Vec<_> = slots.collect();
    // as many as an answer has
    for part in slots.chunks(512) {
        let (entries, noops) = (part.to_vec(), Vec::new());
        let entries = Msg::Entries { entries, noops };
        node.core.on_message(node.now_ms(), 1, entries);
    }
    node.collect_outputs();
    node.flush().unwrap();
    // as after the next idle sync
    node.core.wal_durable();
}

/// master 1 alone says whom it hears
fn says(node: &mut Node, peer: NodeId, epoch: u32, base: Slot, durable: Slot) {
    let Msg::Heartbeat(mut beat) = heartbeat(peer, None, true) else {
        unreachable!()
    };
    (beat.epoch, beat.base, beat.durable) = (epoch, base, durable);
    beat.hears.extend((peer == 1).then_some((2, 0)));
    node.core
        .on_message(node.now_ms(), peer, Msg::Heartbeat(beat));
}

/// the epoch of the arbiter, and how far the disk of master 1 is. none: the arbiter is silent
type Word = Option<(u32, Slot)>;

/// a state in effect is one of this node alone. the answer says so of an arbiter that has not come to it, and of a
/// promotion that lacks a log, and no wait for them hides what is known
#[tokio::test]
async fn an_order_beside_an_arbiter_says_what_it_rests_on() {
    let done = |arbiter| ChangeEnd::Done {
        epoch: 1,
        start: 5,
        unheard: Vec::new(),
        arbiter,
        uncovered: None,
    };
    let above = PromoteRefusal::StartsAbove {
        arbiter: 2,
        base: 5,
        member: 1,
        durable: Some(4),
    };
    let lacks = ChangeEnd::NotCovered(5, Uncovered::Logs(above));
    // the word of a promotion before this order is not forgotten
    let mut gap = done(None);
    if let ChangeEnd::Done { uncovered, .. } = &mut gap {
        *uncovered = Some((0, Uncovered::Logs(above)));
    }
    let (late, away) = (done(Some((2, true))), done(Some((2, false))));
    let (leave, vote, other) = ((true, None), (false, Some(1)), (false, None));
    // the order; the words first and after 5 s; when the service ends; when the answer comes
    #[rustfmt::skip]
    let rows: [(&str, _, [Word; 2], usize, usize, &ChangeEnd); 13] = [
        ("all is there", vote, [Some((1, 5)); 2], 99, 0, &done(None)),
        ("the arbiter has not reached it", other, [Some((0, 5)); 2], 99, 10, &late),
        ("the arbiter comes later", other, [Some((0, 5)), Some((1, 5))], 99, 5, &done(None)),
        ("the arbiter is not heard", other, [None; 2], 99, 0, &away),
        ("the arbiter goes in the wait", other, [Some((0, 5)), None], 99, 8, &away),
        ("the own removal", leave, [Some((0, 5)); 2], 99, 0, &late),
        ("a log is missing", vote, [Some((1, 4)); 2], 99, 10, &lacks),
        ("the log comes later", vote, [Some((1, 4)), Some((1, 5))], 99, 5, &done(None)),
        ("the log comes and the arbiter lags", vote, [Some((0, 5)); 2], 99, 10, &late),
        ("an older gap", other, [Some((1, 4)); 2], 99, 10, &gap),
        ("an older gap closes", other, [Some((1, 4)), Some((1, 5))], 99, 5, &done(None)),
        ("the service ends, the arbiter lags", other, [Some((0, 5)); 2], 2, 2, &late),
        ("the service ends, a log is missing", vote, [Some((1, 4)); 2], 2, 2, &lacks),
    ];
    for (name, (own_leave, promotes), words, over, second, answer) in rows {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, _backend) = beside_an_arbiter(&dir).await;
        tokio::time::pause();
        if words[0].is_none() {
            tokio::time::advance(Duration::from_secs(4)).await;
        }
        let (reply, mut end) = oneshot::channel();
        node.orders.push(Order {
            id: change_id(1),
            own_leave,
            promotes,
            asked: None,
            made: Some((1, 5, Instant::now())),
            in_effect: None,
            unheard: Vec::new(),
            reply,
        });
        let mut came = None;
        for at in 0..=10 {
            let word = words[usize::from(at >= 5)];
            let disk = word.map_or(5, |(_, disk)| disk);
            says(&mut node, 1, 0, 0, disk);
            if let Some((epoch, _)) = word {
                says(&mut node, 2, epoch, 5, 5);
            }
            node.core.tick(node.now_ms());
            match at == over {
                true => node.end_all_orders(),
                false => node.end_orders(),
            }
            if let Ok(end) = end.try_recv() {
                came = Some((at, end));
                break;
            }
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        tokio::time::resume();
        assert_eq!(came, Some((second, answer.clone())), "{name}");
    }
}

/// an arbiter that has missed the change to the ring of now cannot vote in it: the refusal names it, and RING MEMBERS
/// shows how far each one is. what RING INFO shows of the ring is in effect
#[tokio::test]
async fn an_arbiter_that_does_not_know_the_ring_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _backend) = beside_an_arbiter(&dir).await;
    let ring = [
        add(3, "127.0.0.1:1", Kind::Data),
        Op::Promote { id: 3, uid: 3 },
    ];
    let ring = (0..).zip(ring).map(|(expects, op)| {
        let id = change_id(expects.into());
        let change = ConfigChange { id, expects, op };
        (5 + u64::from(expects), Value::Config(change))
    });
    learns(&mut node, ring);
    says(&mut node, 1, 0, 0, 0);
    says(&mut node, 2, 1, 5, 0);
    let _there = is_linked(&mut node, 2);
    let shows = |node: &mut Node, parts: &[&str]| {
        let shown = [node.info(), node.members()].map(|text| text.to_vec());
        let shown = String::from_utf8(shown.concat()).unwrap();
        for part in parts {
            assert!(shown.contains(part), "{part}: {shown}");
        }
    };
    // node 0 has both changes, and nobody hears node 3
    let pending = [
        "\r\nshape:dual\r\n",
        "\r\npeer_heard_by_1:none\r\n",
        "\r\npeer_heard_by_2:1\r\n",
        " epoch=2 first_slot=0 gives_way=0\r\n",
        " epoch=1 first_slot=5 gives_way=0\r\n",
        " lag=- epoch=- first_slot=- gives_way=-\r\n",
    ];
    shows(&mut node, &pending);
    for first in (7..7 + LEAD).step_by(1024) {
        learns(&mut node, (first..first + 1024).map(|s| (s, Value::Noop)));
    }
    shows(&mut node, &["\r\nshape:ring\r\n"]);
    let few = NoMajority {
        alive: 1,
        voters: 3,
        needed: 2,
    };
    let refused = ChangeEnd::Refused(ConfigRefusal::NoMajority(few));
    let head = node.core.cursor();
    for (epoch, near, answer) in [
        (1, 0, ChangeEnd::Unaware(few, 2)),
        (2, 0, refused),
        // node 1 is a majority with this one when the dead node 3 goes
        (2, head, ChangeEnd::OtherFirst(few, 3)),
        (1, head, ChangeEnd::OtherFirst(few, 3)),
    ] {
        let Msg::Heartbeat(mut beat) = heartbeat(1, None, true) else {
            unreachable!()
        };
        beat.cursor = near;
        node.core.on_message(node.now_ms(), 1, Msg::Heartbeat(beat));
        says(&mut node, 2, epoch, 5, 0);
        // the log of the arbiter is as far each time
        node.show_brake();
        let brake = &node.status.brake;
        assert_eq!(brake.lag.get(), Some(head));
        assert_eq!(brake.lag_epochs.get(), Some(2 - u64::from(epoch)));
        let (reply, mut end) = oneshot::channel();
        let op = Op::Remove { id: 1 };
        node.client(Request::Change { op, reply }).unwrap();
        assert_eq!(end.try_recv(), Ok(answer));
    }
}

/// the last word of a node is on an open link
fn is_linked(node: &mut Node, peer: NodeId) -> impl Sized + use<> {
    let (link, there) = crate::transport::tests::buffered_link();
    node.links.insert(peer, link);
    node.beats.insert(peer, Default::default());
    there
}

/// no node may be stopped before each master is proved to hold what the arbiter has dropped. the arbiter leaves the view
/// after suspect_ms, and its link counts for longer: its silence is no proof
#[tokio::test]
async fn a_rollout_needs_a_proof_beside_an_arbiter() {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _backend) = beside_an_arbiter(&dir).await;
    let _there = [1, 2].map(|peer| is_linked(&mut node, peer));
    tokio::time::pause();
    let master = "node 1 is not proved to hold all that the log of the arbiter begins above";
    // whether the arbiter speaks, how far the disk of master 1 is, the answer, and that with each of the two lost
    for (speaks, disk, answers) in [
        (true, 4, [1, 0, 0]),
        (false, 4, [3, 2, 0]),
        (false, 5, [3, 2, 0]),
        (true, 5, [0, 0, 0]),
    ] {
        tokio::time::advance(Duration::from_millis(3001)).await;
        says(&mut node, 1, 0, 0, disk);
        if speaks {
            says(&mut node, 2, 0, 5, 5);
        }
        assert_eq!(node.core.view().contains(&2), speaks);
        for beat in node.beats.values_mut() {
            // the links of both count, and each of them has said the best
            let at = node.status.now();
            (beat.at, beat.ready, beat.hears_all) = (at, true, true);
        }
        node.publish();
        let told = [None, Some([1].into()), Some([2].into())]
            .map(|lost| node.status.rollout(lost.as_ref()).err().unwrap_or_default());
        assert_eq!(
            told.each_ref().map(|told| told.lines().count()),
            answers,
            "{told:?}"
        );
        assert_eq!(told[0].contains(master), answers[0] != 0, "{told:?}");
    }
}

/// the end of the old ring can be on this disk alone, whatever the others say of themselves
#[tokio::test]
async fn a_rollout_waits_for_a_second_log_of_the_old_ring() {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _backend) = of_three(&dir, None).await;
    let _there = is_linked(&mut node, 1);
    let (id, expects, op) = (change_id(0), 0, Op::Remove { id: 2 });
    let removal = Value::Config(ConfigChange { id, expects, op });
    let start = 5 + LEAD;
    learns(&mut node, [(5, removal)].into_iter());
    // the next ring is decided and not in effect here, then it is
    for (begins, disk, alone) in [
        (0, 5, false),
        (start, start - 1, true),
        (start, start, false),
    ] {
        let more = node.core.cursor()..begins;
        learns(&mut node, more.map(|slot| (slot, Value::Noop)));
        assert_eq!(node.core.table().0.ring_start, begins);
        says(&mut node, 1, 1, 0, disk);
        node.publish();
        let told = node.status.rollout(None).unwrap_err();
        let line =
            "node 0 is the only one that is known to have the log below the start of the ring";
        assert_eq!(told.lines().any(|told| told == line), alone, "{told}");
    }
}

/// the furthest voter goes silent. it leaves the view after suspect_ms, and the lag of the core with it, but this node is
/// no nearer
#[tokio::test]
async fn a_rollout_counts_the_lag_behind_a_silent_voter() {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _backend) = of_three(&dir, None).await;
    let _there = [1, 2].map(|peer| is_linked(&mut node, peer));
    tokio::time::pause();
    let far = LEAD + 6;
    // whether the furthest one speaks, the lag of the core, how far this node is, and the answer
    for (speaks, lag, cursor, answer) in [
        (true, LEAD + 1, 5, Some(LEAD + 1)),
        (false, 0, 5, Some(LEAD + 1)),
        // it gives this node a slot, and is heard again by that
        (false, LEAD, 6, None),
    ] {
        tokio::time::advance(Duration::from_millis(3001)).await;
        if cursor == 6 {
            learns(&mut node, [(5, Value::Noop)].into_iter());
        }
        for (peer, at) in [(2, 5), (1, far)].into_iter().take(1 + usize::from(speaks)) {
            let Msg::Heartbeat(mut beat) = heartbeat(peer, None, true) else {
                unreachable!()
            };
            beat.cursor = at;
            node.core
                .on_message(node.now_ms(), peer, Msg::Heartbeat(beat));
            node.status.heartbeat(peer, at, false);
        }
        assert_eq!((node.core.lag(), node.core.cursor()), (lag, cursor));
        for beat in node.beats.values_mut() {
            let at = node.status.now();
            (beat.at, beat.ready, beat.hears_all) = (at, true, true);
        }
        node.publish();
        let line = |lag| format!("this node is {lag} slots behind the last word of another voter");
        assert_eq!(node.status.rollout(None).err(), answer.map(line));
    }
}

/// the table names a removed arbiter no more, so nothing tells whether the slots that it has not applied are a lag
#[tokio::test]
async fn a_removed_voter_shows_no_lag() {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _backend) = beside_an_arbiter(&dir).await;
    let (id, expects) = (change_id(0), 0);
    let op = Op::Remove { id: 2 };
    let removal = Value::Config(ConfigChange { id, expects, op });
    learns(&mut node, [(5, removal)].into_iter());
    for first in (6..6 + LEAD).step_by(1024) {
        learns(&mut node, (first..first + 1024).map(|s| (s, Value::Noop)));
    }
    let _there = [1, 2].map(|peer| {
        says(&mut node, peer, 1, 0, 9);
        is_linked(&mut node, peer)
    });
    let shown = String::from_utf8(node.members().to_vec()).unwrap();
    for (line, kind, lag) in [("id=1 ", "data", "16390"), ("id=2 ", "-", "-")] {
        let line = shown.lines().find(|there| there.starts_with(line)).unwrap();
        let there = line.contains(&format!(" kind={kind} "));
        assert!(
            there && line.contains(&format!(" lag={lag} epoch=")),
            "{line}"
        );
    }
}

/// 6.6: the caller who removes the node that it asks hears +OK when this node sees the start of the new ring. one that is
/// cut off between the decision and that slot never sees it, and only the ticks of the actor are left to say so
#[tokio::test]
async fn the_order_of_an_own_removal_ends_also_when_the_node_is_cut_off() {
    for cut in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        node.sign_in.ready = true;
        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let (reply, mut end) = oneshot::channel();
        let op = Op::Remove { id: 0 };
        let asks = Request::Change {
            op: op.clone(),
            reply,
        };
        node.client(asks).unwrap();
        node.flush().unwrap();
        assert!(node.leaving);
        let (id, expects) = (node.orders[0].id, 0);
        let decided = Value::Config(ConfigChange { id, expects, op });
        let learn = |node: &mut Node, entries| {
            let noops = Vec::new();
            let entries = Msg::Entries { entries, noops };
            node.core.on_message(node.now_ms(), 1, entries);
            node.collect_outputs();
            node.flush().unwrap();
            node.end_orders();
            node.tell_removal();
        };
        // the wait begins with the decision
        if cut {
            tokio::time::pause();
        }
        let since = Instant::now();
        learn(&mut node, vec![(0, decided)]);
        assert!(node.removed && end.try_recv().is_err());
        assert_eq!(*node.acl.over().borrow(), Some(REMOVED));
        if cut {
            let (_clients, requests) = crate::api::clients(1);
            let (_events, from_store) = mpsc::unbounded_channel();
            let told = tokio::select! {
                _ = serve(node, requests, from_store) => panic!("the actor stopped"),
                told = timeout(2 * STARTS, end) => told.expect("an end").unwrap(),
            };
            assert_eq!(told, ChangeEnd::Unknown);
            assert!(since.elapsed() >= STARTS);
        } else {
            for slots in (1..=LEAD).collect::<Vec<_>>().chunks(512) {
                assert!(end.try_recv().is_err());
                learn(
                    &mut node,
                    slots.iter().map(|slot| (*slot, Value::Noop)).collect(),
                );
            }
            let told = end.try_recv();
            assert!(
                matches!(
                    told,
                    Ok(ChangeEnd::Done {
                        epoch: 1,
                        start: LEAD,
                        ..
                    })
                ),
                "{told:?}"
            );
        }
    }
}

/// RING SYNC and every other value that waits for its slot, and an order beside it, decided or not: no end of the
/// service leaves the caller behind. nobody signs in after it
#[tokio::test]
async fn a_pending_value_ends_with_the_service() {
    // the last one stops the clock
    for end in ["log", "removal", "lease"] {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, _backend) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let (mut barrier, mut answer, _applied) = set_request();
        let Request::Submit { kind, commands, .. } = &mut barrier else {
            unreachable!()
        };
        *kind = EntryKind::Barrier;
        commands.clear();
        node.client(barrier).unwrap();
        node.flush().unwrap();
        let early = answer.try_recv();
        assert!(early.is_err(), "{early:?}");
        node.sign_in.ready = true;
        let orders = [false, true].map(|decided| {
            let (reply, end) = oneshot::channel();
            let addr = "127.0.0.1:2".into();
            let op = Op::SetAddr { id: 1, addr };
            node.client(Request::Change { op, reply }).unwrap();
            if decided {
                let mut state = node.core.table().0.clone();
                state.start = node.core.cursor() + LEAD;
                let id = node.orders.last().expect("the order").id;
                node.decided(id, &Ok(state));
            }
            end
        });
        let expected = match end {
            "lease" => {
                tokio::time::pause();
                tokio::time::advance(Duration::from_millis(node.config.lease_ms + 1)).await;
                node.finish_waiters(false);
                FENCED
            }
            "log" => {
                node.refused(1, Refusal::RolledBack(Why::SaidLess));
                node.flush().unwrap();
                FENCED
            }
            _ => {
                // as a peer says it. the log here does not have it
                node.core.on_removed(node.now_ms());
                node.collect_outputs();
                node.tell_removal();
                &REPLY_LOST
            }
        };
        assert_eq!(answer.try_recv().unwrap(), expected, "{end}");
        for mut order in orders {
            assert_eq!(order.try_recv(), Ok(ChangeEnd::Unknown), "{end}");
        }
        let (reply, mut verdict) = oneshot::channel();
        node.client(Request::AclRead {
            db: 0,
            argv: Vec::new(),
            reply,
            sign_in: true,
        })
        .unwrap();
        let refused = if end == "removal" { REMOVED } else { FENCED };
        assert_eq!(verdict.try_recv().unwrap(), refused, "{end}");
        assert_eq!(
            node.waits_end().is_some(),
            end != "lease",
            "the others go on without the lease"
        );
    }
}

/// B6: a node that was cut off can have a change of the rights before it, so it orders nothing until its sign-ins are
/// ready again
#[tokio::test]
async fn a_node_that_is_behind_orders_no_change() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = serving_node(&dir, &peer).await;
    let (reply, mut end) = oneshot::channel();
    let op = Op::Remove { id: 1 };
    node.client(Request::Change { op, reply }).unwrap();
    assert_eq!(end.try_recv(), Ok(ChangeEnd::Closed(LOADING.into())));
    let (reply, mut end) = oneshot::channel();
    let op = add(3, "127.0.0.1:1", Kind::Data);
    node.client(Request::Probe { op, reply }).unwrap();
    let refused = end.try_recv().unwrap().err();
    assert_eq!(refused, Some(ChangeEnd::Closed(LOADING.into())));
}

#[test]
fn a_removed_voter_has_retired_when_every_disk_has_its_slots() {
    for (closed, other, word) in [
        (false, Some(true), "retiring"),
        (true, Some(true), "retired"),
        (true, Some(false), "retired(unsynced)"),
        (true, None, "retired(unsynced)"),
    ] {
        let disks = [Some(true), other].into_iter();
        assert_eq!(admin::retired(closed, disks), word);
    }
}
