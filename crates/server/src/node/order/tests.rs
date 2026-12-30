use tokio::net::TcpListener;
use valkeyraft_core::{Heartbeat, Msg};
use valkeyraft_proto::NodeId;

use crate::node::Node;
use crate::node::tests::{
    accept_peer, heartbeat, install_next_link, open, peer_test_config, serves,
};
use crate::transport::Arrival;
use crate::transport::tests::capture_log;

/// node 0 of three, ready, and what it hears has no socket behind it
async fn node(dir: &tempfile::TempDir, peer: &TcpListener, give_way: bool) -> Node {
    let mut config = peer_test_config(dir, peer).await;
    config.order.give_way = give_way;
    let mut node = serves(open(config).await);
    node.sign_in.ready = true;
    node
}

fn hears(node: &mut Node, peer: NodeId, gives_way: bool) {
    let Msg::Heartbeat(beat) = heartbeat(peer, None, true) else {
        panic!("no heartbeat")
    };
    let beat = Msg::Heartbeat(Heartbeat { gives_way, ..beat });
    node.peer_message(node.now_ms(), Arrival::now(), peer, 0, beat);
}

fn info(node: &mut Node) -> String {
    String::from_utf8(node.info().to_vec()).unwrap()
}

/// a write of node 2 at slot 2. slot 0 is one of this node, so slot 1 of node 1 is the first open one
#[tokio::test]
async fn an_operator_sees_who_is_waited_for_and_what_is_claimed() {
    for give_way in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = node(&dir, &peer, give_way).await;
        let before = info(&mut node);
        for line in [
            "waits_for:none",
            "waits_for_0_ms_total:0",
            "waits_for_2_ms_total:0",
        ] {
            assert!(before.contains(&format!("\r\n{line}\r\n")), "{before}");
        }
        let write = Msg::Propose {
            slot: 2,
            value: valkeyraft_proto::Value::Noop,
            skip_from: 2,
            ring: 0,
        };
        node.peer_message(node.now_ms(), Arrival::now(), 2, 0, write);
        // the store of these tests is gone
        node.outputs.clear();
        node.publish();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let shown = info(&mut node);
        let value = |name: &str| {
            let line = shown
                .lines()
                .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'));
            line.map(|value| value.parse::<u64>().unwrap())
        };
        assert_eq!(value("give_way"), Some(give_way.into()));
        assert_eq!(value("waits_for"), Some(1), "{shown}");
        assert!(value("waits_for_1_ms_total") >= Some(20), "{shown}");
        assert_eq!(value("waits_for_2_ms_total"), Some(0));
        let claim = [
            ("next_own", 6),
            ("size", 3),
            ("tokens", 8256),
            ("claimed_total", 3),
            ("passed_total", 0),
            ("credit_total", 3),
            ("short_total", 0),
        ];
        for (name, claimed) in claim {
            let claimed = give_way.then_some(claimed);
            assert_eq!(value(&format!("ahead_{name}")), claimed, "{name}: {shown}");
        }

        node.publish();
        let metrics = crate::metrics::text(&node.status);
        let sample = |name: &str| {
            let line = metrics
                .lines()
                .find_map(|l| l.strip_prefix("valkeyraft_")?.strip_prefix(name));
            line.map(|value| value.trim().parse::<f64>().unwrap())
        };
        assert_eq!(sample("give_way "), Some(u8::from(give_way).into()));
        assert!(sample("waits_for_seconds_total{peer=\"1\"} ") >= Some(0.02));
        for (name, claimed) in [
            ("size_slots", 3.0),
            ("tokens_slots", 8256.0),
            ("claimed_slots_total", 3.0),
            ("passed_slots_total", 0.0),
            ("credit_slots_total", 3.0),
            ("short_total", 0.0),
        ] {
            let claimed = give_way.then_some(claimed);
            assert_eq!(sample(&format!("ahead_{name} ")), claimed, "{name}");
        }
    }
}

/// the word of a peer counts from its link that is open now, as the numbers beside it
#[tokio::test]
async fn ring_members_shows_who_gives_way() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut node = node(&dir, &peer, true).await;
    let _link = accept_peer(&peer, 1).await;
    install_next_link(&mut node).await;
    let rows = |node: &Node| {
        let text = String::from_utf8(node.members().to_vec()).unwrap();
        let rows = text.lines().filter(|line| line.starts_with("id="));
        let last = rows.map(|row| row.rsplit_once(' ').unwrap().1.to_owned());
        last.collect::<Vec<_>>()
    };
    assert_eq!(rows(&node), ["gives_way=1", "gives_way=-", "gives_way=-"]);
    for gives_way in [true, false] {
        hears(&mut node, 1, gives_way);
        let said = format!("gives_way={}", u8::from(gives_way));
        assert_eq!(rows(&node), ["gives_way=1", &said, "gives_way=-"]);
    }
}

#[tokio::test]
async fn the_log_names_the_setting_and_a_cluster_in_which_all_give_way() {
    let dir = tempfile::tempdir().unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (log, _guard) = capture_log();
    let said = |word: &str| {
        let log = std::fs::read_to_string(log.path()).unwrap();
        log.matches(&format!("\"event\":\"{word}\"")).count()
    };
    let mut near = node(&dir, &peer, false).await;
    for peer in [1, 2] {
        hears(&mut near, peer, true);
    }
    near.publish();
    assert_eq!([said("give_way"), said("all_give_way")], [0, 0]);

    let dir = tempfile::tempdir().unwrap();
    let mut far = node(&dir, &peer, true).await;
    assert_eq!(said("give_way"), 1);
    hears(&mut far, 1, true);
    far.publish();
    assert_eq!(said("all_give_way"), 0, "node 2 does not");
    hears(&mut far, 2, true);
    tokio::time::pause();
    for (seconds, times) in [(0, 1), (59, 1), (2, 2)] {
        tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
        far.publish();
        far.publish();
        assert_eq!(said("all_give_way"), times);
    }
}
