use std::fmt::Write;
use std::fs;
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use valkeyraft_proto::{Mode, NodeId};
use valkeyraft_server::config::{Cli, Config, Fsync, Peer};
use valkeyraft_server::transport::{MAX_FRAME_LEN, PeerEvent, PeerLink, PeerTransport};

#[path = "../src/testing.rs"]
mod testing;
use testing::{WAIT, without_timers};

mod hello_fixture;

fn local(id: NodeId) -> tokio::sync::watch::Receiver<valkeyraft_server::hello::Head> {
    tokio::sync::watch::channel(hello_fixture::head(id, id)).1
}

const TOML: &str = r#"
cluster_name = "transport-test"
node_id = 0
client_addr = "[::1]:7000"
peer_addr = "0.0.0.0:7100"
backend_addr = "valkey-0:6379"
wal_dir = "data/node0"
fsync = "always"
default_mode = "full"
debug_faults = true
heartbeat_ms = 50
suspect_ms = 500
lease_ms = 1500
max_skew_ms = 2000
read_pool = 8
reap_interval_ms = 1000
reap_batch = 256
[[members]]
id = 0
addr = "valkey-0:7100"
[[members]]
id = 1
addr = "valkey-1:7100"
[[members]]
id = 2
addr = "valkey-2:7100"
"#;

#[test]
fn reads_config_via_cli_with_compose_and_ipv6_addresses() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node.toml");
    fs::write(&path, TOML).unwrap();
    let cli = Cli::try_parse_from(["valkeyraft", "--config", path.to_str().unwrap()]).unwrap();
    let config = Config::load(&cli.config.unwrap()).unwrap();
    assert_eq!(config.node_id, 0);
    assert_eq!(config.default_mode, Mode::Full);
    assert_eq!(config.fsync, Fsync::Always);
    assert_eq!(config.client_addr, "[::1]:7000");
    assert_eq!(config.peers[1].addr, "valkey-2:7100");
    assert!(Cli::try_parse_from(["valkeyraft"]).is_err());
    assert!(Config::load(&dir.path().join("missing.toml")).is_err());
}

#[test]
fn refuses_invalid_config() {
    for (before, after) in [
        ("id = 2", "id = 1"),
        ("node_id = 0", "node_id = 3"),
        ("valkey-0:6379", "valkey-0"),
        ("valkey-0:6379", "valkey-0:65536"),
        ("valkey-0:6379", "valkey 0:6379"),
        ("[::1]:7000", "::1:7000"),
        ("0.0.0.0:7100", "0.0.0.0:0"),
        ("heartbeat_ms = 50", "heartbeat_ms = 0"),
        ("read_pool = 8", "read_pool = 0"),
        ("reap_batch = 256", "reap_batch = 0"),
        ("reap_batch = 256", "reap_batch = 4097"),
        ("reap_interval_ms = 1000", "reap_interval_ms = -1"),
        ("default_mode = \"full\"", "default_mode = \"fast\""),
        ("fsync = \"always\"", "fsync = \"maybe\""),
    ] {
        assert!(
            Config::parse(&TOML.replace(before, after)).is_err(),
            "{after}"
        );
    }
}

#[test]
fn takes_each_number_of_nodes_up_to_the_limit() {
    let mut file = TOML.split_once("[[members]]").unwrap().0.to_owned();
    for id in 0..64 {
        writeln!(file, "[[members]]\nid = {id}\naddr = \"valkey-{id}:7100\"").unwrap();
        if id == 0 {
            continue;
        }
        let parsed = Config::parse(&file);
        if id == 63 {
            assert!(
                parsed
                    .unwrap_err()
                    .to_string()
                    .contains("members: at most 63 voters")
            );
        } else {
            assert_eq!(parsed.unwrap().peers.len(), id);
        }
    }
}

#[test]
fn defaults_to_the_documented_timers_and_read_pool() {
    let fields = [
        "heartbeat_ms",
        "suspect_ms",
        "lease_ms",
        "max_skew_ms",
        "read_pool",
        "reap_interval_ms",
        "reap_batch",
    ];
    let omitted = TOML
        .lines()
        .filter(|line| !fields.iter().any(|field| line.starts_with(field)))
        .collect::<Vec<_>>()
        .join("\n");
    let config = Config::parse(&omitted).unwrap();
    assert_eq!(
        (config.heartbeat_ms, config.suspect_ms, config.lease_ms),
        (50, 500, 1500)
    );
    assert_eq!((config.max_skew_ms, config.read_pool), (2000, 8));
    assert_eq!((config.reap_interval_ms, config.reap_batch), (1000, 256));
    let off = TOML.replace("reap_interval_ms = 1000", "reap_interval_ms = 0");
    assert_eq!(Config::parse(&off).unwrap().reap_interval_ms, 0);
}

async fn pair(debug_faults: bool) -> (PeerTransport, PeerTransport) {
    let left = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let right = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_left = Peer {
        id: 0,
        addr: left.local_addr().unwrap().to_string(),
    };
    let peer_right = Peer {
        id: 1,
        addr: right.local_addr().unwrap().to_string(),
    };
    (
        PeerTransport::start(left, local(0), &[peer_right], debug_faults).unwrap(),
        PeerTransport::start(right, local(1), &[peer_left], debug_faults).unwrap(),
    )
}

async fn event(transport: &mut PeerTransport) -> PeerEvent {
    timeout(WAIT, transport.next_event())
        .await
        .unwrap()
        .unwrap()
}

async fn link(transport: &mut PeerTransport, id: NodeId) -> PeerLink {
    match event(transport).await {
        PeerEvent::LinkUp { peer, link } if peer == id => link,
        actual => panic!("expected link up for {id}, got {actual:?}"),
    }
}

async fn frame(transport: &mut PeerTransport, id: NodeId) -> Bytes {
    match event(transport).await {
        PeerEvent::Frame { peer, payload, .. } if peer == id => payload,
        actual => panic!("expected frame from {id}, got {actual:?}"),
    }
}

#[tokio::test]
async fn exchanges_fifo_frames_and_heals_a_bidirectional_isolation() {
    let (mut left, mut right) = pair(true).await;
    let mut left_link = link(&mut left, 1).await;
    let mut right_link = link(&mut right, 0).await;
    for payload in [b"first".as_slice(), b"", b"second"] {
        left_link.try_send(Bytes::from_static(payload)).unwrap();
    }
    right_link
        .send(&Bytes::from_static(b"reverse"))
        .await
        .unwrap();
    assert_eq!(frame(&mut left, 1).await, b"reverse".as_slice());
    for payload in [b"first".as_slice(), b"", b"second"] {
        assert_eq!(frame(&mut right, 0).await, payload);
    }

    right.isolate(0).unwrap();
    assert!(right_link.try_send(Bytes::new()).is_err());
    assert!(matches!(
        event(&mut left).await,
        PeerEvent::LinkDown { peer: 1, .. }
    ));
    assert!(matches!(
        event(&mut right).await,
        PeerEvent::LinkDown { peer: 0, .. }
    ));
    assert!(left_link.try_send(Bytes::new()).is_err());
    assert!(
        timeout(Duration::from_millis(100), left.next_event())
            .await
            .is_err()
    );
    right.heal(None).unwrap();
    let mut left_link = link(&mut left, 1).await;
    let mut right_link = link(&mut right, 0).await;
    for seq in 0..256_u32 {
        let mut payload = vec![0; 4096];
        payload[..4].copy_from_slice(&seq.to_be_bytes());
        left_link.try_send(Bytes::from(payload)).unwrap();
    }
    right_link
        .try_send(Bytes::from_static(b"new reverse"))
        .unwrap();
    assert_eq!(frame(&mut left, 1).await, b"new reverse".as_slice());
    for seq in 0..256_u32 {
        let payload = frame(&mut right, 0).await;
        assert_eq!(payload.len(), 4096);
        assert_eq!(payload[..4], seq.to_be_bytes());
    }
}

#[tokio::test]
async fn outbound_delay_leaves_the_reverse_path_open_and_can_be_removed() {
    let (mut left, mut right) = pair(true).await;
    let mut left_link = link(&mut left, 1).await;
    let mut right_link = link(&mut right, 0).await;
    left.delay(1, 10 * WAIT).unwrap();
    left_link.try_send(Bytes::from_static(b"delayed")).unwrap();
    right_link
        .try_send(Bytes::from_static(b"immediate"))
        .unwrap();
    assert_eq!(frame(&mut left, 1).await, b"immediate".as_slice());
    assert!(
        timeout(Duration::from_millis(50), right.next_event())
            .await
            .is_err()
    );
    left.delay(1, Duration::ZERO).unwrap();
    assert_eq!(frame(&mut right, 0).await, b"delayed".as_slice());
}

#[tokio::test]
async fn saturation_resets_instead_of_skipping_frames_on_an_open_connection() {
    let (mut left, mut right) = pair(false).await;
    let mut old = link(&mut left, 1).await;
    let _old_reverse = link(&mut right, 0).await;
    assert!(left.isolate(1).is_err());
    assert!(left.heal(None).is_err());
    assert!(left.delay(1, Duration::ZERO).is_err());
    let payload = Bytes::from(vec![0; MAX_FRAME_LEN]);
    for _ in 0..3 {
        old.try_send(payload.clone()).unwrap();
    }
    let error = old.try_send(payload).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
    assert!(old.try_send(Bytes::from_static(b"later")).is_err());
    assert!(matches!(
        event(&mut left).await,
        PeerEvent::LinkDown { peer: 1, .. }
    ));
    assert!(matches!(
        event(&mut right).await,
        PeerEvent::LinkDown { peer: 0, .. }
    ));
    let mut left_link = link(&mut left, 1).await;
    let _right_link = link(&mut right, 0).await;
    left_link
        .send(&Bytes::from_static(b"after reset"))
        .await
        .unwrap();
    assert_eq!(frame(&mut right, 0).await, b"after reset".as_slice());
}

#[tokio::test]
async fn a_silent_handshake_does_not_delay_another_peer_or_outlive_the_listener() {
    let left = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let right = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_left = Peer {
        id: 0,
        addr: left.local_addr().unwrap().to_string(),
    };
    let peer_right = Peer {
        id: 1,
        addr: right.local_addr().unwrap().to_string(),
    };
    let mut acceptor = PeerTransport::start(right, local(1), &[peer_left], false).unwrap();
    let mut silent = TcpStream::connect(&peer_right.addr).await.unwrap();
    let mut dialer = PeerTransport::start(left, local(0), &[peer_right], false).unwrap();
    // neither waits until the silent one has used up HANDSHAKE_TIMEOUT
    let result = without_timers(async {
        let _links = tokio::join!(link(&mut acceptor, 0), link(&mut dialer, 1));
        drop(acceptor);
        silent.read_u8().await
    })
    .await;
    assert_eq!(
        result.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}
