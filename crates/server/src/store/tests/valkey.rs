//! a store whose log begins above slot 0, over valkey 9.2.2 itself. ignored by default; run with
//! VR_VALKEY_TEST=1 cargo test -p valkeyraft-server --lib store::tests::valkey:: -- --ignored (needs
//! docker and the image)

use valkeyraft_backend::FlaggedReader;
use valkeyraft_testbed::Kept;

use super::*;

mod recorded;

async fn digest(backend: &(Kept, tempfile::TempDir)) -> String {
    let mut stream = TcpStream::connect(backend.0.addr()).await.unwrap();
    stream.write_all(b"DEBUG DIGEST\r\n").await.unwrap();
    let mut reply = Vec::new();
    while !reply.ends_with(b"\n") {
        assert_ne!(stream.read_buf(&mut reply).await.unwrap(), 0);
    }
    let reply = String::from_utf8(reply).unwrap();
    // of an empty dataset it is zero
    assert!(
        reply.len() == 43 && !reply[1..].starts_with(&"0".repeat(40)),
        "{reply}"
    );
    reply
}

/// db, key and PEXPIRETIME of each key with a deadline, one past it too
async fn timed(addr: &str) -> Vec<String> {
    let mut reader = FlaggedReader::connect(addr).await.unwrap();
    let mut lines = Vec::new();
    for db in 0..16 {
        let mut cursor = 0;
        loop {
            let (next, keys) = reader.scan(db, cursor, 1000).await.unwrap();
            let timed = keys.into_iter().filter(|&(_, at)| at >= 0);
            lines.extend(timed.map(|(key, at)| format!("{db} {} {at}", key.escape_ascii())));
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
    }
    lines.sort();
    lines.dedup();
    lines
}

/// the digest and the sweep of the deadlines
async fn data(backend: &(Kept, tempfile::TempDir)) -> String {
    let timed = timed(&backend.0.addr()).await;
    assert!(!timed.is_empty());
    digest(backend).await + &timed.join(",")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn the_start_of_the_log_changes_no_verdict_and_no_data() {
    if std::env::var("VR_VALKEY_TEST").as_deref() != Ok("1") {
        eprintln!("skipped: set VR_VALKEY_TEST=1");
        return;
    }
    for seed in [1, 2] {
        let empty = async || {
            let lease = || valkeyraft_testbed::lease().expect("lease a backend");
            let backend = tokio::task::spawn_blocking(lease).await.unwrap();
            let dir = tempfile::tempdir().unwrap();
            let mut config = config_of(&backend.addr(), dir.path().to_str().unwrap());
            config.allow_insecure.insert("backend".into());
            config.lifecycle = crate::cluster_tests::container_feed();
            (config, (backend, dir))
        };
        let (_, (generator, _)) = empty().await;
        let mut conn = TcpStream::connect(generator.addr()).await.unwrap();
        let log = recorded::with_scripts(start::generated(seed), &mut conn).await;
        assert!(log.iter().filter(|value| start::refused(value)).count() > 50);
        start::the_start_changes_nothing(seed, &log, empty, data).await;
    }
}
