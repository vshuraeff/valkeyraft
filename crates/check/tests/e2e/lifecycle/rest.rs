//! Log cuts, transfers and restores with the data and the sessions of earlier slots.

use super::super::{
    admin::{start_node, wait_word},
    recovery::{
        assert_counts, count_quorum_writes, expand_to_three, report_field, start_sole_voter,
        wal_info,
    },
    save_backend,
};
use super::*;

fn restore_from(cluster: &Cluster, node: usize, backup: &Path, id: &str) -> Command {
    let mut restore = Command::new(binary());
    restore
        .args(["restore", "--config"])
        .arg(cluster.dir().join(format!("node{node}.toml")))
        .arg("--backup")
        .arg(backup)
        .args(["--restore-id", id]);
    restore
}

async fn fresh(cluster: &mut Cluster, node: usize) {
    cluster.kill(node);
    cluster.wipe_wal(node).unwrap();
    std::fs::create_dir_all(bases(cluster, node)).unwrap();
    cluster.restart_backend(node).await.unwrap();
}

/// a directory without the restore has another first state, even with the same list of voters
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn restore_needs_the_same_origin_and_an_explicit_single_voter() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    cluster.kill(0);
    let backups = export(&cluster, 0);
    cluster.restart(0).await.unwrap();
    cluster.quiesce(QUIESCE).await.unwrap();
    let saved = backup(&mut cluster.client(0), "three").await.unwrap();
    let file = cluster.dir().join("three.vrbackup");
    std::fs::rename(backups.join(&saved["name"]), &file).unwrap();
    let next = take(&mut cluster.client(2)).await.unwrap();
    let apart = cluster.dir().join("apart");
    std::fs::create_dir(&apart).unwrap();
    let old = apart.join(name(next));
    std::fs::copy(bases(&cluster, 2).join(name(next)), &old).unwrap();
    for node in 0..NODES {
        cluster.kill(node);
    }
    for node in 0..NODES {
        fresh(&mut cluster, node).await;
    }
    let restored = restore_from(&cluster, 0, &file, "partial")
        .output()
        .unwrap();
    assert!(restored.status.success(), "{restored:?}");
    std::fs::remove_dir(bases(&cluster, 2)).unwrap();
    let config = cluster.dir().join("node2.toml");
    let contents = std::fs::read_to_string(&config).unwrap();
    std::fs::write(config, format!("base_dir = {apart:?}\n{contents}")).unwrap();
    let wrong = restore_from(&cluster, 2, &file, "partial")
        .output()
        .unwrap();
    assert!(
        !wrong.status.success() && String::from_utf8_lossy(&wrong.stderr).contains("base_dir"),
        "{wrong:?}"
    );
    let from = cluster.log_len(2);
    cluster.start_node(2).unwrap();
    assert!(!cluster.wait_exit(2, READY_TIMEOUT).await.unwrap().success());
    assert!(cluster.log(2)[from..].contains("base_dir"));
    std::fs::remove_file(old).unwrap();
    for node in 0..NODES {
        start_node(&mut cluster, node).await;
    }
    let started = Instant::now();
    for node in 0..NODES {
        loop {
            let (_, status) = cluster.admin(node, "/status").await.unwrap();
            assert_eq!(cluster.admin(node, "/readyz").await.unwrap().0, 503);
            let refused = status.matches("\"refused\":\"first_state\"").count();
            if refused == if node == 0 { 2 } else { 1 } {
                break;
            }
            assert!(started.elapsed() < READY_TIMEOUT, "{node}: {status}");
            sleep(Duration::from_millis(25)).await;
        }
    }
    for node in [1, 2] {
        fresh(&mut cluster, node).await;
        if node == 2 {
            std::fs::remove_dir(bases(&cluster, 2)).unwrap();
        }
        let output = restore_from(&cluster, node, &file, "partial")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        cluster.start_node(node).unwrap();
    }
    for node in 0..NODES {
        cluster.wait_ready(node, READY_TIMEOUT).await.unwrap();
    }
    assert_converged(&cluster).await;
    for node in 0..NODES {
        cluster.kill(node);
    }
    // the next backup comes from one voter, with a write that the old file does not have
    fresh(&mut cluster, 0).await;
    let output = restore_from(&cluster, 0, &file, "one")
        .args(["--voters", "0"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    cluster.restart(0).await.unwrap();
    let mut client = cluster.client(0).with_mode(Mode::Quorum);
    client
        .query(cmd("SET").arg("one").arg("alone"))
        .await
        .unwrap();
    let saved = backup(&mut client, "single").await.unwrap();
    let single = cluster.dir().join("single.vrbackup");
    std::fs::rename(backups.join(&saved["name"]), &single).unwrap();
    fresh(&mut cluster, 0).await;
    let mut again = restore_from(&cluster, 0, &single, "again");
    let refused = again.output().unwrap();
    assert!(!refused.status.success(), "{refused:?}");
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("--voters"),
        "{refused:?}"
    );
    let accepted = again.args(["--voters", "0"]).output().unwrap();
    assert!(accepted.status.success(), "{accepted:?}");
    cluster.restart(0).await.unwrap();
    let got: String = cluster
        .client(0)
        .query_as(cmd("GET").arg("one"))
        .await
        .unwrap();
    assert_eq!(got, "alone");
    cluster.client(0).sync().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_restore_of_one_grows_to_three_voters() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    cluster.kill(VICTIM);
    let backups = export(&cluster, VICTIM);
    cluster.restart(VICTIM).await.unwrap();
    cluster.settled(0..NODES).await.unwrap();
    count_quorum_writes(&cluster, [0, 1, 2, 0]).await;
    let mut client = cluster.client(VICTIM).with_mode(Mode::Quorum);
    let reply = client
        .query(cmd("SET").arg("restored:before").arg("kept"))
        .await;
    assert_eq!(reply, Ok(Value::Okay));
    cluster.quiesce(QUIESCE).await.unwrap();
    let cluster_name = client.info().await.unwrap().0["cluster_name"].clone();
    let acl = client.query(cmd("ACL").arg("LIST")).await.unwrap();
    let deadline = client.query(cmd("PEXPIRETIME").arg("ll:t")).await.unwrap();
    assert!(matches!(deadline, Value::Int(ms) if ms > 0));
    let saved = backup(&mut client, "restore-single").await.unwrap();
    let input = cluster.dir().join("restore-single.vrbackup");
    std::fs::copy(backups.join(&saved["name"]), &input).unwrap();
    std::fs::set_permissions(&input, std::fs::Permissions::from_mode(0o400)).unwrap();
    let checked = verified(&input);
    assert_eq!(report_field(&checked, "cluster"), cluster_name);
    assert_eq!(report_field(&checked, "slot"), saved["slot"]);
    assert_eq!(report_field(&checked, "sha256"), saved["sha256"]);
    let expected = converge::snapshot(&cluster.backend_addrs()[VICTIM])
        .await
        .unwrap();
    assert_eq!(
        expected.marker.as_deref(),
        Some(report_field(&checked, "marker"))
    );
    drop(client);
    for node in 0..NODES {
        cluster.terminate(node).unwrap();
    }
    for node in 0..NODES {
        assert!(
            cluster
                .wait_exit(node, READY_TIMEOUT)
                .await
                .unwrap()
                .success()
        );
        let check = Command::new(binary())
            .arg("backup-verify")
            .arg(&input)
            .arg("--wal")
            .arg(cluster.dir().join(format!("node{node}")))
            .output()
            .unwrap();
        assert!(check.status.success(), "{check:?}");
        save_backend(&cluster, node).await;
    }
    std::fs::rename(
        cluster.dir().join("node0"),
        cluster.dir().join("node0-original"),
    )
    .unwrap();
    std::fs::create_dir_all(bases(&cluster, VICTIM)).unwrap();
    cluster.restart_backend(VICTIM).await.unwrap();
    let empty = converge::snapshot(&expected.addr).await.unwrap();
    assert_eq!(empty.keys, 0);
    assert_eq!(empty.marker, None);

    let mut restore = restore_from(&cluster, VICTIM, &input, "single-voter-rebuild");
    restore.args(["--voters", "0"]);
    let began = Instant::now();
    let done = restore.output().unwrap();
    assert!(done.status.success(), "{done:?}");
    let done = String::from_utf8(done.stdout).unwrap();
    assert_eq!(report_field(&done, "source cluster"), cluster_name);
    assert_eq!(report_field(&done, "restored slot"), saved["slot"]);
    let origin = report_field(&done, "restore identity");
    let info = wal_info(&cluster, VICTIM);
    assert_eq!(report_field(&info, "members"), "0");
    assert!(report_field(&info, "first").ends_with(&format!(" origin {origin}")));
    let lineage = report_field(&info, "lineage");
    assert_ne!(lineage, report_field(&checked, "lineage"));

    start_sole_voter(&mut cluster, VICTIM, lineage).await;
    let status = super::super::rollout::status(&cluster, VICTIM).await;
    assert!(
        status.contains(&format!("\"origin\":\"{origin}\"")),
        "{status}"
    );
    assert_eq!(converge::snapshot(&expected.addr).await.unwrap(), expected);
    assert_restored_data(&cluster, VICTIM, &acl, &deadline).await;
    let voters = expand_to_three(&mut cluster, VICTIM, lineage, "restore", began).await;
    for node in voters {
        assert_restored_data(&cluster, node, &acl, &deadline).await;
    }
}

async fn assert_restored_data(cluster: &Cluster, node: usize, acl: &Value, deadline: &Value) {
    let mut client = cluster.client(node);
    assert_eq!(
        call(&mut client, "GET restored:before").await,
        Value::BulkString(b"kept".to_vec())
    );
    assert_eq!(&call(&mut client, "ACL LIST").await, acl);
    assert_eq!(&call(&mut client, "PEXPIRETIME ll:t").await, deadline);
    assert_counts(cluster, node).await;
}

/// the log and the backend of 0 are lost. a base in a separate directory survives.
/// the replacement finds that file and a backend with an unfinished write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a_lost_log_needs_a_new_id_and_an_empty_backend() {
    use super::super::membership::{changes, edit_file, ring, until_member};

    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    cluster.quiesce(QUIESCE).await.unwrap();
    let next = take(&mut cluster.client(0)).await.unwrap();
    cluster.kill(0);
    let apart = cluster.dir().join("apart");
    std::fs::rename(bases(&cluster, 0), &apart).unwrap();
    let file = apart.join(name(next));
    let bytes = std::fs::read(&file).unwrap();
    cluster.wipe_wal(0).unwrap();
    cluster.restart_backend(0).await.unwrap();
    others_pass(&cluster).await;
    for voter in [1, 2] {
        assert!(number(&cluster, voter, "log_first_slot").await.unwrap() > 0);
        until_member(&cluster, voter, 0, &["view=0 "]).await;
    }

    let new = cluster.add_place().await.unwrap();
    assert_eq!(cluster.id(new), 3);
    edit_file(&cluster, new, |config| {
        config.insert("base_dir".into(), apart.to_str().unwrap().into());
    });
    cluster.start_node(new).unwrap();
    assert!(
        !cluster
            .wait_exit(new, READY_TIMEOUT)
            .await
            .unwrap()
            .success()
    );
    let log = cluster.log(new);
    assert!(
        log.contains("the WAL has no lineage") && log.contains(apart.to_str().unwrap()),
        "{log}"
    );
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert!(
        !names(&cluster.dir().join("node3/log"))
            .iter()
            .any(|f| f.ends_with(".seg"))
    );
    std::fs::rename(file, cluster.dir().join("saved.vrbase")).unwrap();

    // a pending marker without this node's record is no permission to flush
    super::super::recovery::leave_pending(&cluster, new).await;
    let addr = cluster.backend_addrs()[new].clone();
    let pending = converge::snapshot(&addr).await.unwrap();
    assert_eq!(pending.marker.as_deref(), Some("pending"));
    start_node(&mut cluster, new).await;
    wait_word(&cluster, new, "not_added").await;
    add(&cluster, 1, new).await;
    cluster
        .wait_log(new, INSTALLED, READY_TIMEOUT)
        .await
        .unwrap();
    wait_word(&cluster, new, "foreign_data").await;
    serves_nobody(&cluster, new, "ll:pass").await;
    assert_eq!(converge::snapshot(&addr).await.unwrap(), pending);

    cluster.kill(new);
    cluster.restart_backend(new).await.unwrap();
    let empty = converge::snapshot(&cluster.backend_addrs()[new])
        .await
        .unwrap();
    assert_eq!((empty.keys, empty.marker), (0, None));
    start_node(&mut cluster, new).await;
    wait_word(&cluster, new, "learner").await;
    let voters = [1, 2, new];
    follows(&cluster, &voters).await;
    changes(&cluster, 1, "REMOVE 0").await;
    changes(&cluster, 1, "PROMOTE 3").await;
    cluster.wait_ready(new, READY_TIMEOUT).await.unwrap();
    let addr = cluster.lane().peer_port(0);
    let refusal = ring(&cluster, new, &format!("ADD 0 127.0.0.1:{addr}")).await;
    assert!(refusal.contains("node id 0 was used before"), "{refusal}");
    let mut writer = cluster.client(new).with_mode(Mode::Quorum);
    assert_eq!(
        call(&mut writer, "SET after replacement").await,
        Value::Okay
    );
    cluster.settled(voters).await.unwrap();
    let acl = call(&mut cluster.client(1), "ACL LIST").await;
    for voter in voters {
        let mut client = cluster.client(voter);
        assert_eq!(client.info().await.unwrap().0["voters"], "1,2,3");
        assert_eq!(call(&mut client, "ACL LIST").await, acl);
        for (key, value) in [("ll:t", "v"), ("ll:pass", "2"), ("after", "replacement")] {
            let got: String = client.query_as(cmd("GET").arg(key)).await.unwrap();
            assert_eq!(got, value, "voter {voter}: {key}");
        }
    }
    follows(&cluster, &voters).await;
}

async fn call(client: &mut Client, words: &str) -> Value {
    let mut args = words.split(' ');
    client
        .query(cmd(args.next().unwrap()).arg(args.collect::<Vec<_>>()))
        .await
        .unwrap_or_else(|error| panic!("{words}: {error}"))
}

async fn kept(cluster: &Cluster, node: usize) {
    wait_word(cluster, node, "foreign_data").await;
    let got = call(&mut cluster.backend(node), "GET owner:card").await;
    assert_eq!(got, Value::BulkString(node.to_string().into_bytes()));
    assert!(
        matches!(cluster.client(node).info().await, Err(e) if e.to_string().contains("LOADING"))
    );
}

/// the first decision and a restart leave all three foreign datasets intact.
/// even after FLUSHALL, the library on the last backend prevents adoption.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn three_foreign_backends_wait_for_three_separate_releases() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    for node in 0..NODES {
        cluster.kill(node);
    }
    for node in 0..NODES {
        fresh(&mut cluster, node).await;
        let mut backend = cluster.backend(node);
        if node == 2 {
            call(&mut backend, "ACL SETUSER vr:old on").await;
            call(&mut backend, "ACL SETUSER foreign on").await;
            let library =
                "#!lua name=earlier\nserver.register_function('old', function() return 1 end)";
            backend
                .query(cmd("FUNCTION").arg("LOAD").arg(library))
                .await
                .unwrap();
            call(
                &mut backend,
                "CONFIG SET commandlog-execution-slower-than 0",
            )
            .await;
        }
        call(&mut backend, &format!("SET owner:card {node}")).await;
        if node == 2 {
            let log = call(&mut backend, "SLOWLOG GET -1").await;
            assert!(format!("{log:?}").contains("owner:card"), "{log:?}");
            call(
                &mut backend,
                "CONFIG SET commandlog-execution-slower-than 10000",
            )
            .await;
        }
    }
    let boot = [0, 1, 2].map(|node| cluster.log_len(node));
    for node in 0..NODES {
        start_node(&mut cluster, node).await;
    }
    for node in 0..NODES {
        kept(&cluster, node).await;
    }
    cluster.kill(0);
    for node in [1, 2] {
        let until = Instant::now() + READY_TIMEOUT;
        loop {
            let (_, status) = cluster.admin(node, "/status").await.unwrap();
            let cursor = status.split_once("\"first_open_slot\":").unwrap().1;
            if !cursor.starts_with('0') {
                break;
            }
            assert!(Instant::now() < until, "{status}");
            sleep(Duration::from_millis(25)).await;
        }
        kept(&cluster, node).await;
    }
    for node in [1, 2] {
        cluster.kill(node);
    }
    for node in 0..NODES {
        start_node(&mut cluster, node).await;
    }
    for (node, from) in boot.into_iter().enumerate() {
        kept(&cluster, node).await;
        assert!(!cluster.log(node)[from..].contains("backend_rebuild"));
    }
    // only node 0 can apply the first client entry
    cluster.kill(0);
    cluster.restart_backend(0).await.unwrap();
    cluster.restart(0).await.unwrap();
    let mut first = cluster.client(0).with_mode(Mode::Quorum);
    assert_eq!(call(&mut first, "SET adopted yes").await, Value::Okay);
    for node in [1, 2] {
        kept(&cluster, node).await;
    }
    cluster.kill(1);
    cluster.restart_backend(1).await.unwrap();
    cluster.restart(1).await.unwrap();
    kept(&cluster, 2).await;
    cluster.kill(2);
    let mut backend = cluster.backend(2);
    call(&mut backend, "CLIENT IMPORT-SOURCE ON").await;
    call(&mut backend, "FLUSHALL SYNC").await;
    start_node(&mut cluster, 2).await;
    wait_word(&cluster, 2, "foreign_data").await;
    let (_, status) = cluster.admin(2, "/status").await.unwrap();
    assert!(status.contains("\"libraries\":[\"earlier\"]"), "{status}");
    cluster.kill(2);
    for words in [
        "FLUSHALL SYNC",
        "FUNCTION FLUSH SYNC",
        "SCRIPT FLUSH SYNC",
        "COMMANDLOG RESET large-request",
        "COMMANDLOG RESET large-reply",
        "HOTKEYS RESET",
    ] {
        assert_eq!(call(&mut backend, words).await, Value::Okay);
    }
    let backups = export(&cluster, 2);
    cluster.restart(2).await.unwrap();
    cluster.quiesce(QUIESCE).await.unwrap();
    let mut last = cluster.client(2);
    for words in [
        "SLOWLOG GET -1",
        "COMMANDLOG GET -1 slow",
        "COMMANDLOG GET -1 large-reply",
        "COMMANDLOG GET -1 large-request",
        "HOTKEYS GET",
    ] {
        let answer = call(&mut last, words).await;
        assert!(!format!("{answer:?}").contains("owner:card"), "{words}");
    }
    assert_same_acl(&cluster).await;
    assert_converged(&cluster).await;
    let saved = backup(&mut last, "clean").await.unwrap();
    let loaded = scratch(&cluster, &backups.join(&saved["name"])).await;
    let mut connection = converge::connect(&loaded.addr).await.unwrap();
    let libraries: Value = cmd("FUNCTION")
        .arg("LIST")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(libraries, Value::Array(Vec::new()));
}

/// a voter without the prefix can still vote for later slots. the other voter is down.
/// after the install the lowest id must scan its backend again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn quorum_during_transfer_and_reap_after_install() {
    let settings = "base_every_bytes = 1099511627776\nbase_every_slots = 4294967296\ntransfer_rate_mb_s = 1\ntransfer_hold_slots = 1000000\n";
    let mut cluster = cluster_with(Turn::Alone, settings).await;
    fill_noise(&cluster, 6).await;
    let from = cluster.log_len(0);
    left_behind(&cluster).await.heal(None).await.unwrap();
    let peer = donor(&cluster, VICTIM).await;
    let down = 3 - peer;
    cluster.kill(down);
    let mut writer = cluster.client(peer).with_mode(Mode::Quorum);
    assert_eq!(call(&mut writer, "SET during transfer").await, Value::Okay);
    assert_eq!(donor(&cluster, VICTIM).await, peer);
    assert!(!cluster.log(0)[from..].contains(INSTALLED));
    installed(&cluster, from).await;
    cluster.restart(down).await.unwrap();
    cluster.quiesce(QUIESCE).await.unwrap();
    assert_eq!(
        call(&mut cluster.client(0), "GET during").await,
        Value::BulkString(b"transfer".to_vec())
    );

    let before = super::super::reap::reaped(&cluster, 0).await;
    call(&mut writer, "SELECT 3").await;
    call(&mut writer, "SET after expired PX 500").await;
    cluster.quiesce(QUIESCE).await.unwrap();
    let until = Instant::now() + READY_TIMEOUT;
    while super::super::reap::reaped(&cluster, 0).await == before {
        assert!(Instant::now() < until, "no reap after the install");
        sleep(Duration::from_millis(100)).await;
    }
    assert_converged(&cluster).await;
    for node in 0..NODES {
        let mut backend = cluster.backend(node);
        call(&mut backend, "SELECT 3").await;
        assert_eq!(call(&mut backend, "DBSIZE").await, Value::Int(0));
    }
}

/// each origin sends a value larger than an apply batch. lose a node at the rotation
/// and check every acknowledged key after the restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn large_entries_from_all_origins_across_a_rotation() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let from = cluster.log_len(0);
    cluster
        .client(0)
        .failpoint("after-segment-rename", 1)
        .await
        .unwrap();
    let mut written = 0;
    let write = async |node: usize, key: usize| {
        let mut client = cluster
            .client(node)
            .with_mode(Mode::Quorum)
            .with_timeout(READY_TIMEOUT);
        let bytes = vec![key as u8; 9 * MIB];
        let mut set = cmd("SET");
        set.arg(format!("large:{key}")).arg(bytes.as_slice());
        assert_eq!(client.query(&set).await, Ok(Value::Okay));
    };
    for node in 0..NODES {
        write(node, written).await;
        written += 1;
    }
    while !cluster.log(0)[from..].contains("failpoint after-segment-rename fired") {
        assert!(written < 16, "no rotation");
        write(1 + written % 2, written).await;
        written += 1;
    }
    assert!(!cluster.wait_exit(0, READY_TIMEOUT).await.unwrap().success());
    cluster.restart(0).await.unwrap();
    assert_converged(&cluster).await;
    for key in 0..written {
        let mut backend = cluster.backend(0);
        let read: Vec<u8> = backend
            .query_as(cmd("GET").arg(format!("large:{key}")))
            .await
            .unwrap();
        assert!(
            read.len() == 9 * MIB && read.iter().all(|&byte| byte == key as u8),
            "key {key}"
        );
    }
}

/// the same watched value on three nodes whose logs start at different slots
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn watch_across_three_bases_and_large_batches() {
    let cluster = cluster_with(Turn::Any, BY_HAND).await;
    let mut clients = [0, 1, 2].map(|i| cluster.client(i).with_mode(Mode::Full));
    call(&mut clients[0], "SET cas 0").await;
    for client in &mut clients {
        call(client, "WATCH cas").await;
    }
    let mut previous = base(&cluster).await;
    for node in [1, 2] {
        for _ in 0..3 {
            let mut client = cluster.client(node);
            call(&mut client, "INCR padding").await;
            take(&mut client).await.unwrap();
        }
        let first = number(&cluster, node, "log_first_slot").await.unwrap() as u64;
        assert!(first > previous, "{node}: {first} after {previous}");
        previous = first;
    }
    for round in 0..6 {
        for client in &mut clients {
            if round != 0 {
                call(client, "WATCH cas").await;
            }
            let seen: u64 = client.query_as(cmd("GET").arg("cas")).await.unwrap();
            assert_eq!(seen, round);
            call(client, "MULTI").await;
            call(client, &format!("SET cas {}", seen + 1)).await;
        }
        let [a, b, c] = &mut clients;
        let (x, y, z) = tokio::join!(call(a, "EXEC"), call(b, "EXEC"), call(c, "EXEC"));
        let replies = [x, y, z];
        assert_eq!(
            replies.iter().filter(|r| **r == Value::Nil).count(),
            2,
            "{replies:?}"
        );
        assert!(replies.contains(&Value::Array(vec![Value::Okay])));
    }
    let counters: Vec<u64> = finals(&cluster, cmd("GET").arg("cas")).await;
    assert_eq!(counters, [6; NODES]);
    for batch in 0..64 {
        let mut set = cmd("MSET");
        for i in 0..1000 {
            set.arg(format!("new:{batch}:{i}")).arg(i);
        }
        assert_eq!(
            clients[batch % NODES].query(&set).await.unwrap(),
            Value::Okay
        );
    }
    assert_converged(&cluster).await;
    let mut previous: Option<(u64, Vec<u8>)> = None;
    for (node, client) in clients.iter_mut().enumerate() {
        let next = take(client).await.unwrap();
        let file = std::fs::read(bases(&cluster, node).join(name(next))).unwrap();
        let tail = &file[file.len() - 56..];
        let field = |at| u64::from_be_bytes(tail[at..at + 8].try_into().unwrap()) as usize;
        let from = 8 + field(0);
        let table = &file[from..from + field(8)];
        assert!(!table.is_empty());
        if let Some((at, bytes)) = &previous {
            assert_eq!(*at, next);
            assert!(
                table == bytes.as_slice(),
                "different touch table at {next} on node {node}"
            );
        }
        previous = Some((next, table.to_vec()));
    }
}

/// the store stays with the operator. only the log moves past the user's deletion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a_log_only_install_ends_the_old_session() {
    let cluster = cluster_with(Turn::Any, BY_HAND).await;
    let mut admin = cluster.client(1);
    call(&mut admin, "ACL SETUSER old on >one ~* +@all").await;
    cluster.quiesce(QUIESCE).await.unwrap();
    let mut session = cluster.client(0).with_auth("old", "one");
    session.info().await.unwrap();
    cluster.pause(0).unwrap();
    cluster.restart_backend_under_node(0).await.unwrap();
    let mut backend = cluster.backend(0);
    call(&mut backend, "SET owner:card kept").await;
    cluster.resume(0).unwrap();
    // a delivery makes the idle store notice that the process has changed
    call(&mut admin, "SET before replace").await;
    wait_word(&cluster, 0, "foreign_data").await;
    let from = cluster.log_len(0);
    for peer in others() {
        cluster.client(peer).isolate(0).await.unwrap();
    }
    assert_eq!(call(&mut admin, "ACL DELUSER old").await, Value::Int(1));
    call(&mut admin, "ACL SETUSER old on >two ~* +get").await;
    others_pass(&cluster).await;
    let held = session.query(cmd("GET").arg("ll:pass")).await;
    assert!(
        matches!(&held, Err(CallError::Failed(s)) if s.contains("LOADING"))
            || matches!(&held, Err(CallError::Unknown(s)) if s.contains("CLUSTERDOWN")),
        "{held:?}"
    );
    for peer in others() {
        cluster.client(peer).heal(Some(0)).await.unwrap();
    }
    installed(&cluster, from).await;
    wait_word(&cluster, 0, "foreign_data").await;
    assert_eq!(
        call(&mut backend, "GET owner:card").await,
        Value::BulkString(b"kept".to_vec())
    );
    cluster.restart_backend_under_node(0).await.unwrap();
    cluster.settled([0]).await.unwrap();
    let result = session.query(cmd("GET").arg("ll:pass")).await;
    assert!(matches!(result, Err(CallError::Unknown(_))), "{result:?}");
    let mut new = cluster.client(0).with_auth("old", "two");
    assert_eq!(
        call(&mut new, "GET ll:pass").await,
        Value::BulkString(b"2".to_vec())
    );
    assert_converged(&cluster).await;
}

/// after a failed feed the named file suffices for the next start
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a_failed_feed_keeps_the_install_for_the_next_start() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    // a kill in the middle of a batch leaves a marker that no start goes on from
    cluster.quiesce(QUIESCE).await.unwrap();
    cluster.kill(0);
    others_pass(&cluster).await;
    let path = node_file(&cluster);
    let right = std::fs::read_to_string(&path).unwrap();
    let wrong = right
        .lines()
        .map(|line| {
            if line.starts_with("feed_advertise") {
                "feed_advertise = \"127.0.0.1\""
            } else {
                line
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert_ne!(right, wrong);
    std::fs::write(&path, wrong).unwrap();
    let from = cluster.log_len(0);
    cluster.start_node(0).unwrap();
    assert!(!cluster.wait_exit(0, READY_TIMEOUT).await.unwrap().success());
    let log = cluster.log(0)[from..].to_owned();
    for part in [INSTALLED, "feed_advertise", "feed_listen"] {
        assert!(log.contains(part), "no {part} in {log}");
    }
    let at = installed(&cluster, from).await;
    assert_eq!(files(&cluster), [name(at)]);
    std::fs::write(&path, right).unwrap();
    let from = cluster.log_len(0);
    cluster.restart(0).await.unwrap();
    assert_eq!(begins(&cluster, from).await, at.to_string());
    assert_converged(&cluster).await;
    assert_eq!(number(&cluster, 0, "base_fetched_total").await, Some(0));
}

/// same data size and one interval after the last file, with short and long histories
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn restart_after_one_and_ten_intervals() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let mut client = cluster.client(0);
    for interval in 1..=10 {
        let newest = take(&mut client).await.unwrap();
        fill(&cluster, 8).await;
        if matches!(interval, 1 | 10) {
            cluster.quiesce(QUIESCE).await.unwrap();
            let base = base(&cluster).await;
            if interval == 10 {
                assert!(base > 0);
            }
            cluster.kill(0);
            cluster.restart_backend(0).await.unwrap();
            let from = cluster.log_len(0);
            let start = Instant::now();
            cluster.restart(0).await.unwrap();
            println!(
                "interval {interval}, base {base}, ready in {:?}",
                start.elapsed()
            );
            assert_eq!(begins(&cluster, from).await, newest.to_string());
            client = cluster.client(0);
            assert_converged(&cluster).await;
        } else {
            cluster.settled([0]).await.unwrap();
        }
    }
}
