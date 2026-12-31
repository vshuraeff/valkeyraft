//! decisions C8 to C10: a running node takes a base file of its backend, comes back from it, and cuts its log to
//! it. the thresholds of a scenario say whether a node does so by itself, or RING DEBUG TAKE alone

use std::{
    collections::HashMap,
    os::unix::fs::{FileExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use redis::{Value, cmd, pipe};
use tokio::{task::JoinHandle, time::sleep};
use valkeyraft_check::{
    client::{CallError, Client, Mode},
    cluster::{
        Cluster, ClusterOpts, IMAGE, PROFILE_OPTS, READY_TIMEOUT, Turn, docker, valkey_flags,
    },
    converge,
};
use valkeyraft_testbed::LastWill;

use super::{
    Crash, G2Load, NODES, QUIESCE,
    admin::{start_node, wait_word},
    apply::restart_in,
    assert_converged, finals, g2_after, g2_finish, join,
    membership::{add, add_learner, comes, follows, serves_nobody},
    reach,
    recovery::wal_info,
    rollout::binary,
    start,
};

#[path = "lifecycle/rest.rs"]
mod rest;

const VICTIM: usize = 0;
/// longer than all the steps of a take together, each with a restart of its node
const LOAD_LIMIT: Duration = Duration::from_secs(180);

async fn cluster(turn: Turn) -> Cluster {
    cluster_with(turn, "").await
}

async fn cluster_with(turn: Turn, settings: &'static str) -> Cluster {
    cluster_of(ClusterOpts {
        turn,
        settings,
        ..ClusterOpts::default()
    })
    .await
}

async fn cluster_of(opts: ClusterOpts) -> Cluster {
    let cluster = start(ClusterOpts {
        debug_faults: true,
        log_filter: Some("info".into()),
        ..opts
    })
    .await;
    cluster.settled(0..3).await.expect("settled");
    // more than the counter of the load: other types, a deadline and a user
    let mut client = cluster.client(1);
    let mut data = pipe();
    data.cmd("HSET").arg("ll:h").arg(&["f", "1", "g", "2"]);
    data.cmd("ZADD").arg("ll:z").arg(&["1.5", "m", "2", "n"]);
    data.cmd("RPUSH").arg("ll:l").arg(&["a", "b", "c"]);
    data.cmd("SET").arg("ll:t").arg(&["v", "EX", "3600"]);
    data.cmd("ACL").arg("SETUSER").arg("ll").arg("on");
    client.query_pipe(&data).await.expect("the first data");
    cluster
}

/// `next` of the file, or why there is none
pub(super) async fn take(client: &mut Client) -> Result<u64, CallError> {
    match client.query(cmd("RING").arg("DEBUG").arg("TAKE")).await? {
        Value::Int(next) => Ok(next as u64),
        answer => panic!("{answer:?}"),
    }
}

/// what lies in the base directory of the node
fn files(cluster: &Cluster) -> Vec<String> {
    names(&bases(cluster, VICTIM))
}

fn bases(cluster: &Cluster, node: usize) -> PathBuf {
    cluster.dir().join(format!("node{node}/bases"))
}

fn names(dir: &Path) -> Vec<String> {
    let names = std::fs::read_dir(dir).expect("a directory of a node");
    let mut names: Vec<_> = names
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

const BEGINS: &str = "the store begins next=";

/// the slot behind these words in the log of the node, from this length of it on
async fn slot(cluster: &Cluster, from: usize, words: &str) -> String {
    let log = cluster
        .wait_log_since(VICTIM, from, words, READY_TIMEOUT)
        .await
        .expect(words);
    let (_, line) = log.rsplit_once(words).unwrap();
    line.split_whitespace().next().unwrap().into()
}

async fn begins(cluster: &Cluster, from: usize) -> String {
    slot(cluster, from, BEGINS).await
}

/// the rest of the load and of its checks, after the last outage of the node. `at_us` is the begin of the first
/// one: between two of them a slow disk leaves more refused calls than writes
async fn ends(cluster: &Cluster, load: G2Load, at_us: u64, restarted_us: u64) {
    let G2Load {
        rec,
        limit,
        stop,
        tasks,
    } = load;
    cluster.settled([VICTIM]).await.expect("settled");
    let crash = Crash {
        at_us,
        restarted_us,
        serving_us: rec.now_us(),
        node: VICTIM,
    };
    let _ = reach(|| rec.ops(), limit, |ops| g2_after(ops, "g2:c", &crash)).await;
    stop.store(true, Ordering::Relaxed);
    g2_finish(cluster, &rec, tasks, crash).await;
}

/// with writes all the time: the node takes two files, its backend restarts empty, and the node builds it from
/// the newer one and the log above. then it does so at a start
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c9_an_empty_backend_comes_back_from_a_file_that_its_node_took() {
    let mut cluster = cluster(Turn::Any).await;
    let load = G2Load::start(&cluster, LOAD_LIMIT).await;
    let mut client = cluster.client(VICTIM);
    let first = take(&mut client).await.expect("a base file");
    let next = take(&mut client).await.expect("a second base file");
    assert!(first < next, "{first}, {next}");
    assert_eq!(files(&cluster), [name(first), name(next)]);

    let (at_us, from) = (load.rec.now_us(), cluster.log_len(VICTIM));
    let emptied = cluster.restart_backend_under_node(VICTIM).await;
    emptied.expect("an empty backend");
    let checked = slot(&cluster, from, "base file checked next=").await;
    assert_eq!(checked, next.to_string());
    cluster.settled([VICTIM]).await.expect("settled");
    // the log of the store began at the file already: the take has cut it there
    assert!(!cluster.log(VICTIM)[from..].contains(BEGINS));

    cluster.kill(VICTIM);
    let emptied = cluster.restart_backend(VICTIM).await;
    emptied.expect("an empty backend");
    let from = cluster.log_len(VICTIM);
    cluster
        .restart(VICTIM)
        .await
        .expect("a start from the file");
    let restarted_us = load.rec.now_us();
    assert_eq!(begins(&cluster, from).await, next.to_string());
    ends(&cluster, load, at_us, restarted_us).await;
}

/// the node ends at each step of a take, and starts beside an empty backend. a file has its name only from the
/// rename on, and then the node comes back from it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c8_a_kill_at_each_step_of_a_take_loses_nothing() {
    let mut cluster = cluster(Turn::Any).await;
    let load = G2Load::start(&cluster, LOAD_LIMIT).await;
    let (mut kept, mut outage) = (0, (u64::MAX, 0));
    for (point, named) in [
        ("after-take-hold", false),
        ("after-take-stream", false),
        ("after-take-sync", false),
        ("after-take-log-sync", false),
        ("after-take-rename", true),
        ("after-take-cut", true),
    ] {
        cluster.settled([VICTIM]).await.expect("settled");
        let mut client = cluster.client(VICTIM);
        client.failpoint(point, 1).await.expect("arm the failpoint");
        let at_us = load.rec.now_us();
        let taken = take(&mut client).await;
        assert!(
            matches!(taken, Err(CallError::Unknown(_))),
            "{point}: {taken:?}"
        );
        let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
        assert!(!status.expect("the node ends").success(), "{point}");
        let part = usize::from(!named);
        kept += usize::from(named);
        let found = files(&cluster);
        assert_eq!(found.len(), kept + part, "{point}: {found:?}");
        assert_eq!(found.contains(&"take.part".into()), !named, "{point}");

        let emptied = cluster.restart_backend(VICTIM).await;
        emptied.expect("an empty backend");
        let from = cluster.log_len(VICTIM);
        cluster.restart(VICTIM).await.expect(point);
        outage = (outage.0.min(at_us), load.rec.now_us());
        let found = files(&cluster);
        assert_eq!(found.len(), kept, "{point}: {found:?}");
        let newest = found.last().map_or(0, |name| name[..20].parse().unwrap());
        assert_eq!(begins(&cluster, from).await, newest.to_string(), "{point}");
    }
    ends(&cluster, load, outage.0, outage.1).await;
}

/// no node takes a file by itself, whatever the load is
const BY_HAND: &str = "base_every_bytes = 1099511627776\nbase_every_slots = 4294967296\n";
const MIB: usize = 1 << 20;

/// a number of RING INFO, none for one that is not known
async fn number(cluster: &Cluster, node: usize, name: &str) -> Option<i64> {
    let info = cluster.client(node).info().await.expect("RING INFO");
    info.num(name)
}

async fn base(cluster: &Cluster) -> u64 {
    let base = number(cluster, VICTIM, "log_first_slot").await;
    base.expect("log_first_slot") as u64
}

/// so many values of 1 MiB, by another node than the one that is watched. they take the place of each other
async fn fill(cluster: &Cluster, mib: usize) {
    let mut client = cluster.client(1);
    for part in 0..mib {
        let mut set = cmd("SET");
        set.arg(format!("ll:big:{}", part % 8)).arg(vec![b'x'; MIB]);
        assert_eq!(client.query(&set).await, Ok(Value::Okay));
    }
}

/// more than one segment of the log, which holds a value in the vote and in the decision
const SEGMENT: usize = 40;

/// the node ends at each step of a rotation, of a cut and of a take without room, and starts beside an empty
/// backend. so its new dataset is that of the newest file and of the log that is left
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c8_a_kill_at_each_step_of_a_cut_loses_nothing() {
    // it writes some GB, and the others would lose their quorum to a slow disk
    let mut cluster = cluster_with(Turn::Alone, BY_HAND).await;
    let load = G2Load::start(&cluster, 2 * LOAD_LIMIT).await;
    let mut outage = (u64::MAX, 0);
    let mut kept = Vec::new();
    for _ in 0..2 {
        fill(&cluster, SEGMENT).await;
        kept.push(take(&mut cluster.client(VICTIM)).await.expect("a file"));
    }
    for (point, tight) in [
        ("after-active-sync", false),
        ("after-segment-create", false),
        ("after-segment-write", false),
        ("after-segment-sync", false),
        ("after-segment-rename", false),
        ("after-segment-dir-sync", false),
        ("after-base-sync", false),
        ("after-segment-remove", false),
        ("after-removal-dir-sync", false),
        ("after-log-cut", false),
        ("after-old-files", false),
        ("after-base-sync", true),
        ("after-log-cut", true),
    ] {
        others_cut(&cluster).await;
        let mut client = cluster.client(VICTIM);
        let rotates = ["active", "segment-create", "segment-write", "segment-sync"]
            .iter()
            .chain(&["segment-rename", "segment-dir"])
            .any(|step| point.contains(step));
        if !rotates {
            fill(&cluster, SEGMENT).await;
            client.sync().await.expect("RING SYNC");
        }
        if tight {
            let room = std::fs::metadata(newest(&cluster)).unwrap().len() * 5 / 2;
            debug(&mut client, &["ROOM", &room.to_string()]).await;
        }
        client.failpoint(point, 1).await.expect("arm the failpoint");
        let (at_us, oldest) = (load.rec.now_us(), oldest_segment(&cluster));
        if rotates {
            fill(&cluster, SEGMENT).await;
        } else {
            let taken = take(&mut client).await;
            assert!(
                matches!(taken, Err(CallError::Unknown(_))),
                "{point}: {taken:?}"
            );
        }
        let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
        assert!(!status.expect("the node ends").success(), "{point}");
        let emptied = cluster.restart_backend(VICTIM).await;
        emptied.expect("an empty backend");
        let from = cluster.log_len(VICTIM);
        cluster.restart(VICTIM).await.expect(point);
        outage = (outage.0.min(at_us), load.rec.now_us());

        let found = files(&cluster);
        let slots = found.iter().map(|name| name[..20].parse().unwrap());
        let slots: Vec<u64> = slots.collect();
        let newest = *slots.last().unwrap();
        assert_eq!(begins(&cluster, from).await, newest.to_string(), "{point}");
        // with room the cut goes to the file beside the new one, and without it to the one that stays
        let expected = if rotates { kept[0] } else { kept[1] };
        assert_eq!(base(&cluster).await, expected, "{point}");
        let takes = !rotates && !tight;
        let left = kept.len() + usize::from(takes) - usize::from(point == "after-old-files");
        assert_eq!(slots.len(), left, "{point}: {found:?}");

        others_cut(&cluster).await;
        if !rotates {
            fill(&cluster, SEGMENT).await;
        }
        if tight {
            // the older file is below the base by now. it goes without a cut of its own
            let room = std::fs::metadata(self::newest(&cluster)).unwrap().len() * 5 / 2;
            debug(&mut cluster.client(VICTIM), &["ROOM", &room.to_string()]).await;
        }
        let next = take(&mut cluster.client(VICTIM)).await.expect("a file");
        let tight_total = number(&cluster, VICTIM, "base_tight_total").await;
        assert_eq!(tight_total, Some(i64::from(tight)), "{point}");
        kept = vec![newest, next];
        // what the stop left there goes with the next cut. a take without room had its cut already
        let left = oldest_segment(&cluster);
        assert!(tight || oldest < left, "{point}: {oldest} and {left}");
        let names: Vec<_> = kept.iter().map(|&slot| name(slot)).collect();
        assert_eq!(files(&cluster), names);
        assert_eq!(base(&cluster).await, kept[0], "{point}");
    }
    ends(&cluster, load, outage.0, outage.1).await;
}

/// so the logs of a run stay at a few segments. nothing that the victim still needs goes: it has it all
async fn others_cut(cluster: &Cluster) {
    cluster.settled([VICTIM]).await.expect("settled");
    for node in (0..NODES).filter(|&node| node != VICTIM) {
        take(&mut cluster.client(node)).await.expect("a file");
    }
}

fn name(next: u64) -> String {
    format!("{next:020}.vrbase")
}

/// the newest base file of node 0
pub(super) fn newest(cluster: &Cluster) -> PathBuf {
    let names = files(cluster).into_iter();
    let newest = names.filter(|name| name.ends_with(".vrbase")).max();
    bases(cluster, VICTIM).join(newest.expect("a base file"))
}

fn oldest_segment(cluster: &Cluster) -> String {
    let log = names(&cluster.dir().join(format!("node{VICTIM}/log")));
    let segments = log.into_iter().filter(|name| name.ends_with(".seg"));
    segments.min().expect("a segment")
}

async fn debug(client: &mut Client, args: &[&str]) {
    let mut ring = cmd("RING");
    let reply = client.query(ring.arg("DEBUG").arg(args)).await;
    assert!(
        matches!(reply, Ok(Value::Okay | Value::Int(_))),
        "{args:?}: {reply:?}"
    );
}

/// under a load that does not end, each node takes a file at each threshold by itself. the log on the disk, the
/// memory and the number of files stand still from some interval on
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c8_under_a_constant_load_the_log_and_the_memory_reach_a_plateau() {
    const EVERY: u64 = 16 << 20;
    const SEGMENT: u64 = 64 << 20;
    const TAKES: usize = 24;
    let settings = "base_every_bytes = 16777216\nbase_min_interval_s = 0\nbase_size_ratio = 0\n";
    let cluster = cluster_with(Turn::Alone, settings).await;
    let writers = (0..NODES * 2).map(|writer| {
        let mut client = cluster.client(writer % NODES);
        tokio::spawn(async move {
            for turn in 0.. {
                let mut set = cmd("SET");
                set.arg(format!("ll:{writer}:{}", turn % 8))
                    .arg(vec![b'x'; 64 << 10]);
                assert_eq!(client.query(&set).await, Ok(Value::Okay));
                // at most 24 MiB in a second. on a fast disk a take met the child of the last one, which the backend
                // had not reaped yet, and waited a second, in which the log grew by eight intervals
                sleep(Duration::from_millis(16)).await;
            }
        })
    });
    let writers: Vec<_> = writers.collect();
    // the most of each half: bytes of the log, of memory, and files
    let mut most = [[[0; 3]; 2]; NODES];
    let until = Instant::now() + LOAD_LIMIT;
    loop {
        let mut over = true;
        for (node, most) in most.iter_mut().enumerate() {
            let takes = cluster.log(node).matches("event=\"log_cut\"").count();
            over &= takes >= TAKES;
            let metrics = cluster.admin(node, "/metrics").await.expect("/metrics").1;
            let wal = metrics
                .lines()
                .find_map(|l| l.strip_prefix("valkeyraft_wal_bytes "));
            let wal = wal.expect("wal_bytes").parse().unwrap();
            let files = names(&bases(&cluster, node)).len() as u64;
            let seen = [wal, cluster.memory(node).unwrap(), files];
            let half = &mut most[usize::from(takes >= TAKES / 2)];
            *half = std::array::from_fn(|i| seen[i].max(half[i]));
        }
        if over {
            break;
        }
        assert!(
            Instant::now() < until,
            "no node may stop its takes: {most:?}"
        );
        assert!(
            writers.iter().all(|writer| !writer.is_finished()),
            "the load ended"
        );
        sleep(Duration::from_millis(200)).await;
    }
    for writer in &writers {
        writer.abort();
    }
    println!("the most of each half, by node: {most:?}");
    for [first, second] in most {
        // two intervals, spread by node, the slots of a take, and the segments at both ends
        assert!(second[0] <= 3 * EVERY + 2 * SEGMENT, "{second:?}");
        // whole segments go. without a cut the second half would add twelve intervals, three times as much, to the log
        // and to the memory. a short first half can miss the peak of the memory
        assert!(second[0] <= first[0] + SEGMENT, "{first:?}, {second:?}");
        assert!(second[1] <= first[1] + SEGMENT, "{first:?}, {second:?}");
        // two, the one in work, and the one that waits for its removal
        assert!(second[2] <= 4, "{second:?}");
    }
    for node in 0..NODES {
        assert_eq!(
            number(&cluster, node, "base_takes_failed_in_row").await,
            Some(0)
        );
        let peak = number(&cluster, node, "base_log_slots_peak").await;
        assert!(peak.is_some_and(|peak| peak > 0), "{peak:?}");
    }
    assert_converged(&cluster).await;
}

/// a wrong byte in the file beside the new one, two backups, and room for two files. the log
/// begins at a file that was read each time, and the node comes back from what is left
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c8_each_cut_goes_to_a_file_that_was_read() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let backups = with_backups(&mut cluster, 0).await;
    let load = G2Load::start(&cluster, LOAD_LIMIT).await;
    let mut client = cluster.client(VICTIM);
    let first = take(&mut client).await.expect("a file");
    assert_eq!(base(&cluster).await, 0, "one file is not two");
    let second = take(&mut client).await.expect("a file");
    assert_eq!(base(&cluster).await, first);

    let mut bytes = std::fs::read(newest(&cluster)).unwrap();
    bytes[20] ^= 1;
    std::fs::write(newest(&cluster), bytes).unwrap();
    let third = take(&mut client).await.expect("a file");
    let bad = name(second).replace("vrbase", "bad");
    let listed = |names: &[&String]| {
        let found = files(&cluster).into_iter();
        let found: Vec<_> = found.filter(|name| name != "refused").collect();
        assert!(
            found.iter().eq(names.iter().copied()),
            "{found:?}, {names:?}"
        );
    };
    listed(&[&name(first), &bad, &name(third)]);
    assert_eq!(base(&cluster).await, first);
    let fourth = take(&mut client).await.expect("a file");
    listed(&[&bad, &name(third), &name(fourth)]);
    assert_eq!(base(&cluster).await, third);

    // C14
    for label in ["one", "two"] {
        backup(&mut client, label).await.expect("a backup");
        listed(&[&bad, &name(third), &name(fourth)]);
        assert_eq!(base(&cluster).await, third);
    }
    let backups = names(&backups);
    assert_eq!(backups.len(), 2, "{backups:?}");
    assert!(
        backups.iter().all(|name| name.starts_with("stand-")),
        "{backups:?}"
    );

    // the bad one takes room too
    let room = std::fs::metadata(newest(&cluster)).unwrap().len() * 7 / 2;
    debug(&mut client, &["ROOM", &room.to_string()]).await;
    let mut kept = fourth;
    for tight in 1..=3 {
        let next = take(&mut client).await.expect("a file");
        listed(&[&bad, &name(kept), &name(next)]);
        assert_eq!(base(&cluster).await, kept);
        assert_eq!(
            number(&cluster, VICTIM, "base_tight_total").await,
            Some(tight)
        );
        kept = next;
    }

    let at_us = load.rec.now_us();
    cluster.kill(VICTIM);
    let emptied = cluster.restart_backend(VICTIM).await;
    emptied.expect("an empty backend");
    let from = cluster.log_len(VICTIM);
    cluster.restart(VICTIM).await.expect("a start");
    let restarted_us = load.rec.now_us();
    assert_eq!(begins(&cluster, from).await, kept.to_string());
    ends(&cluster, load, at_us, restarted_us).await;
}

/// all three nodes lose their base files, and their logs begin above slot 0. nothing can build a backend again
/// then, so no node flushes the one that it has. they wait until the files are there again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c8_nodes_without_their_files_flush_no_backend() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let mut client = cluster.client(1);
    let mut from = [0; NODES];
    for node in 0..NODES {
        for write in 0..2 {
            let mut set = cmd("SET");
            set.arg(format!("ll:{node}:{write}")).arg(write);
            assert_eq!(client.query(&set).await, Ok(Value::Okay));
            cluster.quiesce(QUIESCE).await.expect("quiesce");
            take(&mut cluster.client(node)).await.expect("a file");
        }
        let base = number(&cluster, node, "log_first_slot").await;
        assert!(base.is_some_and(|base| base > 0), "node {node}: {base:?}");
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let held = async |cluster: &Cluster| {
        let mut held = Vec::new();
        for node in 0..NODES {
            let mut backend = cluster.backend(node);
            let server: String = backend.query_as(cmd("INFO").arg("server")).await.unwrap();
            let run_id = server.lines().find(|line| line.starts_with("run_id:"));
            let keys: i64 = backend.query_as(&cmd("DBSIZE")).await.unwrap();
            held.push((run_id.expect("run_id").to_owned(), keys));
        }
        (
            held,
            valkeyraft_check::converge::compare(&cluster.backend_addrs())
                .await
                .unwrap(),
        )
    };
    let before = held(&cluster).await;
    assert!(before.1.equal(), "{}", before.1);
    let aside = |node: usize| cluster.dir().join(format!("aside{node}"));
    let aside: Vec<_> = (0..NODES).map(aside).collect();
    for node in 0..NODES {
        cluster.kill(node);
        from[node] = cluster.log_len(node);
        std::fs::create_dir(&aside[node]).unwrap();
        for name in names(&bases(&cluster, node)) {
            std::fs::rename(bases(&cluster, node).join(&name), aside[node].join(&name)).unwrap();
        }
    }
    for node in 0..NODES {
        cluster.start_node(node).unwrap();
    }
    for (node, &from) in from.iter().enumerate() {
        let told = cluster.wait_log_since(node, from, "no_base_file", READY_TIMEOUT);
        told.await.expect("the node says what it waits for");
        let refused = cluster.client(node).query(cmd("GET").arg("ll:t")).await;
        assert!(format!("{refused:?}").contains("LOADING"), "{refused:?}");
    }
    sleep(Duration::from_secs(2)).await;
    let after = held(&cluster).await;
    assert_eq!(before.0, after.0);
    let markers = |of: &valkeyraft_check::converge::Convergence| {
        of.0.iter()
            .map(|b| (b.marker.clone(), b.digest.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(markers(&before.1), markers(&after.1));

    for node in 0..NODES {
        cluster.kill(node);
        for name in names(&aside[node]) {
            std::fs::rename(aside[node].join(&name), bases(&cluster, node).join(&name)).unwrap();
        }
        let log = cluster.log(node)[from[node]..].to_owned();
        assert!(!log.contains("backend_rebuild"), "{log}");
    }
    // a directory that is not there is another thing than an empty one
    let gone = bases(&cluster, VICTIM);
    std::fs::rename(&gone, gone.with_extension("gone")).unwrap();
    from[VICTIM] = cluster.log_len(VICTIM);
    cluster.start_node(VICTIM).unwrap();
    let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
    assert!(!status.expect("the start is refused").success());
    let log = cluster.log(VICTIM)[from[VICTIM]..].to_owned();
    assert!(log.contains(&format!("{}: ", gone.display())), "{log}");
    std::fs::rename(gone.with_extension("gone"), &gone).unwrap();

    for node in 0..NODES {
        cluster.start_node(node).unwrap();
    }
    for node in 0..NODES {
        cluster.wait_ready(node, READY_TIMEOUT).await.unwrap();
    }
    assert_eq!(
        held(&cluster).await.0,
        before.0,
        "each node went on in its backend"
    );
    cluster.settled(0..NODES).await.unwrap();
    let mut client = cluster.client(1);
    let written = client.query(cmd("SET").arg("ll:last").arg(1)).await;
    assert_eq!(written, Ok(Value::Okay));
    let read: Vec<Option<i64>> = finals(&cluster, cmd("GET").arg("ll:last")).await;
    assert_eq!(read, [Some(1); NODES]);
    assert_converged(&cluster).await;
}

fn node_file(cluster: &Cluster) -> PathBuf {
    cluster.dir().join(format!("node{VICTIM}.toml"))
}

/// C10: an empty backend that does not reach the feed cannot be built. the start is refused, and the error names
/// the address and both settings
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c10_a_feed_address_that_cannot_be_reached_refuses_the_start() {
    let mut cluster = cluster(Turn::Any).await;
    let next = take(&mut cluster.client(VICTIM))
        .await
        .expect("a base file");
    cluster.kill(VICTIM);
    let emptied = cluster.restart_backend(VICTIM).await;
    emptied.expect("an empty backend");
    let right = std::fs::read_to_string(node_file(&cluster)).unwrap();
    // in the container of the backend nobody listens there
    let wrong = right.lines().map(|line| match line {
        line if line.starts_with("feed_advertise") => "feed_advertise = \"127.0.0.1\"",
        line => line,
    });
    let wrong: Vec<_> = wrong.collect();
    std::fs::write(node_file(&cluster), wrong.join("\n")).unwrap();
    let from = cluster.log_len(VICTIM);
    cluster.start_node(VICTIM).unwrap();
    let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
    assert!(!status.expect("the start is refused").success());
    let log = cluster.log(VICTIM)[from..].to_string();
    let told = format!("load of the base file of slot {next}: ");
    let dials = "it dials 127.0.0.1 port";
    for part in [&told, dials, "(feed_advertise)", "(feed_listen)"] {
        assert!(log.contains(part), "no {part:?} in\n{log}");
    }

    std::fs::write(node_file(&cluster), right).unwrap();
    let from = cluster.log_len(VICTIM);
    cluster.restart(VICTIM).await.expect("a start");
    assert_eq!(begins(&cluster, from).await, next.to_string());
    assert_converged(&cluster).await;
}

/// the longest reply of SET, one after the other, until `over` ends
async fn worst_set(client: &mut Client, over: impl Future<Output = ()>) -> (Duration, usize) {
    let mut over = std::pin::pin!(over);
    let (mut worst, mut sets) = (Duration::ZERO, 0);
    let mut last = false;
    while !last {
        let begun = Instant::now();
        let reply = client.query(cmd("SET").arg("ll:probe").arg(sets)).await;
        assert_eq!(reply, Ok(Value::Okay));
        (worst, sets) = (worst.max(begun.elapsed()), sets + 1);
        tokio::select! {
            biased;
            () = &mut over => last = true,
            () = std::future::ready(()) => {}
        }
    }
    (worst, sets)
}

/// how long a take of a million small keys holds up the batches, and the worst reply of a write meanwhile, beside
/// that of as long a time without a take
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c8_measure_a_take_of_a_million_keys() {
    if std::env::var("VR_TAKE_BENCH").as_deref() != Ok("1") {
        eprintln!("skipped: set VR_TAKE_BENCH=1");
        return;
    }
    const KEYS: usize = 1_000_000;
    const PART: usize = 500;
    let cluster = cluster(Turn::Alone).await;
    let mut fill = cluster.client(1);
    for from in (0..KEYS).step_by(PART) {
        let mut mset = cmd("MSET");
        for key in from..from + PART {
            mset.arg(format!("ll:{key:07}")).arg(key);
        }
        assert_eq!(fill.query(&mset).await, Ok(Value::Okay));
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    println!("directory of the nodes: {}", cluster.dir().display());
    let mut client = cluster.client(VICTIM);
    for run in 0..5 {
        let (mut taker, mut took) = (cluster.client(VICTIM), Duration::ZERO);
        // sign in before the time runs
        assert!(taker.ping().await);
        let taken = tokio::spawn(async move {
            let begun = Instant::now();
            take(&mut taker).await.expect("a base file");
            begun.elapsed()
        });
        let taken = async { took = taken.await.expect("a take") };
        let (worst, sets) = worst_set(&mut client, taken).await;
        let (quiet, quiet_sets) = worst_set(&mut client, sleep(took)).await;
        println!("take {run}: {took:?}, worst of {sets} SET {worst:?}");
        println!("as long without a take: worst of {quiet_sets} SET {quiet:?}");
    }
    let log = cluster.log(VICTIM);
    for line in log.lines().filter(|line| line.contains("take")) {
        println!("{line}");
    }
    let metrics = cluster.admin(VICTIM, "/metrics").await.expect("/metrics").1;
    for line in metrics.lines().filter(|line| line.contains("snapshot")) {
        println!("{line}");
    }
    assert_converged(&cluster).await;
}

/// the word of a node that goes on from a file of a peer
const INSTALLED: &str = "event=\"base_installed\" next=";

fn others() -> impl Iterator<Item = usize> {
    (0..NODES).filter(|&node| node != VICTIM)
}

/// the logs of the others begin above all that the victim has: three cuts, with a write before each
async fn others_pass(cluster: &Cluster) {
    pass(cluster, &[1, 2]).await;
}

async fn pass(cluster: &Cluster, nodes: &[usize]) {
    let mut client = cluster.client(1);
    for turn in 0..3 {
        let written = client.query(cmd("SET").arg("ll:pass").arg(turn)).await;
        assert_eq!(written, Ok(Value::Okay));
        for &node in nodes {
            take(&mut cluster.client(node)).await.expect("a file");
        }
    }
}

/// the victim hears nobody from now on. a node without a quorum lets this client in no more
async fn cut_off(cluster: &Cluster) -> Client {
    let mut client = cluster.client(VICTIM);
    for peer in others() {
        client.isolate(peer).await.expect("isolate");
    }
    client
}

/// and the others go on until it is behind them
async fn left_behind(cluster: &Cluster) -> Client {
    cluster.settled([VICTIM]).await.expect("settled");
    let client = cut_off(cluster).await;
    others_pass(cluster).await;
    client
}

async fn installed(cluster: &Cluster, from: usize) -> u64 {
    slot(cluster, from, INSTALLED).await.parse().unwrap()
}

async fn assert_same_acl(cluster: &Cluster) {
    let lists: Vec<Vec<String>> = finals(cluster, cmd("ACL").arg("LIST")).await;
    assert!(lists.windows(2).all(|pair| pair[0] == pair[1]), "{lists:?}");
}

/// first the node is dead for more than two cuts of the others, then it is cut off for as long: with writes of its
/// clients that are open, or chosen and not delivered, and with a session of a user that
/// was deleted and made again in the slots that it passes
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c12_a_node_behind_every_log_goes_on_from_a_file_of_a_peer() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let load = G2Load::start(&cluster, LOAD_LIMIT).await;
    let (at_us, from) = (load.rec.now_us(), cluster.log_len(VICTIM));
    cluster.kill(VICTIM);
    others_pass(&cluster).await;
    cluster.restart(VICTIM).await.expect("a start");
    let first = installed(&cluster, from).await;
    assert_eq!(base(&cluster).await, first);
    assert_eq!(files(&cluster), [name(first)]);

    let mut admin = cluster.client(1);
    let user = |password: &str, rules: &[&str]| {
        let mut set = cmd("ACL");
        set.arg(&["SETUSER", "ll2", "on"]).arg(password).arg(rules);
        set
    };
    let every = user(">one", &["~*", "&*", "+@all"]);
    admin.query(&every).await.expect("a user");
    cluster.settled([VICTIM]).await.expect("settled");
    let mut session = cluster.client(VICTIM).with_auth("ll2", "one");
    session.info().await.expect("a session");
    // the slots of node 2 come late, so the writes of the victim are chosen and wait behind them
    let mut late = cluster.client(2);
    late.delay(VICTIM, 1000).await.expect("delay");
    sleep(Duration::from_millis(400)).await;
    let from = cluster.log_len(VICTIM);
    let mut alone = cluster.client(VICTIM).with_timeout(READY_TIMEOUT);
    assert!(alone.ping().await);
    let mut client = cut_off(&cluster).await;
    // nobody hears of this one, so nothing can choose it
    let mut open = cmd("SET");
    open.arg("ll:open").arg(1);
    let open = tokio::spawn(async move { alone.query(&open).await });
    late.delay(VICTIM, 0).await.expect("no delay");
    let gone = admin.query(cmd("ACL").arg("DELUSER").arg("ll2")).await;
    assert_eq!(gone, Ok(Value::Int(1)));
    let again = user(">two", &["~own:*", "+get"]);
    admin.query(&again).await.expect("the user again");
    others_pass(&cluster).await;
    session.info().await.expect("the session of before");
    client.heal(None).await.expect("heal");
    let next = installed(&cluster, from).await;
    assert!(next > first, "{first}, {next}");
    let restarted_us = load.rec.now_us();
    cluster.settled([VICTIM]).await.expect("settled");
    let open = open.await.unwrap();
    assert!(matches!(open, Err(CallError::Unknown(_))), "{open:?}");
    let unknown = number(&cluster, VICTIM, "writes_unknown_total").await;
    assert!(unknown.is_some_and(|unknown| unknown > 0), "{unknown:?}");
    // the new user may read this. the session of the old one has ended, and its password is no more
    for _ in 0..2 {
        let refused = session.query(cmd("GET").arg("own:x")).await;
        let why = refused.expect_err("a session of before").to_string();
        assert!(!why.contains("NOPERM"), "{why}");
    }
    let mut new = cluster.client(VICTIM).with_auth("ll2", "two");
    let read = new.query(cmd("GET").arg("own:x")).await;
    assert_eq!(read, Ok(Value::Nil));
    assert_eq!(base(&cluster).await, next);
    assert_eq!(
        number(&cluster, VICTIM, "base_fetched_total").await,
        Some(2)
    );
    ends(&cluster, load, at_us, restarted_us).await;
    assert_same_acl(&cluster).await;
    // no write that the file passed holds the stop, which would end with code 3 at its limit
    cluster.terminate(VICTIM).expect("a stop");
    let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
    assert_eq!(status.expect("the node ends").code(), Some(0));
}

async fn backend_marker(cluster: &Cluster, node: usize) -> Option<String> {
    let backend = converge::snapshot(&cluster.backend_addrs()[node]).await;
    backend.expect("a backend").marker
}

/// the process ends when its backend has the marker of a write, and does nothing else before that. then the others
/// cut their logs above the write, so nobody but its own log can prove the marker (A11; C9, rows 2 and 4)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c12_a_node_killed_right_behind_an_apply_comes_back_by_itself() {
    const POINT: &str = "after-early-apply";
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let from = cluster.log_len(VICTIM);
    let mut victim = cluster.client(VICTIM);
    victim.failpoint(POINT, 1).await.expect("arm the failpoint");
    let mut client = cluster.client(1);
    let mut write = 0;
    // a write whose decision comes in one batch with the vote of the node waits for the sync and passes the point
    let last = loop {
        write += 1;
        assert!(write <= 100, "no early apply");
        let written = client.query(cmd("SET").arg("ll:last").arg(write)).await;
        assert_eq!(written, Ok(Value::Okay));
        // nobody else writes
        let last = backend_marker(&cluster, 1).await.expect("a marker");
        let until = Instant::now() + READY_TIMEOUT;
        while backend_marker(&cluster, VICTIM).await.as_ref() != Some(&last) {
            assert!(Instant::now() < until, "the write does not come");
            sleep(Duration::from_millis(5)).await;
        }
        // the actor answers behind the batch of that write, or never
        if victim.info().await.is_err() {
            break last;
        }
    };
    let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
    assert!(!status.expect("the node ends").success());
    let fired = format!("failpoint {POINT} fired");
    assert!(cluster.log(VICTIM)[from..].contains(&fired));
    assert_eq!(backend_marker(&cluster, VICTIM).await, Some(last.clone()));
    let slot: u64 = last
        .split_once(' ')
        .expect("a verified marker")
        .0
        .parse()
        .unwrap();
    println!("write {write}, slot {slot}\n{}", wal_info(&cluster, VICTIM));

    others_pass(&cluster).await;
    let from = cluster.log_len(VICTIM);
    let back = cluster.restart(VICTIM).await;
    back.expect("the node comes back by itself");
    let next = installed(&cluster, from).await;
    assert!(next > slot, "{next}, {slot}");
    assert!(!cluster.log(VICTIM)[from..].contains("backend_kept"));
    assert_converged(&cluster).await;
    assert_same_acl(&cluster).await;
}

/// the node ends at each step from the first bytes of a file up to the loaded backend. what it finds at its start
/// brings it back, and it asks for no file once its log begins at one
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c12_a_kill_at_each_step_of_a_fetch_and_an_install_loses_nothing() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let load = G2Load::start(&cluster, 2 * LOAD_LIMIT).await;
    let mut outage = (u64::MAX, 0);
    for (point, begun) in [
        ("after-fetch-part", false),
        ("after-fetch-complete", false),
        ("after-install-record", false),
        ("after-fetch-rename", false),
        ("after-install-flush", false),
        ("after-base-sync", true),
        ("after-install-load", true),
    ] {
        let at_us = load.rec.now_us();
        let mut client = left_behind(&cluster).await;
        client.failpoint(point, 1).await.expect("arm the failpoint");
        client.heal(None).await.expect("heal");
        let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
        assert!(!status.expect("the node ends").success(), "{point}");
        let from = cluster.log_len(VICTIM);
        cluster.restart(VICTIM).await.expect(point);
        outage = (outage.0.min(at_us), load.rec.now_us());
        cluster.settled([VICTIM]).await.expect("settled");
        let again = cluster.log(VICTIM)[from..].contains(INSTALLED);
        assert_eq!(again, !begun, "{point}");
        let begins = base(&cluster).await;
        let left = files(&cluster);
        assert!(left.contains(&name(begins)), "{point}: {begins}, {left:?}");
        assert!(!left.iter().any(|file| file.ends_with(".part")), "{left:?}");
    }
    ends(&cluster, load, outage.0, outage.1).await;
    assert_same_acl(&cluster).await;
}

/// bytes that no RDB makes smaller
fn noise(seed: u64) -> Vec<u8> {
    let mut state = seed;
    let next = std::iter::repeat_with(|| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 56) as u8
    });
    next.take(MIB).collect()
}

/// the peer from which this node has some bytes of a file now
async fn donor(cluster: &Cluster, node: usize) -> usize {
    let until = Instant::now() + READY_TIMEOUT;
    loop {
        // the node lets no new client in now
        let metrics = cluster.admin(node, "/metrics").await.expect("/metrics").1;
        let mut lines = metrics.lines();
        let bytes = lines
            .clone()
            .find_map(|l| l.strip_prefix("valkeyraft_base_fetch_bytes "));
        let from = lines.find_map(|l| l.strip_prefix("valkeyraft_base_fetch{peer=\""));
        if let Some((peer, step)) = from.and_then(|from| from.split_once('"'))
            && step.contains("download")
            && bytes != Some("0")
        {
            return peer.parse().unwrap();
        }
        assert!(Instant::now() < until, "no transfer");
        sleep(Duration::from_millis(50)).await;
    }
}

const SLOW: &str = "base_every_bytes = 1099511627776\nbase_every_slots = 4294967296\ntransfer_rate_mb_s = 1\ntransfer_hold_slots = 1000000\n";

/// the logs of all members were cut before the node came. its donor ends in the middle of the file, and the table
/// gets one more node meanwhile. it serves nobody, before the file and behind it, and its next start needs no other
/// file. the promotion is that of `a_promoted_node_serves_nobody_before_its_ring`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_learner_begins_with_a_file_of_a_member() {
    let mut cluster = cluster_with(Turn::Alone, SLOW).await;
    fill_noise(&cluster, 6).await;
    pass(&cluster, &[0, 1, 2]).await;
    let (learner, next) = (comes(&mut cluster).await, comes(&mut cluster).await);
    add(&cluster, 1, learner).await;
    let first = donor(&cluster, learner).await;
    wait_word(&cluster, learner, "log_cut").await;
    let by = (first + 1) % NODES;
    add(&cluster, by, next).await;
    cluster.kill(next);
    serves_nobody(&cluster, learner, "ll:t").await;
    assert_eq!(donor(&cluster, learner).await, first);
    cluster.kill(first);
    let until = Instant::now() + READY_TIMEOUT;
    while donor(&cluster, learner).await == first {
        assert!(Instant::now() < until, "no other donor");
        sleep(Duration::from_millis(50)).await;
    }
    assert!(!cluster.log(learner).contains(INSTALLED), "too fast");
    let mut client = cluster.client(by);
    let written = client.query(cmd("SET").arg("ll:pass").arg(9)).await;
    assert_eq!(written, Ok(Value::Okay));
    cluster.restart(first).await.expect("the donor is back");

    let mut from = 0;
    for fetched in [1, 0] {
        wait_word(&cluster, learner, "learner").await;
        follows(&cluster, &[0, 1, 2, learner]).await;
        serves_nobody(&cluster, learner, "ll:t").await;
        let log = cluster.log(learner);
        assert_eq!(log[from..].matches(INSTALLED).count(), fetched);
        if fetched == 1 {
            cluster.kill(learner);
            from = cluster.log_len(learner);
            pass(&cluster, &[1]).await;
            start_node(&mut cluster, learner).await;
        }
    }
}

/// a transfer of some seconds, with a hold that the load does not end. its donor takes files meanwhile and cuts
/// nothing that the other one needs, a write of mode full waits for the node that installs, a donor that ends in the
/// middle costs one more attempt, and a wrong byte is found by the donor in its file and by the requester in what came
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_transfer_outlives_cuts_a_lost_donor_and_damaged_files() {
    let mut cluster = cluster_with(Turn::Alone, SLOW).await;
    for key in 0..6 {
        let mut set = cmd("SET");
        set.arg(format!("ll:noise:{key}")).arg(noise(key));
        let written = cluster.client(1).query(&set).await;
        assert_eq!(written, Ok(Value::Okay));
    }
    let load = G2Load::start(&cluster, 2 * LOAD_LIMIT).await;
    let at_us = load.rec.now_us();

    let from = cluster.log_len(VICTIM);
    left_behind(&cluster).await.heal(None).await.expect("heal");
    let peer = donor(&cluster, VICTIM).await;
    let held = names(&bases(&cluster, peer)).pop().unwrap();
    let mut full = cluster.client(1).with_mode(Mode::Full);
    full = full.with_timeout(READY_TIMEOUT);
    let full = tokio::spawn(async move { full.query(cmd("SET").arg("ll:full").arg(1)).await });
    for _ in 0..2 {
        take(&mut cluster.client(peer)).await.expect("a file");
    }
    assert!(names(&bases(&cluster, peer)).contains(&held), "{held}");
    let first = number(&cluster, peer, "log_first_slot").await.unwrap();
    assert!(name(first as u64) <= held, "{first} and {held}");
    assert!(!full.is_finished(), "a write of mode full passed the node");
    assert!(!cluster.log(VICTIM)[from..].contains(INSTALLED), "too fast");
    assert_eq!(name(installed(&cluster, from).await), held);
    assert_eq!(full.await.unwrap(), Ok(Value::Okay));
    let mut backend = cluster.backend(VICTIM);
    let read: Option<i64> = backend.query_as(cmd("GET").arg("ll:full")).await.unwrap();
    assert_eq!(read, Some(1));

    let from = cluster.log_len(VICTIM);
    left_behind(&cluster).await.heal(None).await.expect("heal");
    let peer = donor(&cluster, VICTIM).await;
    cluster.kill(peer);
    sleep(Duration::from_secs(1)).await;
    cluster.restart(peer).await.expect("the donor is back");
    installed(&cluster, from).await;

    let from = cluster.log_len(VICTIM);
    let mut client = left_behind(&cluster).await;
    for node in others() {
        let dir = bases(&cluster, node);
        let newest = dir.join(names(&dir).pop().unwrap());
        let mut bytes = std::fs::read(&newest).unwrap();
        let last = bytes.len() / 2;
        bytes[last] ^= 1;
        std::fs::write(&newest, bytes).unwrap();
    }
    client.heal(None).await.expect("heal");
    installed(&cluster, from).await;

    // a byte that is wrong at the requester: it tells the file by its SHA-256, and takes it once more
    cluster.settled([VICTIM]).await.expect("settled");
    let from = cluster.log_len(VICTIM);
    left_behind(&cluster).await.heal(None).await.expect("heal");
    donor(&cluster, VICTIM).await;
    let until = Instant::now() + READY_TIMEOUT;
    let part = loop {
        let dir = bases(&cluster, VICTIM);
        let mut parts = names(&dir).into_iter().filter(|n| n.ends_with(".part"));
        if let Some(part) = parts.next().map(|part| dir.join(part))
            && part.metadata().is_ok_and(|part| part.len() > MIB as u64)
        {
            break part;
        }
        assert!(Instant::now() < until, "no download");
        sleep(Duration::from_millis(50)).await;
    };
    let file = std::fs::File::options().read(true).write(true).open(part);
    let (file, mut byte) = (file.unwrap(), [0]);
    file.read_exact_at(&mut byte, MIB as u64 / 2).unwrap();
    file.write_all_at(&[byte[0] ^ 1], MIB as u64 / 2).unwrap();
    assert!(!cluster.log(VICTIM)[from..].contains(INSTALLED), "too fast");
    installed(&cluster, from).await;

    let bad = |node| {
        let files = names(&bases(&cluster, node)).into_iter();
        files.filter(|file| file.ends_with(".bad")).count()
    };
    assert!(others().map(bad).sum::<usize>() > 0);
    assert_eq!(bad(VICTIM), 0);
    cluster.settled([VICTIM]).await.expect("settled");
    assert_eq!(
        number(&cluster, VICTIM, "base_fetched_total").await,
        Some(4)
    );
    let refused = number(&cluster, VICTIM, "base_fetch_refused_total").await;
    assert_eq!(refused, Some(1));
    let restarted_us = load.rec.now_us();
    ends(&cluster, load, at_us, restarted_us).await;
    assert_same_acl(&cluster).await;
}

/// more than two thresholds of writes lie between two takes of each node. a node that hears the others never needs
/// one of their files
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_healthy_cluster_fetches_no_file() {
    const TAKES: i64 = 6;
    // a take comes once a second at most, so the load has to write twice as much each second. a busy host gives some
    // tens of slots
    const EVERY: i64 = 10;
    let cluster = cluster_with(
        Turn::Any,
        "base_every_slots = 10\nbase_min_interval_s = 1\n",
    )
    .await;
    let load = G2Load::start(&cluster, LOAD_LIMIT).await;
    let begins = async |node| number(&cluster, node, "log_first_slot").await.unwrap();
    let mut lowest = [0; NODES];
    let mut cuts = [0; NODES];
    let until = Instant::now() + LOAD_LIMIT / 2;
    while cuts.iter().any(|&cuts| cuts < TAKES) {
        assert!(Instant::now() < until, "{cuts:?}");
        for node in 0..NODES {
            let now = begins(node).await;
            cuts[node] += i64::from(now > lowest[node] + 2 * EVERY);
            lowest[node] = now;
        }
        sleep(Duration::from_millis(200)).await;
    }
    for node in 0..NODES {
        assert_eq!(number(&cluster, node, "base_fetched_total").await, Some(0));
        let log = cluster.log(node);
        for word in ["base_fetched", "fetch_failed", "base_sent"] {
            assert!(!log.contains(word), "node {node}: {word}");
        }
    }
    let now = load.rec.now_us();
    ends(&cluster, load, now, now).await;
}

/// a number of `base_files` in /status, which a node without a backend shows too
async fn shown(cluster: &Cluster, node: usize, name: &str) -> i64 {
    let (_, status) = cluster.admin(node, "/status").await.expect("/status");
    let (_, value) = status.split_once(&format!("\"{name}\":")).expect(name);
    let end = value.find([',', '}']).unwrap();
    value[..end].parse().unwrap_or(-1)
}

async fn fetched_for(cluster: &Cluster, reason: &str) -> u64 {
    let metrics = cluster.admin(VICTIM, "/metrics").await.expect("/metrics").1;
    let wanted = format!("valkeyraft_base_fetched_total{{reason=\"{reason}\"}} ");
    let count = metrics.lines().find_map(|l| l.strip_prefix(&wanted));
    count.expect("a count for each reason").parse().unwrap()
}

/// both files of a node go, and its backend restarts empty: it is built from a file of a peer, and the log of the node
/// stays as it is. then the node gives up its log for a file and that one is damaged: it takes another one
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_node_that_lost_its_files_takes_one_of_a_peer() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let load = G2Load::start(&cluster, LOAD_LIMIT).await;
    for _ in 0..2 {
        take(&mut cluster.client(VICTIM)).await.expect("a file");
    }
    let (begins, segment) = (base(&cluster).await, oldest_segment(&cluster));
    assert!(begins > 0);
    for name in files(&cluster) {
        std::fs::remove_file(bases(&cluster, VICTIM).join(name)).unwrap();
    }
    let (at_us, from) = (load.rec.now_us(), cluster.log_len(VICTIM));
    let emptied = cluster.restart_backend_under_node(VICTIM).await;
    emptied.expect("an empty backend");
    let told = cluster.wait_log_since(VICTIM, from, "no_base_file", READY_TIMEOUT);
    told.await.expect("the node says what it waits for");
    cluster.settled([VICTIM]).await.expect("settled");
    assert_eq!(fetched_for(&cluster, "no_file").await, 1);
    assert!(!cluster.log(VICTIM)[from..].contains(INSTALLED));
    assert_eq!(base(&cluster).await, begins, "the log stays");
    assert_eq!(oldest_segment(&cluster), segment);

    let mut client = left_behind(&cluster).await;
    let armed = client.failpoint("after-base-sync", 1).await;
    armed.expect("arm the failpoint");
    client.heal(None).await.expect("heal");
    let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
    assert!(!status.expect("the node ends").success());
    let mut bytes = std::fs::read(newest(&cluster)).unwrap();
    bytes[20] ^= 1;
    std::fs::write(newest(&cluster), bytes).unwrap();
    let from = cluster.log_len(VICTIM);
    cluster.restart(VICTIM).await.expect("a start");
    let restarted_us = load.rec.now_us();
    let log = cluster.log(VICTIM)[from..].to_owned();
    assert!(log.contains("no_base_file"), "{log}");
    assert_eq!(fetched_for(&cluster, "no_file").await, 1);
    ends(&cluster, load, at_us, restarted_us).await;
    assert_same_acl(&cluster).await;
}

/// nobody writes but the test, and no node takes a file by itself
async fn cluster_in(modes: [&'static str; NODES]) -> Cluster {
    cluster_of(ClusterOpts {
        settings: BY_HAND,
        reap_interval_ms: 0,
        apply_reaps: Some(modes),
        ..ClusterOpts::default()
    })
    .await
}

async fn write(cluster: &Cluster, key: &str, value: &str) {
    let mut client = cluster.client(1);
    let written = client.query(cmd("SET").arg(key).arg(value)).await;
    assert_eq!(written, Ok(Value::Okay));
}

/// two files of each node, so each log begins above slot 0. the second ones lie above the begin of every log
async fn each_cuts(cluster: &Cluster) {
    for turn in ["1", "2"] {
        write(cluster, "ll:turn", turn).await;
        cluster.settled(0..NODES).await.expect("settled");
        for node in 0..NODES {
            take(&mut cluster.client(node)).await.expect("a file");
        }
    }
    for node in 0..NODES {
        assert!(number(cluster, node, "log_first_slot").await > Some(0));
        assert_eq!(names(&bases(cluster, node)).len(), 2);
    }
}

/// `needed_from` of a base file, by `backup-verify`
fn file_says(file: &Path) -> String {
    let said = verified(file);
    let mut lines = said.lines();
    let slot = lines.find_map(|line| line.strip_prefix("needed_from: "));
    slot.expect("needed_from").to_owned()
}

fn files_say(cluster: &Cluster, node: usize) -> Vec<String> {
    let dir = bases(cluster, node);
    let names = names(&dir).into_iter();
    names.map(|name| file_says(&dir.join(name))).collect()
}

/// the mode of the node, and `needed_from` of the data that it runs on
async fn node_says(cluster: &Cluster, node: usize) -> [String; 2] {
    let info = cluster.client(node).info().await.expect("RING INFO");
    ["apply_reaps", "apply_needed_from"].map(|name| info.0[name].clone())
}

/// the repair of a node whose log is cut, in the order of the runbook, with the newest file of `source`. `stays`: the
/// process of the backend is emptied, and not replaced
async fn repair(cluster: &mut Cluster, node: usize, source: usize, stays: bool) {
    let name = names(&bases(cluster, source)).pop().expect("a file");
    let copy = cluster.dir().join(format!("trusted{node}"));
    std::fs::copy(bases(cluster, source).join(&name), &copy).unwrap();
    assert_eq!(file_says(&copy), "none");
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    cluster.terminate(node).unwrap();
    let status = cluster.wait_exit(node, READY_TIMEOUT).await;
    assert!(status.expect("the node ends").success());
    let dir = bases(cluster, node);
    let own = dir.join(names(&dir).pop().expect("a file"));
    for (file, word) in [
        (&copy, "yes, trusted"),
        (&own, "yes, not trusted from slot 0"),
    ] {
        let mut verify = Command::new(binary());
        verify.arg("backup-verify").arg(file).arg("--wal");
        verify.arg(cluster.dir().join(format!("node{node}")));
        let said = String::from_utf8(verify.output().unwrap().stdout).unwrap();
        assert!(said.contains(&format!("\nbase: {word}\n")), "{said}");
    }

    let aside = cluster.dir().join(format!("aside{node}"));
    std::fs::create_dir(&aside).unwrap();
    for name in names(&dir) {
        std::fs::rename(dir.join(&name), aside.join(name)).unwrap();
    }
    let next: u64 = name[..20].parse().unwrap();
    std::fs::copy(copy, dir.join(name)).unwrap();
    if stays {
        let mut backend = cluster.backend(node);
        let unsaved = cmd("CONFIG").arg(&["SET", "save", ""]).to_owned();
        assert_eq!(backend.query(&unsaved).await, Ok(Value::Okay));
        for words in [
            "FLUSHALL SYNC",
            "FUNCTION FLUSH SYNC",
            "SCRIPT FLUSH SYNC",
            "SLOWLOG RESET",
            "COMMANDLOG RESET large-request",
            "COMMANDLOG RESET large-reply",
            "HOTKEYS RESET",
        ] {
            let words: Vec<_> = words.split(' ').collect();
            let mut sent = cmd(words[0]);
            sent.arg(&words[1..]);
            assert_eq!(backend.query(&sent).await, Ok(Value::Okay));
        }
    } else {
        let emptied = cluster.restart_backend(node).await;
        emptied.expect("an empty backend");
    }
    let from = cluster.log_len(node);
    cluster.start_node(node).unwrap();
    let ready = cluster.wait_ready(node, READY_TIMEOUT).await;
    ready.expect("a start from the file");
    cluster.settled([node]).await.expect("settled");
    let log = cluster.log(node)[from..].to_owned();
    assert!(log.contains(&format!("{BEGINS}{next} ")), "{log}");
    let fetched = number(cluster, node, "base_fetched_total").await;
    assert_eq!(fetched, Some(0));
}

/// A9b: a value of node 0 is wrong, so its base files have it too, and it comes back from them. the file of the node
/// that never ran in `needed` ends it, although every log is cut. the same repair takes the slot from node 1
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9b_a_trusted_file_repairs_nodes_with_a_cut_log() {
    let mut cluster = cluster_in(["needed", "needed", "audit"]).await;
    let slots = ["0", "0", "none"];
    write(&cluster, "ll:data", "right").await;
    cluster.settled(0..NODES).await.expect("settled");
    let mut backend = cluster.backend(VICTIM);
    let spoiled = backend.query(cmd("SET").arg("ll:data").arg("wrong")).await;
    assert_eq!(spoiled, Ok(Value::Okay));
    each_cuts(&cluster).await;
    for (node, slot) in slots.into_iter().enumerate() {
        assert_eq!(files_say(&cluster, node), [slot, slot], "node {node}");
        assert_eq!(node_says(&cluster, node).await[1], slot, "node {node}");
    }
    write(&cluster, "ll:above", "the files").await;

    let own = names(&bases(&cluster, VICTIM)).pop().unwrap();
    let from = cluster.log_len(VICTIM);
    let emptied = cluster.restart_backend_under_node(VICTIM).await;
    emptied.expect("an empty backend");
    cluster.settled([VICTIM]).await.expect("settled");
    let checked = slot(&cluster, from, "base file checked next=").await;
    assert_eq!(name(checked.parse().unwrap()), own);
    let read = async |cluster: &Cluster| -> String {
        let mut client = cluster.client(VICTIM);
        client.query_as(cmd("GET").arg("ll:data")).await.unwrap()
    };
    assert_eq!(read(&cluster).await, "wrong");
    assert_eq!(node_says(&cluster, VICTIM).await, ["needed", "0"]);

    for node in 0..NODES {
        restart_in(&mut cluster, node, "always").await;
        cluster.settled([node]).await.expect("settled");
    }
    for (node, slot) in slots.into_iter().enumerate() {
        assert_eq!(node_says(&cluster, node).await, ["always", slot]);
    }
    assert_eq!(read(&cluster).await, "wrong");
    for node in [VICTIM, 1] {
        repair(&mut cluster, node, 2, node != VICTIM).await;
        assert_eq!(node_says(&cluster, node).await, ["always", "none"]);
    }
    assert_eq!(read(&cluster).await, "right");
    assert_converged(&cluster).await;
}

/// A9b: the slot belongs to the data. it stays when the node leaves `needed`, and comes with a file of a peer to a
/// node that never ran in it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn a9b_a_slot_stays_with_the_data_whatever_the_mode_is() {
    let mut cluster = cluster_in(["needed", "always", "needed"]).await;
    each_cuts(&cluster).await;
    restart_in(&mut cluster, 2, "audit").await;
    write(&cluster, "ll:above", "the files").await;
    cluster.settled([2]).await.expect("settled");
    take(&mut cluster.client(2)).await.expect("a file");
    assert_eq!(files_say(&cluster, 2), ["0", "0"]);
    assert_eq!(node_says(&cluster, 2).await, ["audit", "0"]);

    assert_eq!(files_say(&cluster, 1), ["none", "none"]);
    assert_eq!(node_says(&cluster, 1).await, ["always", "none"]);
    for name in names(&bases(&cluster, 1)) {
        std::fs::remove_file(bases(&cluster, 1).join(name)).unwrap();
    }
    let emptied = cluster.restart_backend_under_node(1).await;
    emptied.expect("an empty backend");
    cluster.settled([1]).await.expect("settled");
    let fetched = number(&cluster, 1, "base_fetched_no_file_total").await;
    assert_eq!(fetched, Some(1));
    let came = files_say(&cluster, 1);
    assert_eq!(came, ["0"]);
    assert_eq!(node_says(&cluster, 1).await, ["always", &came[0]]);
    take(&mut cluster.client(1)).await.expect("a file");
    assert_eq!(files_say(&cluster, 1), ["0", "0"]);
    assert_converged(&cluster).await;
}

/// the victim cuts its log by the files of its peers, under writes that do not end. the most of each half: bytes of
/// the log, of memory, and files
async fn lives_on_files_of_peers(cluster: &Cluster) -> [[u64; 3]; 2] {
    const CUTS: usize = 12;
    let writers = (0..4).map(|writer| {
        let mut client = cluster.client(1 + writer % 2);
        tokio::spawn(async move {
            for turn in 0.. {
                let mut set = cmd("SET");
                set.arg(format!("ll:{writer}:{}", turn % 8))
                    .arg(vec![b'x'; 64 << 10]);
                assert_eq!(client.query(&set).await, Ok(Value::Okay));
                // at most 16 MiB in a second: the bytes make an interval and not base_min_interval_s, in which a fast
                // disk takes any number of them
                sleep(Duration::from_millis(16)).await;
            }
        })
    });
    let writers: Vec<_> = writers.collect();
    let mut most = [[0; 3]; 2];
    let (mut cuts, mut begins) = (0, shown(cluster, VICTIM, "log_first_slot").await);
    let until = Instant::now() + LOAD_LIMIT;
    while cuts < CUTS {
        let metrics = cluster.admin(VICTIM, "/metrics").await.expect("/metrics").1;
        let mut lines = metrics.lines();
        let wal = lines.find_map(|l| l.strip_prefix("valkeyraft_wal_bytes "));
        let wal = wal.expect("wal_bytes").parse().unwrap();
        let count = files(cluster).len() as u64;
        let seen = [wal, cluster.memory(VICTIM).unwrap(), count];
        let half = &mut most[usize::from(cuts >= CUTS / 2)];
        *half = std::array::from_fn(|i| seen[i].max(half[i]));
        let now = shown(cluster, VICTIM, "log_first_slot").await;
        cuts += usize::from(now > begins);
        begins = now;
        assert!(Instant::now() < until, "after {cuts} cuts: {most:?}");
        assert!(writers.iter().all(|writer| !writer.is_finished()));
        sleep(Duration::from_millis(100)).await;
    }
    for writer in &writers {
        writer.abort();
    }
    println!("the most of each half: {most:?}");
    let [first, second] = most;
    const SEGMENT: u64 = 64 << 20;
    // whole segments go, and the last cut of an interval can leave nearly one below the base, or none. an interval is
    // about half a segment here, so the two drift against each other, and the first half can miss the peak of that: a
    // segment for each end. without a cut the second half would add six intervals, none of them below a threshold
    assert!(second[0] <= first[0] + 2 * SEGMENT, "{most:?}");
    assert!(second[1] <= first[1] + SEGMENT, "{most:?}");
    // two, the one that comes, and the one that waits for its removal
    assert!(second[2] <= 4, "{most:?}");
    most
}

/// a node that cannot take a file lives on those of its peers: while its takes fail, and while its store waits for an
/// operator beside foreign data. its log and its memory stand still, and nobody touches the backend that waits. when the
/// reason has gone, it serves and takes its own files again
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_node_that_cannot_take_keeps_a_short_log() {
    let settings = "base_every_bytes = 33554432\nbase_min_interval_s = 1\nbase_size_ratio = 0\n";
    let mut cluster = cluster_with(Turn::Alone, settings).await;
    let mut client = cluster.client(VICTIM);
    client.failpoint("fail-take", 1 << 40).await.expect("arm");
    lives_on_files_of_peers(&cluster).await;
    assert!(shown(&cluster, VICTIM, "base_takes_failed_in_row").await >= 3);
    assert!(fetched_for(&cluster, "cannot_take").await > 0);
    let (_, status) = cluster.admin(VICTIM, "/status").await.expect("/status");
    assert!(status.contains("\"base_fetched_reason\":\"cannot_take\""));
    cluster.settled([VICTIM]).await.expect("settled");

    cluster.kill(VICTIM);
    let emptied = cluster.restart_backend(VICTIM).await;
    emptied.expect("an empty backend");
    let mut backend = cluster.backend(VICTIM);
    let theirs = backend.query(cmd("SET").arg("owner:1").arg("a")).await;
    assert_eq!(theirs, Ok(Value::Okay));
    // a node that has never built a backend has neither of these
    for name in ["feed.proof", "backend.run_id"] {
        let path = cluster.dir().join(format!("node{VICTIM}")).join(name);
        std::fs::remove_file(path).unwrap();
    }
    let from = cluster.log_len(VICTIM);
    cluster.start_node(VICTIM).unwrap();
    let told = cluster.wait_log_since(VICTIM, from, "foreign_data", READY_TIMEOUT);
    told.await.expect("the node names the data");
    lives_on_files_of_peers(&cluster).await;
    let (_, status) = cluster.admin(VICTIM, "/status").await.expect("/status");
    assert!(status.contains("\"feed_proven\":false"), "{status}");
    let keys: i64 = backend.query_as(&cmd("DBSIZE")).await.unwrap();
    assert_eq!(keys, 1);
    let read: Option<String> = backend.query_as(cmd("GET").arg("owner:1")).await.unwrap();
    assert_eq!(read.as_deref(), Some("a"));
    let log = cluster.log(VICTIM)[from..].to_owned();
    assert!(!log.contains("backend_rebuild"), "{log}");

    let emptied = cluster.restart_backend_under_node(VICTIM).await;
    emptied.expect("an empty backend");
    cluster.settled([VICTIM]).await.expect("settled");
    let next = take(&mut cluster.client(VICTIM)).await;
    assert!(
        next.is_ok() || format!("{next:?}").contains("a take runs"),
        "{next:?}"
    );
    assert_eq!(shown(&cluster, VICTIM, "base_takes_failed_in_row").await, 0);
    assert_converged(&cluster).await;
}

/// a file of a peer whose marker is not the one of its data passes every check but the load. nobody writes, so no newer
/// file can come: the node names the bad one, the donor takes another one at the same slot, and no file comes twice
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_file_with_a_wrong_marker_comes_once() {
    let cluster = cluster_with(Turn::Any, BY_HAND).await;
    for _ in 0..2 {
        let mut client = cluster.client(VICTIM);
        let written = client.query(cmd("SET").arg("ll:one").arg(1)).await;
        assert_eq!(written, Ok(Value::Okay));
        take(&mut client).await.expect("a file");
    }
    cluster.quiesce(QUIESCE).await.expect("quiesce");
    let begins = base(&cluster).await;
    for name in files(&cluster) {
        std::fs::remove_file(bases(&cluster, VICTIM).join(name)).unwrap();
    }
    let sent = |cluster: &Cluster| {
        let sent = others().map(|node| cluster.log(node).matches("event=\"base_sent\"").count());
        sent.sum::<usize>()
    };
    for node in others() {
        let mut client = cluster.client(node);
        let armed = client.failpoint("take-wrong-marker", 1).await;
        armed.expect("arm the failpoint");
        take(&mut client).await.expect("a file with a wrong marker");
    }
    let emptied = cluster.restart_backend_under_node(VICTIM).await;
    emptied.expect("an empty backend");
    cluster.settled([VICTIM]).await.expect("settled");
    // the first one of each donor at most, and a good one
    let count = sent(&cluster);
    assert!((2..=3).contains(&count), "{count}");
    let refused = std::fs::read_to_string(bases(&cluster, VICTIM).join("refused")).unwrap();
    assert_eq!(refused.lines().count(), count - 1, "{refused}");
    assert_eq!(base(&cluster).await, begins);
    assert_converged(&cluster).await;
}

/// a node that is behind every log has no room beside its two files. it removes neither of them, empties nothing and asks
/// on, and it goes on by itself when there is room
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c11_a_node_without_room_keeps_what_it_has() {
    let cluster = cluster_with(Turn::Any, BY_HAND).await;
    let mut client = cluster.client(VICTIM);
    for turn in 0..2 {
        let written = client.query(cmd("SET").arg("ll:one").arg(turn)).await;
        assert_eq!(written, Ok(Value::Okay));
        take(&mut client).await.expect("a file");
    }
    let mut client = left_behind(&cluster).await;
    let (kept, begins) = (
        files(&cluster),
        shown(&cluster, VICTIM, "log_first_slot").await,
    );
    let len = |name: &String| {
        let file = bases(&cluster, VICTIM).join(name).metadata();
        file.unwrap().len()
    };
    let room = kept.iter().map(len).sum::<u64>() + len(&kept[1]) / 2;
    debug(&mut client, &["ROOM", &room.to_string()]).await;
    let mut backend = cluster.backend(VICTIM);
    let keys: i64 = backend.query_as(&cmd("DBSIZE")).await.unwrap();
    let from = cluster.log_len(VICTIM);
    client.heal(None).await.expect("heal");
    let told = cluster.wait_log_since(VICTIM, from, "no room in base_dir", READY_TIMEOUT);
    told.await.expect("the node says what is missing");
    sleep(Duration::from_secs(4)).await;
    let mut left = files(&cluster);
    left.retain(|name| name.ends_with(".vrbase"));
    assert_eq!(
        (left, shown(&cluster, VICTIM, "log_first_slot").await),
        (kept, begins)
    );
    let log = cluster.log(VICTIM)[from..].to_owned();
    assert!(
        !log.contains("backend_rebuild") && !log.contains(INSTALLED),
        "{log}"
    );
    let still: i64 = backend.query_as(&cmd("DBSIZE")).await.unwrap();
    assert_eq!(still, keys);

    debug(&mut client, &["ROOM", &(1_u64 << 40).to_string()]).await;
    let next = installed(&cluster, from).await;
    cluster.settled([VICTIM]).await.expect("settled");
    assert_eq!(base(&cluster).await, next);
    assert_converged(&cluster).await;
}

/// the `Install` record is on the disk, and then a part of what it needs is lost. without the file the record does
/// nothing, and the node asks again. with the file, and without the older ones, a stop behind the flush leaves an empty
/// backend that only this file can fill
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c12_an_install_goes_on_without_the_older_files() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let load = G2Load::start(&cluster, 2 * LOAD_LIMIT).await;
    let mut outage = (u64::MAX, 0);
    for (point, loses, again) in [
        ("after-install-record", ".part", true),
        ("after-install-flush", ".vrbase", false),
    ] {
        for _ in 0..2 {
            take(&mut cluster.client(VICTIM)).await.expect("a file");
        }
        let older = files(&cluster);
        assert!(base(&cluster).await > 0);
        let at_us = load.rec.now_us();
        let mut client = left_behind(&cluster).await;
        client.failpoint(point, 1).await.expect("arm the failpoint");
        client.heal(None).await.expect("heal");
        let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
        assert!(!status.expect("the node ends").success(), "{point}");
        let left = files(&cluster);
        let gone = |name: &&String| match again {
            true => name.ends_with(loses),
            false => older.contains(name),
        };
        let lost: Vec<_> = left.iter().filter(gone).collect();
        assert!(!lost.is_empty(), "{point}: {left:?}");
        for name in lost {
            std::fs::remove_file(bases(&cluster, VICTIM).join(name)).unwrap();
        }
        let from = cluster.log_len(VICTIM);
        cluster.restart(VICTIM).await.expect(point);
        outage = (outage.0.min(at_us), load.rec.now_us());
        cluster.settled([VICTIM]).await.expect("settled");
        let log = cluster.log(VICTIM)[from..].to_owned();
        assert_eq!(
            log.contains("event=\"base_fetched\""),
            again,
            "{point}: {log}"
        );
        assert_eq!(log.contains("no_base_file"), !again, "{point}");
        let begins = installed(&cluster, from).await;
        assert_eq!(base(&cluster).await, begins, "{point}");
    }
    ends(&cluster, load, outage.0, outage.1).await;
    assert_same_acl(&cluster).await;
}

/// the victim gets a backup_dir and starts again with it
async fn with_backups(cluster: &mut Cluster, reserve_mb: u64) -> PathBuf {
    let dir = cluster.dir().join(format!("node{VICTIM}/backups"));
    std::fs::create_dir(&dir).unwrap();
    let file = std::fs::read_to_string(node_file(cluster)).unwrap();
    // in front of the tables of the file
    let keys = format!("backup_dir = {dir:?}\nbackup_reserve_mb = {reserve_mb}\n");
    std::fs::write(node_file(cluster), keys + &file).unwrap();
    cluster.kill(VICTIM);
    cluster.restart(VICTIM).await.expect("a start");
    cluster.settled(0..3).await.expect("settled");
    dir
}

/// the fields of the answer of RING BACKUP
pub(super) async fn backup(
    client: &mut Client,
    label: &str,
) -> Result<HashMap<String, String>, CallError> {
    match client.query(cmd("RING").arg("BACKUP").arg(label)).await? {
        Value::BulkString(body) => {
            let body = String::from_utf8(body).expect("text");
            let field = |line: &str| {
                let (name, value) = line.split_once(':').expect("a field");
                (name.to_owned(), value.to_owned())
            };
            Ok(body.lines().map(field).collect())
        }
        answer => panic!("{answer:?}"),
    }
}

pub(super) fn export(cluster: &Cluster, node: usize) -> PathBuf {
    let backups = cluster.dir().join("export");
    std::fs::create_dir(&backups).unwrap();
    let file = cluster.dir().join(format!("node{node}.toml"));
    let config = std::fs::read_to_string(&file).unwrap();
    std::fs::write(
        file,
        format!("backup_dir = {backups:?}\nbackup_reserve_mb = 1\n{config}"),
    )
    .unwrap();
    backups
}

/// writes of several kinds by these nodes until `stop`, counted by `written`. a node that a cut off one asks can
/// fail
fn writers(
    cluster: &Cluster,
    nodes: &[usize],
    stop: &Arc<AtomicBool>,
    written: &Arc<AtomicU64>,
) -> Vec<JoinHandle<()>> {
    let writer = |&node: &usize| {
        let (mut client, stop) = (cluster.client(node), stop.clone());
        let count = written.clone();
        tokio::spawn(async move {
            for turn in 0.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let mut set = pipe();
                set.cmd("INCR").arg("ll:n");
                set.cmd("RPUSH").arg(format!("ll:w:{node}")).arg(turn);
                let key = format!("ll:k:{}", turn % 64);
                set.cmd("SET").arg(key).arg(turn).arg("EX").arg(3600);
                let written = client.query_pipe(&set).await;
                assert!(written.is_ok() || turn > 0, "{written:?}");
                if written.is_ok() {
                    count.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
    };
    nodes.iter().map(writer).collect()
}

/// a backend of its own, whose container goes with it, also when this process is killed
struct Scratch {
    id: String,
    addr: String,
    _will: LastWill,
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = docker(&["rm", "-f", "-v", &self.id]);
    }
}

/// one that loads the RDB part of this file
async fn scratch(cluster: &Cluster, file: &Path) -> Scratch {
    let bytes = std::fs::read(file).expect("a backup");
    let tail = bytes.len() - 56;
    let rdb = u64::from_be_bytes(bytes[tail..tail + 8].try_into().unwrap()) as usize;
    let dump = cluster.dir().join("dump.rdb");
    std::fs::write(&dump, &bytes[8..8 + rdb]).unwrap();
    // the user of valkey in the container reads it
    std::fs::set_permissions(&dump, PermissionsExt::from_mode(0o644)).unwrap();
    let conf = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/valkey.conf");
    let flags = valkey_flags(&std::fs::read_to_string(conf).unwrap());
    let mut args = vec!["-p", "127.0.0.1::6379"];
    args.extend(PROFILE_OPTS);
    args.extend([IMAGE, "valkey-server"]);
    args.extend(flags.iter().map(String::as_str));
    let mut will = cluster.run_lock().will().expect("a will");
    let id = will.create(&args).expect("a container");
    let mut scratch = Scratch {
        id,
        addr: String::new(),
        _will: will,
    };
    let to = format!("{}:/data/dump.rdb", scratch.id);
    docker(&["cp", dump.to_str().unwrap(), &to]).expect("the dump");
    docker(&["start", &scratch.id]).expect("a start");
    let port = docker(&["port", &scratch.id, "6379/tcp"]).expect("a port");
    scratch.addr = port.lines().next().expect("a port").trim().to_owned();
    let until = Instant::now() + READY_TIMEOUT;
    // it refuses while it loads
    while let Err(error) = converge::snapshot(&scratch.addr).await {
        assert!(Instant::now() < until, "{error:#}");
        sleep(Duration::from_millis(100)).await;
    }
    scratch
}

/// so many values of 1 MiB that no compression of an RDB makes small, by another node than the watched one
async fn fill_noise(cluster: &Cluster, mib: usize) {
    let mut client = cluster.client(1);
    let mut state = 1u64;
    for part in 0..mib {
        let noise: Vec<u8> = (0..MIB)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                (state >> 56) as u8
            })
            .collect();
        let mut set = cmd("SET");
        set.arg(format!("ll:noise:{part}")).arg(noise);
        assert_eq!(client.query(&set).await, Ok(Value::Okay));
    }
}

/// what `valkeyraft backup-verify` says of a file that it takes
pub(super) fn verified(file: &Path) -> String {
    let output = Command::new(binary())
        .arg("backup-verify")
        .arg(file)
        .output()
        .expect("backup-verify");
    let said = String::from_utf8(output.stdout).expect("text");
    assert_eq!(output.status.code(), Some(0), "{said}");
    said
}

/// the reference backend replays its own log, then loses its links so the other voters
/// can keep writing without moving the reference slot during the backup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_restore_of_three_and_of_two_keeps_the_backup_slot() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let original = std::fs::read(node_file(&cluster)).unwrap();
    let backups = with_backups(&mut cluster, 1).await;
    cluster.kill(VICTIM);
    cluster.restart_backend(VICTIM).await.unwrap();
    cluster.restart(VICTIM).await.unwrap();
    cluster.quiesce(QUIESCE).await.unwrap();
    let acl = cluster
        .client(VICTIM)
        .query(cmd("ACL").arg("LIST"))
        .await
        .unwrap();
    let mut client = cut_off(&cluster).await;
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let load = writers(&cluster, &[1, 2], &stop, &written);
    sleep(Duration::from_secs(2)).await;
    let expected = converge::snapshot(&cluster.backend_addrs()[VICTIM])
        .await
        .unwrap();
    let before = written.load(Ordering::Relaxed);
    let saved = backup(&mut client, "restore").await.unwrap();
    stop.store(true, Ordering::Relaxed);
    join(load).await;
    assert!(written.load(Ordering::Relaxed) > before);
    assert_eq!(converge::snapshot(&expected.addr).await.unwrap(), expected);
    let file = cluster.dir().join("saved.vrbackup");
    std::fs::rename(backups.join(&saved["name"]), &file).unwrap();
    for i in 0..NODES {
        cluster.kill(i);
    }
    std::fs::write(node_file(&cluster), original).unwrap();
    for i in [0, 1] {
        let result = Command::new(binary())
            .arg("backup-verify")
            .arg(&file)
            .arg("--wal")
            .arg(cluster.dir().join(format!("node{i}")))
            .output()
            .unwrap();
        let text = String::from_utf8(result.stdout).unwrap();
        assert_eq!(result.status.success(), i == VICTIM, "{text}");
        assert!(text.contains("wal_writes:"), "{text}");
    }
    restore(&mut cluster, "--backup", &file, &[], &expected, &acl).await;
    // a fresh restore under an id that already joined cannot replace that wal
    cluster.kill(VICTIM);
    cluster.wipe_wal(VICTIM).unwrap();
    std::fs::create_dir_all(bases(&cluster, VICTIM)).unwrap();
    cluster.restart_backend(VICTIM).await.unwrap();
    let second = Command::new(binary())
        .args(["restore", "--config"])
        .arg(node_file(&cluster))
        .arg("--backup")
        .arg(&file)
        .args(["--restore-id", "test-3"])
        .output()
        .unwrap();
    assert!(second.status.success(), "{second:?}");
    super::admin::start_node(&mut cluster, VICTIM).await;
    super::admin::wait_word(&cluster, VICTIM, "lost_log").await;
    restore(&mut cluster, "--backup", &file, &[0, 2], &expected, &acl).await;

    // restore ends with RING SYNC on both voters. Its barriers change the marker
    // and therefore DEBUG DIGEST, even though the client keys stay the same.
    let addrs = cluster.backend_addrs();
    let synced = converge::compare(&[addrs[0].clone(), addrs[2].clone()])
        .await
        .unwrap();
    assert!(synced.equal(), "{synced}");
    assert_ne!(synced.0[0].marker, expected.marker);
    assert_eq!(synced.0[0].sweep, expected.sweep);

    // Lose the other voter. An empty backend forces the start to read the restored base.
    cluster.kill(2);
    cluster.terminate(VICTIM).unwrap();
    assert!(
        cluster
            .wait_exit(VICTIM, READY_TIMEOUT)
            .await
            .unwrap()
            .success()
    );
    let output = Command::new(binary())
        .args(["recover-one", "--config"])
        .arg(node_file(&cluster))
        .args(["--recovery-id", "after-restore", "--accept-loss"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    cluster.restart_backend(VICTIM).await.unwrap();
    cluster.restart(VICTIM).await.unwrap();
    let got = converge::snapshot(&cluster.backend_addrs()[VICTIM])
        .await
        .unwrap();
    assert_eq!(got.marker, synced.0[0].marker);
    assert_eq!(got.digest, synced.0[0].digest);
    assert_eq!(got.sweep, expected.sweep);
    assert_eq!(
        cluster
            .client(VICTIM)
            .query(cmd("ACL").arg("LIST"))
            .await
            .unwrap(),
        acl
    );
    cluster.settled([VICTIM]).await.unwrap();
    cluster
        .client(VICTIM)
        .with_mode(Mode::Quorum)
        .query(cmd("SET").arg("recovered").arg("yes"))
        .await
        .unwrap();

    // its one file is that of the restore, which is no file of this history
    let learner = add_learner(&mut cluster, VICTIM).await;
    cluster
        .wait_log(
            learner,
            "and no member has offered a suitable file yet",
            READY_TIMEOUT,
        )
        .await
        .unwrap();
    wait_word(&cluster, learner, "learner").await;
    follows(&cluster, &[VICTIM, learner]).await;
    serves_nobody(&cluster, learner, "recovered").await;
    assert_eq!(cluster.log(learner).matches(INSTALLED).count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_restore_of_one_from_a_kept_backend() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    cluster.quiesce(QUIESCE).await.unwrap();
    let acl = cluster
        .client(VICTIM)
        .query(cmd("ACL").arg("LIST"))
        .await
        .unwrap();
    for i in 0..NODES {
        cluster.kill(i);
    }
    let expected = converge::snapshot(&cluster.backend_addrs()[VICTIM])
        .await
        .unwrap();
    let file = cluster.dir().join("kept.rdb");
    // the CLI needs a seekable file to remove the replication delimiter
    let container = cluster.backend_container(VICTIM);
    let name = docker(&["exec", container, "mktemp"]).unwrap();
    let name = name.trim();
    let dump = docker(&["exec", container, "valkey-cli", "--rdb", name])
        .and_then(|_| docker(&["cp", &format!("{container}:{name}"), file.to_str().unwrap()]));
    docker(&["exec", container, "rm", name]).unwrap();
    dump.unwrap();
    restore(&mut cluster, "--rdb", &file, &[0], &expected, &acl).await;
    restore(&mut cluster, "--rdb", &file, &[0, 2], &expected, &acl).await;
    super::membership::grow_restored_pair(&mut cluster).await;
}

/// the client ports stay closed until the new history starts. no SYNC or write before
/// the comparison, since it would change the marker and thus the digest.
async fn restore(
    cluster: &mut Cluster,
    source: &str,
    file: &Path,
    voters: &[usize],
    expected: &converge::Backend,
    acl: &Value,
) {
    let nodes = if voters.is_empty() {
        &[0, 1, 2][..]
    } else {
        voters
    };
    for i in 0..NODES {
        cluster.kill(i);
    }
    for &i in nodes {
        cluster.wipe_wal(i).unwrap();
        std::fs::create_dir_all(bases(cluster, i)).unwrap();
        cluster.restart_backend(i).await.unwrap();
        let mut command = Command::new(binary());
        command
            .arg("restore")
            .arg("--config")
            .arg(cluster.dir().join(format!("node{i}.toml")))
            .arg(source)
            .arg(file)
            .arg("--restore-id")
            .arg(format!("test-{}", nodes.len()));
        if !voters.is_empty() {
            command.arg("--voters").arg(
                voters
                    .iter()
                    .map(usize::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
        // each call must first deal with the preceding interruption. the segment
        // acquires its name only after the base file has its own durable name.
        let stop = |command: &mut Command, point: &str| {
            let out = command.env("VR_FAILPOINT", point).output().unwrap();
            command.env_remove("VR_FAILPOINT");
            assert!(
                !out.status.success()
                    && String::from_utf8_lossy(&out.stderr)
                        .contains(&format!("failpoint {point} fired")),
                "{point}: {out:?}"
            );
        };
        if i == VICTIM && nodes.len() != 2 {
            if source == "--rdb" {
                stop(&mut command, "after-install-record");
                cluster.restart_backend(i).await.unwrap();
                let mut backend = cluster.backend(i);
                backend
                    .query(cmd("SET").arg("foreign").arg("untouched"))
                    .await
                    .unwrap();
                assert!(!command.output().unwrap().status.success());
                assert_eq!(
                    backend
                        .query_as::<String>(cmd("GET").arg("foreign"))
                        .await
                        .unwrap(),
                    "untouched"
                );
                cluster.restart_backend(i).await.unwrap();
                stop(&mut command, "after-install-flush");
                stop(&mut command, "after-install-load");
            }
            for point in [
                "after-take-stream",
                "after-take-sync",
                "after-take-rename",
                "after-segment-create",
                "after-segment-write",
                "after-segment-sync",
            ] {
                stop(&mut command, point);
            }
        }
        if nodes.len() == 3 && i != VICTIM {
            stop(
                &mut command,
                if i == 1 {
                    "after-segment-rename"
                } else {
                    "after-segment-dir-sync"
                },
            );
        } else {
            let output = command.output().unwrap();
            assert!(output.status.success(), "{output:?}");
            let report = String::from_utf8(output.stdout).unwrap();
            let warning = "two voters: the cluster stops when one of them is away. No node may stop until a third voter is there. When both are ready, add one: RING ADD, then RING PROMOTE";
            assert_eq!(
                report.lines().any(|line| line == warning),
                nodes.len() == 2,
                "{report}"
            );
        }
        let second = command.output().unwrap();
        assert!(!second.status.success(), "a completed directory was reused");
        if source == "--rdb" && i == VICTIM {
            use std::fs;

            // keep the completed base and try the same salvage with an empty WAL
            let base = bases(cluster, i);
            let wal = base.parent().unwrap();
            let saved = cluster.dir().join("saved-wal");
            let file = newest(cluster);
            let bytes = fs::read(&file).unwrap();
            fs::rename(wal, &saved).unwrap();
            fs::create_dir(wal).unwrap();
            fs::rename(saved.join("bases"), &base).unwrap();
            let wrong = command.output().unwrap();
            assert!(!wrong.status.success(), "{wrong:?}");
            assert!(String::from_utf8_lossy(&wrong.stderr).contains("base_dir"));
            assert_eq!(bytes, fs::read(file).unwrap());
            fs::rename(&base, saved.join("bases")).unwrap();
            fs::remove_dir(wal).unwrap();
            fs::rename(saved, wal).unwrap();
        }
    }
    for &i in nodes {
        cluster.start_node(i).unwrap();
    }
    for &i in nodes {
        cluster.wait_ready(i, READY_TIMEOUT).await.unwrap();
        if source == "--rdb" {
            assert_eq!(number(cluster, i, "apply_needed_from").await, Some(0));
        }
        let got = converge::snapshot(&cluster.backend_addrs()[i])
            .await
            .unwrap();
        assert_eq!(got.marker, expected.marker);
        assert_eq!(got.digest, expected.digest);
        assert_eq!(got.sweep, expected.sweep);
        let list = cluster
            .client(i)
            .query(cmd("ACL").arg("LIST"))
            .await
            .unwrap();
        assert_eq!(&list, acl);
    }
    cluster.settled(nodes.iter().copied()).await.unwrap();
}

/// C14: a backup while all nodes write is a file that `backup-verify` takes and that a backend loads, with the
/// marker of its slot. its node then starts with an empty backend and that file as its one base file, and ends
/// with the dataset of the two others, which have the whole log by their own way. a second backup, of a node
/// that the others have cut off while they write on, loads into the dataset of that backend at its slot
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_a_backup_under_load_loads_into_the_dataset_of_its_slot() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let backups = with_backups(&mut cluster, 1).await;
    let mut client = cluster.client(VICTIM);

    let (stop, written) = (Arc::new(AtomicBool::new(false)), Arc::default());
    let load = writers(&cluster, &[0, 1, 2], &stop, &written);
    sleep(Duration::from_secs(1)).await;
    let before = written.load(Ordering::Relaxed);
    let busy = backup(&mut client, "busy").await.expect("a backup");
    let through = written.load(Ordering::Relaxed) - before;
    assert!(through > 0, "no write went through beside the backup");
    stop.store(true, Ordering::Relaxed);
    join(load).await;
    let file = backups.join(&busy["name"]);
    let said = verified(&file);
    let slot = format!("\nslot: {}\n", busy["slot"]);
    assert!(said.contains(&slot), "{said}");
    let marker = said.lines().find_map(|line| line.strip_prefix("marker: "));
    let marker = marker.expect("a marker").to_owned();
    let loaded = scratch(&cluster, &file).await;
    let loaded = converge::snapshot(&loaded.addr)
        .await
        .expect("the loaded one");
    assert_eq!(loaded.marker, Some(marker));

    // the backend is new, and the one base file is the copy from backup_dir under the name of its slot
    cluster.kill(VICTIM);
    let emptied = cluster.restart_backend(VICTIM).await;
    emptied.expect("an empty backend");
    for name in files(&cluster) {
        std::fs::remove_file(bases(&cluster, VICTIM).join(name)).unwrap();
    }
    let next: u64 = busy["slot"].parse().expect("a slot");
    std::fs::copy(&file, bases(&cluster, VICTIM).join(name(next))).unwrap();
    let from = cluster.log_len(VICTIM);
    cluster
        .restart(VICTIM)
        .await
        .expect("a start from the backup");
    assert_eq!(begins(&cluster, from).await, next.to_string());
    cluster.quiesce(READY_TIMEOUT).await.expect("quiesce");
    assert_converged(&cluster).await;
    let mut client = cluster.client(VICTIM);

    client.isolate(1).await.expect("isolate 1");
    client.isolate(2).await.expect("isolate 2");
    let stop = Arc::new(AtomicBool::new(false));
    let load = writers(&cluster, &[1, 2], &stop, &Arc::default());
    // what the node had been told is applied by then
    sleep(Duration::from_secs(2)).await;
    let applied = async |client: &mut Client| {
        let info = client.info().await.expect("RING INFO");
        info.num("applied").expect("applied")
    };
    let before = applied(&mut client).await;
    let cut = backup(&mut client, "cut").await.expect("a backup");
    // the backend of the node stands at the slot of the file, before the backup and after the compare
    assert_eq!(cut["slot"], (before + 1).to_string());
    let file = backups.join(&cut["name"]);
    verified(&file);
    let loaded = scratch(&cluster, &file).await;
    let backends = [cluster.backend_addrs()[VICTIM].clone(), loaded.addr.clone()];
    let compared = converge::compare(&backends).await.expect("two backends");
    assert!(compared.equal(), "{compared}");
    assert_eq!(applied(&mut client).await, before);
    stop.store(true, Ordering::Relaxed);
    join(load).await;
    client.heal(None).await.expect("heal");
    // a RING SYNC finds no quorum until the links are back
    cluster.quiesce(READY_TIMEOUT).await.expect("quiesce");
    assert_converged(&cluster).await;
}

/// C14: a backup that would meet the reserve leaves no file, and the node goes on
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_a_backup_that_meets_the_reserve_leaves_nothing() {
    let mut cluster = cluster_with(Turn::Any, BY_HAND).await;
    let backups = with_backups(&mut cluster, 1).await;
    let mut client = cluster.client(VICTIM);
    // the newest base file says that a backup is small, and the data have grown since
    take(&mut client).await.expect("a base file");
    verified(&newest(&cluster));
    fill_noise(&cluster, 8).await;
    client.sync().await.expect("RING SYNC");
    for volume in [5 * MIB, MIB / 2] {
        debug(&mut client, &["ROOM", &volume.to_string()]).await;
        let refused = backup(&mut client, "full").await;
        let told = format!("{refused:?}");
        assert!(told.contains("no backup: "), "{told}");
        assert!(told.contains("backup_reserve_mb"), "{told}");
        assert_eq!(names(&backups), [""; 0]);
    }
    debug(&mut client, &["ROOM", &(1u64 << 40).to_string()]).await;
    let done = backup(&mut client, "room").await.expect("a backup");
    assert_eq!(names(&backups), [done["name"].as_str()]);
    assert_converged(&cluster).await;
}

/// C14: a node that ends while it writes a backup starts without the temporary file, and the next one works
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "e2e: needs docker and the node binary, VR_E2E=1 (docs/E2E.md)"]
async fn c14_a_kill_while_a_backup_is_written_leaves_no_temporary_file() {
    let mut cluster = cluster(Turn::Any).await;
    let backups = with_backups(&mut cluster, 1).await;
    let mut client = cluster.client(VICTIM);
    let armed = client.failpoint("after-backup-copy", 1).await;
    armed.expect("arm the failpoint");
    let taken = backup(&mut client, "cut").await;
    assert!(matches!(taken, Err(CallError::Unknown(_))), "{taken:?}");
    let status = cluster.wait_exit(VICTIM, READY_TIMEOUT).await;
    assert!(!status.expect("the node ends").success());
    let left = names(&backups);
    assert!(left.len() == 1 && left[0].ends_with(".part"), "{left:?}");

    cluster.restart(VICTIM).await.expect("a start");
    assert_eq!(names(&backups), [""; 0]);
    let mut client = cluster.client(VICTIM);
    let done = backup(&mut client, "next").await.expect("a backup");
    assert_eq!(names(&backups), [done["name"].as_str()]);
    verified(&backups.join(&done["name"]));
    assert_converged(&cluster).await;
}
