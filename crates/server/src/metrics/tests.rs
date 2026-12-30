mod monitoring;

use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::status::{
    FetchStep, Turn,
    tests::{VOTER, linked, status, status_since, turn},
};

/// reads the text format as a scraper does: the samples of each metric by their labels
fn parse(text: &str) -> BTreeMap<String, (String, BTreeMap<String, f64>)> {
    let mut metrics: BTreeMap<String, (String, BTreeMap<String, f64>)> = BTreeMap::new();
    let mut helped = BTreeSet::new();
    let mut last = String::new();
    assert!(text.ends_with('\n'));
    for line in text.lines() {
        if let Some(help) = line.strip_prefix("# HELP ") {
            let (name, help) = help.split_once(' ').expect("a help text");
            assert!(!help.is_empty() && helped.insert(name.to_owned()), "{name}");
            continue;
        }
        if let Some(kind) = line.strip_prefix("# TYPE ") {
            let (name, kind) = kind.split_once(' ').expect("a type");
            assert!(helped.contains(name), "{name} has no help");
            assert!(["counter", "gauge", "histogram"].contains(&kind));
            assert_eq!(kind == "counter", name.ends_with("_total"), "{name}");
            let new = metrics.insert(name.to_owned(), (kind.to_owned(), BTreeMap::new()));
            assert!(new.is_none(), "{name} is declared twice");
            last = name.to_owned();
            continue;
        }
        let (series, value) = line.rsplit_once(' ').expect("a value");
        let value = value.parse().unwrap_or_else(|_| panic!("{line}"));
        let (name, labels) = match series.split_once('{') {
            Some((name, labels)) => (name, labels.strip_suffix('}').expect("closed labels")),
            None => (series, ""),
        };
        assert!(
            labels.is_empty()
                || labels.split(',').all(|label| {
                    let (key, value) = label.split_once("=\"").expect("a quoted value");
                    let word = |c: char| c.is_ascii_lowercase() || c == '_';
                    let value = value.strip_suffix('"').expect("a closed quote");
                    key.chars().all(word) && !value.contains(['"', '\\'])
                }),
            "{line}"
        );
        let (kind, samples) = metrics.get_mut(&last).expect("declared before its samples");
        let suffix = name
            .strip_prefix(&last)
            .unwrap_or_else(|| panic!("{line} below {last}"));
        let allowed: &[&str] = if kind == "histogram" {
            &["_bucket", "_sum", "_count"]
        } else {
            &[""]
        };
        assert!(allowed.contains(&suffix), "{line}");
        let new = samples.insert(format!("{suffix}{{{labels}}}"), value);
        assert!(new.is_none(), "{line} is there twice");
    }
    metrics
}

fn check_names(arbiter: bool, metrics: &BTreeMap<String, (String, BTreeMap<String, f64>)>) {
    let names: BTreeSet<_> = METRICS.iter().map(|row| row.0).collect();
    assert_eq!(names.len(), METRICS.len(), "a name is there twice");
    let declared: BTreeMap<_, _> = METRICS
        .iter()
        .filter(|row| shows(arbiter, row.0))
        .map(|row| (format!("valkeyraft_{}", row.0), row.1.word().to_owned()))
        .collect();
    let read = metrics
        .iter()
        .map(|(name, (kind, _))| (name.clone(), kind.clone()));
    assert_eq!(read.collect::<BTreeMap<_, _>>(), declared);
}

/// a node in service: every metric has a sample, but those from /proc and the one of a rebuild
fn serves(status: &Status) {
    let claim = valkeyraft_core::AheadInfo::default();
    (status.order).turn(status.now(), Some(claim), Some(1), [0, 1].into_iter());
    status.tls.lock().unwrap().expiry = Some(2_000_000_000);
    status.tls.lock().unwrap().client_expiry = Some(2_000_000_000);
    status
        .acl
        .get_or_init(|| Arc::new(crate::auth::Acl::with_initial("", Vec::new())));
    status.acl_log_entries.set(Some(0));
    status.takes.kept(Duration::from_millis(5), 7);
    status.bases.change(|known| {
        known.newest_is(None);
        known.written = Some(-17);
        known.holds[0] = Some((2, 0));
        known.took = Some(Duration::from_millis(5));
        known.feed_proven = true;
        known.tight = 2;
        known.set_aside = 3;
        known.free = Some(999);
        known.next_bytes = Some(1000);
    });
    status.takes.backup_ends(Some((3, 7)));
    status.sample_wal_space(status.now(), Some(0));
    status.heard(0, std::time::Instant::now());
    status.peer_clock(
        0,
        crate::clock::Sample {
            wall_ms: status.wall.read().saturating_sub(60_000),
            received_ms: status.now() / 1000,
        },
    );
    let peer = status.peers().next().unwrap();
    peer.applied.set(Some(3));
    for peer in status.peers() {
        status.said(peer, linked());
    }
    status.wal_sync.get_or_init(Default::default);
    status.brake.since.follow(true, status);
    status.brake.lag.set(Some(5));
    status.brake.lag_epochs.set(Some(1));
    status.brake.apart_since.follow(true, status);
    *status.brake.apart.lock().unwrap() = vec![1];
    status.turn(Turn {
        applied: Some(4),
        backend_online: true,
        t_eff: 1500,
        quorum_votes: 1,
        lease: crate::status::Lease {
            held: false,
            margin: -1,
            missing: 2,
        },
        place: VOTER,
        ..turn(Some(Reason::NoQuorum))
    });
}

/// an arbiter that votes, with a full log
fn arbiter() -> Status {
    let config = crate::config::Config::parse(
        r#"
cluster_name = "test"
node_id = 2
role = "arbiter"
peer_addr = "a:1"
wal_dir = "w"
arbiter_backlog_max_mb = 64
members = [{ id = 0, addr = "a:2" }, { id = 1, addr = "a:3" }, { id = 2, addr = "a:1", role = "arbiter" }]
"#,
    );
    let status = Status::new(&config.unwrap());
    let log = status.arbiter.as_ref().unwrap();
    log.retained.set(Some(64 << 20));
    log.hold.store(true, Relaxed);
    log.behind.follow(true, &status);
    status.turn(turn(None));
    status
}

/// a line of a backend that is not there would raise an alert
#[test]
fn an_arbiter_shows_its_log_and_nothing_of_a_backend() {
    let metrics = parse(&text(&arbiter()));
    check_names(true, &metrics);
    let value = |name: &str| metrics[&format!("valkeyraft_{name}")].1["{}"];
    let log = ["retained_bytes", "limit_bytes", "hold", "behind_base"];
    let log = log.map(|name| value(&format!("arbiter_{name}")));
    assert_eq!(log, [67_108_864.0, 67_108_864.0, 1.0, 1.0]);
    assert!(value("arbiter_behind_base_seconds") >= 0.0);
    let status = arbiter();
    status
        .arbiter
        .as_ref()
        .unwrap()
        .behind
        .follow(false, &status);
    let later = parse(&text(&status));
    assert_eq!(later["valkeyraft_arbiter_behind_base"].1["{}"], 0.0);
    let age = &later["valkeyraft_arbiter_behind_base_seconds"].1;
    assert!(age.is_empty(), "{age:?}");
    let ready = &metrics["valkeyraft_ready"].1;
    assert_eq!(*ready, [("{role=\"arbiter\"}".into(), 1.0)].into());
    let shown: serde_json::Value = serde_json::from_str(&arbiter().json()).unwrap();
    assert!(shown["backend"].is_null() && shown["arbiter"]["hold"] == true);
    for name in ["backend_up", "applied_slot", "clients", "base_log_slots"] {
        assert!(
            !metrics.contains_key(&format!("valkeyraft_{name}")),
            "{name}"
        );
    }
}

#[test]
fn suppressed_refusals_still_count_for_each_peer_and_reason() {
    let status = status();
    let failures = &status.handshake_failures;
    assert_eq!(failures.refusal(0, "duplicate_id"), Some(0));
    assert_eq!(failures.refusal(0, "duplicate_id"), None);
    let metrics = parse(&text(&status));
    let totals = &metrics["valkeyraft_peer_refused_total"].1;
    for reason in ["duplicate_id", "lost_log", "rolled_back"] {
        let label = format!("{{peer=\"0\",reason=\"{reason}\"}}");
        assert_eq!(
            totals[&label],
            if reason == "duplicate_id" { 2.0 } else { 0.0 }
        );
    }
}

#[test]
fn peer_counters_follow_the_same_list_as_the_gauges() {
    let status = status();
    let failures = &status.handshake_failures;
    failures.refusal(0, "duplicate_id");
    for listed in [true, false, true] {
        for peer in status.peers() {
            let mut said = linked();
            said.listed = peer.id != 0 || listed;
            status.said(peer, said);
        }
        status.turn(turn(None));
        let scrape = text(&status);
        assert_eq!(scrape.contains("peer=\"0\""), listed);
        for name in [
            "queue_bytes",
            "sent_bytes_total",
            "received_bytes_total",
            "refused_total",
        ] {
            let sample = |id| scrape.contains(&format!("valkeyraft_peer_{name}{{peer=\"{id}\""));
            assert!(sample(2), "{name}");
            assert_eq!(sample(0), listed, "{name}");
        }
        if listed {
            assert!(scrape.contains("peer=\"0\",reason=\"duplicate_id\"} 1\n"));
        }
    }
}

#[test]
fn wal_space_distinguishes_zero_failure_and_staleness() {
    let status = status();
    let now = status.now();
    assert_eq!(status.wal_space(now), None);
    status.sample_wal_space(now, Some(0));
    assert_eq!(status.wal_space(now + 60_000_000), Some(0));
    assert_eq!(status.wal_space(now + 60_000_001), None);
    status.sample_wal_space(now, None);
    assert_eq!(status.wal_space(now), None);
}

#[test]
fn a_blocked_wal_probe_does_not_hold_metrics_or_runtime_shutdown() {
    use std::sync::mpsc::channel;

    let wait = crate::testing::WAIT;
    let (entered, probing) = channel();
    let (release, blocked) = channel();
    let (finished, done) = channel();
    let node = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let status = status();
        runtime.block_on(async {
            wal_space_worker(&status, move || {
                if entered.send(()).is_ok() {
                    blocked.recv().unwrap();
                }
                Some(0)
            });
            probing.recv_timeout(wait).unwrap();
            assert!(
                parse(&text(&status))["valkeyraft_wal_free_bytes"]
                    .1
                    .is_empty()
            );
        });
        drop(status);
        drop(runtime);
        finished.send(()).unwrap();
    });
    let stopped = done.recv_timeout(wait);
    release.send(()).unwrap();
    node.join().unwrap();
    assert_eq!(stopped, Ok(()));
}

#[test]
fn a_scraper_reads_every_declared_metric() {
    let status = status();
    let starting = parse(&text(&status));
    check_names(false, &starting);
    assert_eq!(
        starting["valkeyraft_peer_handshakes_failed_total"].1,
        ["limit", "timeout", "protocol", "tls"]
            .map(|word| (format!("{{reason=\"{word}\"}}"), 0.0))
            .into()
    );
    // the actor has written nothing yet, and 0 would be a lie
    let rows = || METRICS.iter().filter(|row| shows(false, row.0));
    for row in rows().filter(|row| row.3) {
        let samples = &starting[&format!("valkeyraft_{}", row.0)].1;
        assert!(samples.is_empty(), "{}", row.0);
    }
    assert!(
        starting["valkeyraft_peer_clock_offset_seconds"]
            .1
            .is_empty()
    );

    status.peer_build(0, "never-in-a-metric");
    status.commit.observe(Duration::from_micros(500));
    status.commit.observe(Duration::from_micros(501));
    status.commit.observe(Duration::from_secs(11));
    status.entries[3].add(2);
    serves(&status);
    status.fetches.step(FetchStep::Download, Some(1));
    let nothing = status.base_files(0);
    assert!(nothing.contains(&("base_fetched_reason", serde_json::Value::Null)));
    for reason in [
        crate::transfer::Reason::Behind,
        crate::transfer::Reason::CannotTake,
    ] {
        status.fetches.took(reason);
    }
    status.needed_from.set(Some(2));
    let shown = status.base_files(0);
    for (name, value) in [
        ("base_fetched_total", serde_json::json!(2)),
        ("base_fetched_behind_total", serde_json::json!(1)),
        ("base_fetched_no_file_total", serde_json::json!(0)),
        ("base_fetched_cannot_take_total", serde_json::json!(1)),
        ("base_fetched_reason", serde_json::json!("cannot_take")),
    ] {
        assert!(shown.contains(&(name, value)), "{shown:?}");
    }
    assert!(!text(&status).contains("never-in-a-metric"));
    let running = parse(&text(&status));
    check_names(false, &running);
    // from /proc, or without a fact at this moment
    let absent = [
        "process_resident_memory_bytes",
        "process_open_fds",
        "rebuild_progress_age_seconds",
    ];
    for row in rows().filter(|row| !absent.contains(&row.0)) {
        let samples = &running[&format!("valkeyraft_{}", row.0)].1;
        assert!(!samples.is_empty(), "{}", row.0);
    }
    let value = |name: &str, labels: &str| {
        let samples = &running[&format!("valkeyraft_{name}")].1;
        samples.get(labels).copied()
    };
    assert_eq!(value("applied_slot", "{}"), Some(4.0));
    assert_eq!(value("log_time_seconds", "{}"), Some(1.5));
    assert_eq!(value("ready", "{role=\"data\"}"), Some(0.0));
    let of_an_arbiter = [
        "write_hold",
        "quorum_apart",
        "quorum_arbiter_lag_slots",
        "quorum_arbiter_lag_epochs",
    ];
    let of_an_arbiter = of_an_arbiter.map(|name| value(name, "{}"));
    assert_eq!(of_an_arbiter, [Some(1.0), Some(1.0), Some(5.0), Some(1.0)]);
    let fetch = "{peer=\"1\",step=\"download\"}";
    assert_eq!(value("base_fetch", fetch), Some(1.0));
    for (name, expected) in [
        ("apply_needed_from", 2.0),
        ("base_log_bytes", 17.0),
        ("feed_proven", 1.0),
        ("base_tight_total", 2.0),
        ("base_set_aside_total", 3.0),
        ("base_dir_free_files", 0.999),
        ("apply_audit_findings_total", 0.0),
    ] {
        assert_eq!(value(name, "{}"), Some(expected), "{name}");
    }
    for (reason, count) in [("behind", 1.0), ("no_file", 0.0), ("cannot_take", 1.0)] {
        let label = format!("{{reason=\"{reason}\"}}");
        assert_eq!(value("base_fetched_total", &label), Some(count), "{reason}");
    }
    assert_eq!(
        value("not_ready", "{role=\"data\",reason=\"no_quorum\"}"),
        Some(1.0)
    );
    let reasons = &running["valkeyraft_not_ready"].1;
    assert_eq!(reasons.len(), Reason::ALL.len());
    assert_eq!(reasons.values().sum::<f64>(), 1.0);
    assert_eq!(value("quorum_heard", "{}"), Some(2.0));
    assert_eq!(value("quorum_votes", "{}"), Some(1.0));
    let lease = ["quorum", "quorum_margin", "quorum_missing"].map(|name| value(name, "{}"));
    assert_eq!(lease, [Some(0.0), Some(-1.0), Some(2.0)]);
    assert_eq!(value("peer_applied_slot", "{peer=\"0\"}"), Some(3.0));
    assert_eq!(value("peer_applied_slot", "{peer=\"2\"}"), None);
    assert!(value("peer_clock_offset_seconds", "{peer=\"0\"}").unwrap() < 0.0);
    assert_eq!(value("peer_clock_offset_seconds", "{peer=\"2\"}"), None);
    assert_eq!(value("apply_entries_total", "{kind=\"reap\"}"), Some(2.0));
    // a bucket holds what is not above its bound, and everything below it
    for (bound, count) in [("0.0005", 1.0), ("0.001", 2.0), ("10", 2.0), ("+Inf", 3.0)] {
        let label = format!("_bucket{{le=\"{bound}\"}}");
        assert_eq!(value("commit_seconds", &label), Some(count), "{bound}");
    }
    assert_eq!(value("commit_seconds", "_count{}"), Some(3.0));
    assert_eq!(value("commit_seconds", "_sum{}"), Some(11.001_001));

    // before the first entry
    status.turn(turn(None));
    let running = parse(&text(&status));
    assert_eq!(running["valkeyraft_applied_slot"].1["{}"], -1.0);
    assert!(running["valkeyraft_log_time_seconds"].1.is_empty());
}

/// the lease ends between two samples as well as between two scrapes, and each scrape has one verdict
#[test]
fn a_scrape_around_the_end_of_the_lease_has_one_verdict() {
    let lease = Duration::from_millis(30);
    let status = status_since(Duration::ZERO, lease);
    let mut seen = [0, 0];
    let started = std::time::Instant::now();
    // on a busy host a whole lease can pass before the first scrape of a round
    for round in 0.. {
        if round >= 3 && !seen.contains(&0) {
            break;
        }
        assert!(started.elapsed() < crate::testing::WAIT, "{seen:?}");
        status.turn(turn(None));
        let began = std::time::Instant::now();
        while began.elapsed() < lease * 2 {
            let scrape = parse(&text(&status));
            let ready = scrape["valkeyraft_ready"].1["{role=\"data\"}"];
            let reasons = &scrape["valkeyraft_not_ready"].1;
            let stalled = reasons["{role=\"data\",reason=\"stalled\"}"];
            assert_eq!(ready + stalled, 1.0);
            assert_eq!(ready + reasons.values().sum::<f64>(), 1.0);
            seen[stalled as usize] += 1;
        }
    }
}

#[test]
fn nothing_private_is_a_label() {
    assert!(!text(&status()).to_lowercase().contains("private"));
}

/// the order of the samples of `apply_entries_total` is that of the enum
#[test]
fn the_kinds_of_entries_have_their_places() {
    use valkeyraft_proto::EntryKind;
    let kinds = [
        EntryKind::Cmd,
        EntryKind::Txn,
        EntryKind::Barrier,
        EntryKind::Reap,
    ];
    assert_eq!(kinds.map(|kind| kind as usize), [0, 1, 2, 3]);
}
