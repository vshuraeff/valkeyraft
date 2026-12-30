//! /metrics in the text format of prometheus, version 0.0.4. one table declares each
//! metric with its type, its help and how it is read. a label is a node id or a word of this program

use std::collections::BTreeMap;
use std::fmt::{Display, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, UNIX_EPOCH};

use valkeyraft_cmd::{BlockCmd, Route, ScriptCmd, TxnCmd};
use valkeyraft_proto::{Mode, NodeId};

use crate::status::{LastBackup, LastTake, Look, Reason, Shown, Status, Voters};

/// upper bounds in microseconds
const BUCKETS: [u64; 13] = [
    500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000,
    2_500_000, 10_000_000,
];

#[derive(Default)]
pub(crate) struct Counter(AtomicU64);

impl Counter {
    pub(crate) fn add(&self, n: u64) {
        self.0.fetch_add(n, Relaxed);
    }

    /// for a count that its writer keeps itself
    pub(crate) fn set(&self, total: u64) {
        self.0.store(total, Relaxed);
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) enum RequestRoute {
    Read,
    Write,
    #[default]
    Local,
}

impl From<&Route> for RequestRoute {
    fn from(route: &Route) -> Self {
        match route {
            Route::Read
            | Route::Block(BlockCmd::XRead | BlockCmd::Wait)
            | Route::Script(
                ScriptCmd::EvalRo
                | ScriptCmd::EvalShaRo
                | ScriptCmd::Show
                | ScriptCmd::Exists
                | ScriptCmd::Help,
            ) => Self::Read,
            Route::Write
            | Route::Block(BlockCmd::Pop)
            | Route::Txn(TxnCmd::Exec)
            | Route::Script(
                ScriptCmd::Eval | ScriptCmd::EvalSha | ScriptCmd::Load | ScriptCmd::Flush,
            ) => Self::Write,
            _ => Self::Local,
        }
    }
}

/// why RING ADD, PROMOTE, REMOVE or ADDR changed nothing. a change whose end is not known is
/// none of them
pub(crate) const CHANGE_REFUSED: [&str; 15] = [
    "closed",
    "pending",
    "id",
    "address",
    "arbiter",
    "limit",
    "unreachable",
    "not_candidate",
    "not_learner",
    "not_member",
    "last_member",
    "no_majority",
    "dead_voter",
    "cannot_leave",
    "void",
];

#[derive(Default)]
pub(crate) struct ClientMetrics {
    requests: [[Counter; 6]; 3],
    changes_refused: [Counter; CHANGE_REFUSED.len()],
    pub(crate) auth_failures: Counter,
    pub(crate) handshake_failures: Counter,
}

impl ClientMetrics {
    /// another word than those of a refusal counts nothing
    pub(crate) fn change_ends(&self, word: &str) {
        if let Some(at) = CHANGE_REFUSED.iter().position(|refused| *refused == word) {
            self.changes_refused[at].add(1);
        }
    }

    pub(crate) fn replied(&self, route: RequestRoute, reply: &[u8]) {
        let error = match reply {
            [b'-', text @ ..] => Some(text),
            [b'!', frame @ ..] => frame.splitn(2, |&b| b == b'\n').nth(1),
            _ => None,
        };
        let code = error.and_then(|text| text.split(u8::is_ascii_whitespace).next());
        let result = match code {
            None => 0,
            Some(b"LOADING") => 2,
            Some(b"CLUSTERDOWN") if reply == crate::node::REPLY_LOST.as_ref() => 5,
            Some(b"CLUSTERDOWN") => 3,
            Some(b"NOPERM" | b"NOAUTH" | b"WRONGPASS") => 4,
            Some(_) => 1,
        };
        self.requests[route as usize][result].add(1);
    }
}

#[derive(Default)]
pub(crate) struct Histogram {
    /// how many fell into each bucket, the last one is for those above every bound
    counts: [AtomicU64; BUCKETS.len() + 1],
    sum_us: AtomicU64,
}

impl Histogram {
    pub(crate) fn observe(&self, time: Duration) {
        let us = time.as_micros() as u64;
        let bucket = BUCKETS.partition_point(|&bound| bound < us);
        self.counts[bucket].fetch_add(1, Relaxed);
        self.sum_us.fetch_add(us, Relaxed);
    }
}

/// what the system says about this process, 0 for unknown. a walk over tens of thousands of open files takes
/// time, so it is not made for each scrape
#[derive(Default)]
pub(crate) struct Process {
    memory: AtomicU64,
    open_files: AtomicU64,
}

impl Process {
    pub(crate) fn measure(&self) {
        let files = std::fs::read_dir("/proc/self/fd").map_or(0, Iterator::count);
        self.memory.store(resident_memory().unwrap_or(0), Relaxed);
        self.open_files.store(files as u64, Relaxed);
    }
}

fn known(value: &AtomicU64) -> Option<u64> {
    Some(value.load(Relaxed)).filter(|&value| value != 0)
}

pub(crate) fn free_bytes(path: &Path) -> rustix::io::Result<u64> {
    let volume = rustix::fs::statvfs(path)?;
    Ok(volume.f_bavail.saturating_mul(volume.f_frsize))
}

pub(crate) fn sample_space(wal_dir: PathBuf, base_dir: PathBuf, status: &Arc<Status>) {
    let shown = Arc::downgrade(status);
    wal_space_worker(status, move || {
        if let Some(status) = shown.upgrade() {
            let free = status
                .bases
                .free_in(&base_dir)
                .ok()
                .zip(crate::basefile::unfinished(&base_dir).ok())
                .map(|(free, partial)| free.saturating_add(partial));
            status.bases.change(|known| known.free = free);
        }
        free_bytes(&wal_dir).ok()
    });
}

fn wal_space_worker(status: &Arc<Status>, mut probe: impl FnMut() -> Option<u64> + Send + 'static) {
    let status = Arc::downgrade(status);
    // a statvfs on a broken volume may never return, even when tokio shuts down
    let started = std::thread::Builder::new()
        .name("wal-space".into())
        .spawn(move || {
            while status.strong_count() != 0 {
                let started = Instant::now();
                let free = probe();
                let Some(status) = status.upgrade() else {
                    break;
                };
                status.sample_wal_space(status.at(started), free);
                drop(status);
                std::thread::sleep(Duration::from_secs(10).saturating_sub(started.elapsed()));
            }
        });
    if let Err(error) = started {
        tracing::warn!(%error, "cannot start WAL space sampling");
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Counter,
    Gauge,
    Histogram,
}

impl Kind {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

/// name without the prefix, type, help, whether the actor writes it, and what writes its samples. one that
/// the actor writes has no sample before its first turn
type Metric = (
    &'static str,
    Kind,
    &'static str,
    bool,
    fn(&mut Samples, &Status),
);

#[rustfmt::skip]
pub(crate) const METRICS: &[Metric] = &[
    ("build_info", Kind::Gauge, "Always 1, with the build in its labels.", false, |out, _| {
        let version = env!("CARGO_PKG_VERSION");
        // the commit comes from the environment of the build
        let commit = crate::COMMIT.replace(['\\', '"', '\n'], "_");
        let level = crate::LEVELS.end();
        out.with(format_args!("version=\"{version}\",commit=\"{commit}\",max_level=\"{level}\""), 1);
    }),
    ("process_start_time_seconds", Kind::Gauge, "Start of this process in unix time.", false, |out, s| {
        out.one(s.started_at.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64());
    }),
    ("log_lines_suppressed_total", Kind::Counter, "Log lines lost to the rate limit or to a full queue or write error.", false, |out, _| {
        let (limit, queue) = crate::log::counts();
        out.with(format_args!("cause=\"limit\""), limit);
        out.with(format_args!("cause=\"queue\""), queue);
    }),
    ("process_resident_memory_bytes", Kind::Gauge, "Resident memory, on linux only. Read each second.", false, |out, s| {
        out.any(known(&s.process.memory));
    }),
    ("process_open_fds", Kind::Gauge, "Open files and sockets, on linux only. Read each second.", false, |out, s| {
        out.any(known(&s.process.open_files));
    }),
    ("ready", Kind::Gauge, "1 when /readyz answers 200.", false, |out, s| {
        out.with(format_args!("role=\"{}\"", s.role()), u8::from(out.look.reason.is_none()));
    }),
    ("not_ready", Kind::Gauge, "1 for the reason why the node is not ready, 0 for the others.", false, |out, s| {
        let present = out.look.reason;
        for reason in Reason::ALL {
            let labels = format_args!("role=\"{}\",reason=\"{}\"", s.role(), reason.word());
            out.with(labels, u8::from(present == Some(reason)));
        }
    }),
    ("actor_turn_age_seconds", Kind::Gauge, "Age of the last finished turn of the actor.", true, |out, _| {
        out.any(out.look.turn_age().map(|age| age.as_secs_f64()));
    }),
    ("insecure", Kind::Gauge, "1 for each part that the configuration permits without protection.", false, |out, s| {
        out.with(format_args!("part=\"debug_faults\""), u8::from(s.debug_faults));
        for part in &s.allow_insecure {
            out.with(format_args!("part=\"{part}\""), 1);
        }
    }),
    ("tls_certificate_expiry_timestamp_seconds", Kind::Gauge, "End of validity of the local certificate in Unix seconds.", false, |out, s| {
        let tls = s.tls.lock().unwrap();
        if let Some(expiry) = tls.client_expiry {
            out.with("use=\"client\"", expiry);
        }
        if let Some(expiry) = tls.expiry {
            out.with("use=\"peer\"", expiry);
        }
    }),
    ("tls_reload_pending", Kind::Gauge, "1 while a TLS change waits or a peer check fails.", false, |out, s| {
        let tls = s.tls.lock().unwrap();
        out.one(u8::from(tls.pending || tls.client_pending));
    }),
    ("tls_reload_failures_total", Kind::Counter, "TLS reload attempts that did not finish.", false, |out, s| {
        out.one(s.tls.lock().unwrap().failures);
    }),
    ("peer_handshakes_failed_total", Kind::Counter, "Peer handshakes that ended before the peer was identified.", false, |out, s| {
        let failed = &s.handshake_failures;
        for (reason, count) in [("limit", &failed.limit), ("timeout", &failed.timeout), ("protocol", &failed.protocol), ("tls", &failed.tls)] {
            out.with(format_args!("reason=\"{reason}\""), count.get());
        }
    }),
    ("peer_refused_total", Kind::Counter, "Refusals of an identified peer, including suppressed warnings.", false, |out, _| {
        for (peer, traffic) in out.traffic {
            for (reason, count) in crate::transport::REFUSED.into_iter().zip(&traffic.refused) {
                out.with(format_args!("peer=\"{peer}\",reason=\"{reason}\""), count.get());
            }
        }
    }),
    ("quorum", Kind::Gauge, "1 while this node has the lease of a majority of each open ring, 0 while it refuses clients without it, absent when it has no vote.", true, |out, _| {
        out.any(out.voters.lease.map(|lease| u8::from(lease.held)));
    }),
    ("quorum_margin", Kind::Gauge, "Votes for the lease above those that a decision needs, in the open ring with the fewest to spare, absent when this node has no vote.", true, |out, _| {
        out.any(out.voters.lease.map(|lease| lease.margin));
    }),
    ("quorum_missing", Kind::Gauge, "Voters that do not count for the lease, in the open ring that misses the most, absent when this node has no vote.", true, |out, _| {
        out.any(out.voters.lease.map(|lease| lease.missing));
    }),
    ("cluster_nodes", Kind::Gauge, "Voting members of the newest table.", true, |out, _| out.one(out.voters.nodes)),
    ("quorum_size", Kind::Gauge, "Votes that a decision needs.", true, |out, _| out.one(out.voters.majority())),
    ("quorum_heard", Kind::Gauge, "Voting members heard inside the lease, this node included.", true, |out, _| {
        out.one(out.voters.heard);
    }),
    ("quorum_votes", Kind::Gauge, "Voting members that count for the lease, by what their last heartbeat says of their votes, absent when this node has no vote.", true, |out, _| {
        out.any(out.voters.votes);
    }),
    ("view_nodes", Kind::Gauge, "Nodes in the local view.", true, |out, s| out.one(s.view(&out.look, &out.peers).len())),
    ("view_changes_total", Kind::Counter, "Changes of the local view.", true, |out, s| out.one(s.view_changes.get())),
    ("revocations_total", Kind::Counter, "Ranges for which this node began phase one.", true, |out, s| out.one(s.revocations.get())),
    ("waits_for_seconds_total", Kind::Counter, "Time in which an entry waited for a lower open slot of this owner.", true, |out, s| {
        for (owner, us) in s.order.waited() {
            out.with(format_args!("peer=\"{owner}\""), us as f64 / 1e6);
        }
    }),
    ("give_way", Kind::Gauge, "1 on a node that claims its slots ahead, 0 on another one.", true, |out, s| {
        out.one(u8::from(s.order.ahead().is_some()));
    }),
    ("ahead_size_slots", Kind::Gauge, "How far the last claim went above the highest entry, absent without give_way.", true, |out, s| {
        out.any(s.order.ahead().map(|a| a.size));
    }),
    ("ahead_tokens_slots", Kind::Gauge, "Slots that own writes can pass now, absent without give_way.", true, |out, s| {
        out.any(s.order.ahead().map(|a| a.tokens));
    }),
    ("ahead_claimed_slots_total", Kind::Counter, "Slots claimed above the highest entry, absent without give_way.", true, |out, s| {
        out.any(s.order.ahead().map(|a| a.claimed));
    }),
    ("ahead_passed_slots_total", Kind::Counter, "Slots that own writes passed, absent without give_way.", true, |out, s| {
        out.any(s.order.ahead().map(|a| a.passed));
    }),
    ("ahead_credit_slots_total", Kind::Counter, "Slots that the writes of the others paid for, absent without give_way.", true, |out, s| {
        out.any(s.order.ahead().map(|a| a.credit));
    }),
    ("ahead_short_total", Kind::Counter, "Heartbeat rounds in which the budget or the limit made the claim shorter than the writes of the others ask for, absent without give_way.", true, |out, s| {
        out.any(s.order.ahead().map(|a| a.short));
    }),
    ("cursor_slot", Kind::Gauge, "First undecided slot.", true, |out, _| out.one(out.look.turn.cursor)),
    ("cursor_lag_slots", Kind::Gauge, "Slots by which the furthest voter of the view was ahead of this node in its last heartbeat.", true, |out, _| out.one(out.look.turn.lag)),
    ("applied_slot", Kind::Gauge, "Highest applied slot, -1 for none.", true, |out, _| {
        out.one(out.look.turn.applied.map_or(-1, |slot| slot as i64));
    }),
    ("apply_queue_slots", Kind::Gauge, "Slots that are delivered and not applied.", true, |out, _| {
        out.one(out.look.turn.queue());
    }),
    ("apply_oldest_seconds", Kind::Gauge, "Age of the oldest slot that is delivered and not applied, 0 for none.", true, |out, _| {
        out.one(out.look.apply_oldest().unwrap_or_default().as_secs_f64());
    }),
    ("apply_batch_seconds", Kind::Histogram, "Send of a batch to its verified marker.", false, |out, s| {
        out.histogram(&s.apply);
    }),
    ("apply_entries_total", Kind::Counter, "Entries applied.", false, |out, s| {
        for (kind, count) in ["cmd", "txn", "barrier", "reap"].into_iter().zip(&s.entries) {
            out.with(format_args!("kind=\"{kind}\""), count.get());
        }
    }),
    ("backend_up", Kind::Gauge, "1 while the backend is online for this node.", true, |out, _| {
        out.one(u8::from(out.look.turn.backend_online));
    }),
    ("acl_log_entries", Kind::Gauge, "Entries in the backend ACL command list.", false, |out, s| out.any(s.acl_log_entries.get())),
    ("backend_recoveries_total", Kind::Counter, "Recoveries of the backend begun.", false, |out, s| {
        out.one(s.recoveries.get());
    }),
    ("backend_rebuilds_total", Kind::Counter, "Flushes of the backend done.", false, |out, s| out.one(s.rebuilds.get())),
    ("snapshot_hold_seconds", Kind::Histogram, "Time for which a take of a base file held up the batches.", false, |out, s| {
        out.histogram(&s.takes.hold);
    }),
    ("snapshots_total", Kind::Counter, "Takes of a base file that have ended.", false, |out, s| {
        for (result, count) in ["kept", "failed", "given_up"].into_iter().zip(&s.takes.ended) {
            out.with(format_args!("result=\"{result}\""), count.get());
        }
    }),
    ("snapshots_late_total", Kind::Counter, "Takes that ran longer than their size explains, each counted while it runs.", false, |out, s| {
        out.one(s.takes.late.get());
    }),
    ("last_snapshot_timestamp_seconds", Kind::Gauge, "End of the last take of this process that left a base file, in unix time, absent before it.", false, |out, s| {
        let since = |last: LastTake| last.at.duration_since(UNIX_EPOCH).unwrap_or_default();
        out.any(s.takes.last().map(|last| since(last).as_secs_f64()));
    }),
    ("last_snapshot_duration_seconds", Kind::Gauge, "Length of that take, from the request to the name of the file.", false, |out, s| {
        out.any(s.takes.last().map(|last| last.took.as_secs_f64()));
    }),
    ("last_snapshot_bytes", Kind::Gauge, "Size of that base file.", false, |out, s| out.any(s.takes.last().map(|last| last.bytes))),
    ("base_log_slots", Kind::Gauge, "Slots above the newest kept base file.", true, |out, _| out.any(out.bases.slots)),
    ("base_log_bytes", Kind::Gauge, "WAL bytes above the newest kept base file.", true, |out, _| out.any(out.bases.bytes)),
    ("base_log_slots_threshold", Kind::Gauge, "Slots that make a take due.", true, |out, _| out.one(out.bases.threshold)),
    ("base_log_bytes_threshold", Kind::Gauge, "WAL bytes that make a take due.", true, |out, _| out.one(out.bases.byte_threshold)),
    ("base_log_slots_peak", Kind::Gauge, "Expected peak in slots before the next take ends. Absent until measured.", true, |out, _| out.any(out.bases.peak)),
    ("feed_proven", Kind::Gauge, "1 after a load has proved the current feed settings.", true, |out, _| out.one(u8::from(out.bases.known.feed_proven))),
    ("base_tight_total", Kind::Counter, "Takes that needed the space of the older file.", true, |out, _| out.one(out.bases.known.tight)),
    ("base_set_aside_total", Kind::Counter, "Local base files taken out of use.", true, |out, _| out.one(out.bases.known.set_aside)),
    ("base_dir_free_files", Kind::Gauge, "Free space in expected sizes of the next base file. Absent until known.", true, |out, _| out.any(out.bases.free_files)),
    ("apply_needed_from", Kind::Gauge, "First slot that needed the deadline rule. Absent without one or while offline.", false, |out, s| {
        if out.look.turn.backend_online { out.any(s.needed_from.get()); }
    }),
    ("apply_audit_findings_total", Kind::Counter, "Reaps that would have been omitted but deleted a key.", false, |out, s| out.one(s.reap_stats.counts().findings)),
    ("apply_reaps_total", Kind::Counter, "Reaps of the applier that ran, for audit too, and those that it left out.", false, |out, s| {
        let counts = s.reap_stats.counts();
        out.with("result=\"run\"", counts.run + counts.audited);
        out.with("result=\"left_out\"", counts.left_out);
    }),
    ("apply_windows_total", Kind::Counter, "Windows whose first reaps the rules leave out, or by the first rule that keeps them. None in the mode always.", false, |out, s| {
        let counts = s.reap_stats.counts();
        for (first, count) in [
            ("left_out", counts.windows_left_out),
            ("command", counts.windows_command),
            ("not_asked", counts.windows_not_asked),
            ("due", counts.windows_due),
        ] {
            out.with(format_args!("first=\"{first}\""), count);
        }
    }),
    ("apply_look_errors_total", Kind::Counter, "Looks for due keys that the backend answered with an error.", false, |out, s| {
        out.one(s.reap_stats.counts().look_errors);
    }),
    ("base_takes_failed_in_row", Kind::Gauge, "Takes of a base file that failed since the last one that left one.", false, |out, _| {
        out.one(out.bases.known.failed);
    }),
    ("base_fetch", Kind::Gauge, "1 for the step of the fetch of a base file, and the peer. Absent when none is under way.", false, |out, s| {
        if let Some((step, peer)) = s.fetches.under_way() {
            out.with(format_args!("peer=\"{peer}\",step=\"{step}\""), 1);
        }
    }),
    ("base_fetch_bytes", Kind::Gauge, "Bytes of the last base file of a peer that are here.", false, |out, s| {
        out.one(s.fetches.progress.bytes.load(Relaxed));
    }),
    ("base_fetched_total", Kind::Counter, "Base files of peers that this node fetched, checked and put among its own or began with, by the reason.", false, |out, s| {
        for (reason, count) in s.fetches.by_reason() {
            out.with(format_args!("reason=\"{reason}\""), count);
        }
    }),
    ("base_fetch_refused_total", Kind::Counter, "Base files of peers refused.", false, |out, s| out.one(s.fetches.refused.get())),
    ("writes_unknown_total", Kind::Counter, "Own writes that a base file of a peer passed before their decision was known here.", false, |out, s| {
        out.one(s.writes_unknown.get());
    }),
    ("last_backup_timestamp_seconds", Kind::Gauge, "End of the last backup of this process, in unix time, absent before it.", false, |out, s| {
        let since = |last: LastBackup| last.at.duration_since(UNIX_EPOCH).unwrap_or_default();
        out.any(s.takes.last_backup().map(|last| since(last).as_secs_f64()));
    }),
    ("last_backup_success", Kind::Gauge, "1 if that backup got its file, 0 if it failed.", false, |out, s| {
        out.any(s.takes.last_backup().map(|last| u8::from(last.file.is_some())));
    }),
    ("last_backup_slot", Kind::Gauge, "Slot of that backup, absent if it failed.", false, |out, s| {
        out.any(s.takes.last_backup().and_then(|last| last.file).map(|file| file.0));
    }),
    ("last_backup_bytes", Kind::Gauge, "Size of that backup, absent if it failed.", false, |out, s| {
        out.any(s.takes.last_backup().and_then(|last| last.file).map(|file| file.1));
    }),
    ("rebuild_progress_age_seconds", Kind::Gauge, "Time since the last progress of a flush or a replay, absent when none runs.", false, |out, s| {
        out.any(s.rebuild_progress_age(&out.look).map(|age| age.as_secs_f64()));
    }),
    ("backend_batch_fallback", Kind::Gauge, "1 while the node applies single entries after a batch failed.", true, |out, s| {
        out.one(u8::from(s.batch_fallback.load(Relaxed)));
    }),
    ("log_time_seconds", Kind::Gauge, "Time of the log at the applied slot, in unix time, absent before the first entry.", true, |out, _| {
        let ms = out.look.turn.t_eff;
        out.any((ms != 0).then(|| ms as f64 / 1000.0));
    }),
    ("peer_link_up", Kind::Gauge, "1 while a link to the peer is open.", true, |out, _| {
        out.each_peer(|shown| Some(u8::from(shown.said.link_up)));
    }),
    ("peer_last_contact_seconds", Kind::Gauge, "Age of the last frame of the peer, absent before the first one and after its planned stop.", true, |out, _| {
        out.each_peer(|shown| shown.contact.map(|age| age.as_secs_f64()));
    }),
    ("peer_clock_offset_seconds", Kind::Gauge, "Estimated peer wall clock minus the local wall clock, absent before the first sample.", false, |out, s| {
        let wall = i128::from(s.wall.read());
        let now = s.now() / 1000;
        out.each_peer(|shown| shown.peer.clock_sample().map(|sample| (sample.at(now) - wall) as f64 / 1000.0));
    }),
    ("peer_applied_slot", Kind::Gauge, "Applied slot as the peer reported it on its present link.", true, |out, _| {
        out.each_peer(|shown| shown.peer.applied.get());
    }),
    ("peer_queue_bytes", Kind::Gauge, "Outbound budget in use on the peer link.", true, |out, _| {
        out.each_peer(|shown| Some(shown.peer.queued.get()));
    }),
    ("peer_sent_bytes_total", Kind::Counter, "Bytes of complete peer frames written, including the length prefix.", false, |out, _| {
        for (peer, traffic) in out.traffic {
            out.with(format_args!("peer=\"{peer}\""), traffic.sent.get());
        }
    }),
    ("peer_received_bytes_total", Kind::Counter, "Bytes of complete peer frames read, including the length prefix.", false, |out, _| {
        for (peer, traffic) in out.traffic {
            out.with(format_args!("peer=\"{peer}\""), traffic.received.get());
        }
    }),
    ("wal_bytes", Kind::Gauge, "Bytes of the WAL segments on the disk.", true, |out, s| out.one(s.wal_bytes.load(Relaxed))),
    ("wal_syncs_total", Kind::Counter, "Syncs of the WAL.", true, |out, s| out.one(s.wal_syncs.get())),
    ("wal_free_bytes", Kind::Gauge, "Available space on the WAL volume. Absent without a recent sample.", false, |out, s| {
        out.any(s.wal_space(s.now()));
    }),
    ("wal_written_bytes_total", Kind::Counter, "Bytes written to WAL segments, with frame headers.", true, |out, s| out.one(s.wal_written.get())),
    ("wal_sync_seconds", Kind::Histogram, "Time of one finished WAL segment sync.", true, |out, s| {
        if let Some(histogram) = s.wal_sync.get() {
            out.histogram(histogram);
        }
    }),
    ("arbiter_retained_bytes", Kind::Gauge, "Bytes of the slots that this arbiter keeps in memory, absent before the first count.", true, |out, s| {
        out.any(s.arbiter.as_ref().and_then(|log| log.retained.get()));
    }),
    ("arbiter_limit_bytes", Kind::Gauge, "Most bytes that this arbiter keeps before it holds the writes back.", true, |out, s| {
        out.any(s.arbiter.as_ref().map(|log| log.limit));
    }),
    ("arbiter_hold", Kind::Gauge, "1 while this arbiter holds the writes back because its log is full.", true, |out, s| {
        out.any(s.arbiter.as_ref().map(|log| u8::from(log.hold.load(Relaxed))));
    }),
    ("arbiter_behind_base", Kind::Gauge, "1 while this arbiter needs slots that the others have cut off.", true, |out, s| {
        let behind = s.behind_base(&out.look).is_some();
        out.any(s.arbiter.as_ref().map(|_| u8::from(behind)));
    }),
    ("arbiter_behind_base_seconds", Kind::Gauge, "How long this arbiter has needed slots that the others have cut off, absent when it needs none.", true, |out, s| {
        out.any(s.behind_base(&out.look).map(|age| age.as_secs_f64()));
    }),
    ("write_hold", Kind::Gauge, "1 while this node takes no new write because the log of the arbiter is full.", true, |out, s| {
        out.one(u8::from(s.brake.held(&out.look).is_some()));
    }),
    ("write_hold_seconds", Kind::Gauge, "How long this node has taken no new write for that, absent when it does.", true, |out, s| {
        out.any(s.brake.held(&out.look).map(|age| age.as_secs_f64()));
    }),
    ("write_hold_refused_total", Kind::Counter, "Commands of clients refused for that.", false, |out, s| {
        out.one(s.brake.refused.get());
    }),
    ("quorum_arbiter_lag_slots", Kind::Gauge, "Slots of the log of this node that the arbiter does not have yet, absent without an arbiter that is heard.", true, |out, s| {
        out.any(s.brake.lag.get());
    }),
    ("quorum_arbiter_lag_epochs", Kind::Gauge, "Changes of the members in effect here that the arbiter does not have yet, absent without an arbiter that is heard.", true, |out, s| {
        out.any(s.brake.lag_epochs.get());
    }),
    ("quorum_apart", Kind::Gauge, "Voters with data that this node does not hear and another voter does.", true, |out, s| {
        out.one(s.brake.apart.lock().unwrap().len() as u64);
    }),
    ("quorum_apart_seconds", Kind::Gauge, "How long there has been one, absent when there is none.", true, |out, s| {
        out.any(s.brake.apart_for(&out.look).map(|age| age.as_secs_f64()));
    }),
    ("proposed_total", Kind::Counter, "Own entries proposed.", true, |out, s| out.one(s.proposed.get())),
    ("chosen_total", Kind::Counter, "Own entries chosen.", true, |out, s| out.one(s.chosen.get())),
    ("commit_seconds", Kind::Histogram, "Own entries, proposed to chosen.", false, |out, s| out.histogram(&s.commit)),
    ("reaped_keys_total", Kind::Counter, "Expired keys that this node reaped.", true, |out, s| out.one(s.reaped.get())),
    ("reap_failed_passes", Kind::Gauge, "Failed passes of the reaper in a row.", true, |out, s| {
        out.one(s.reap_failed_passes.load(Relaxed));
    }),
    ("clock_refused_writes_total", Kind::Counter, "Writes refused because of the local clock.", false, |out, s| {
        out.with(format_args!("side=\"behind\""), s.clock_behind.get());
        out.with(format_args!("side=\"ahead\""), s.clock_ahead.get());
    }),
    ("access_recoveries_total", Kind::Counter, "ACL writes that this node ordered for recover-access.", false, |out, s| {
        out.one(s.access_recoveries.get());
    }),
    ("clients", Kind::Gauge, "Open client connections.", false, |out, s| out.one(s.drain.clients.load(Relaxed))),
    ("clients_max", Kind::Gauge, "Maximum number of client connections.", false, |out, s| out.one(s.max_clients)),
    ("clients_refused_total", Kind::Counter, "Client connections refused before serving.", false, |out, s| {
        out.with("reason=\"limit\"", s.client_limit.get());
        out.with("reason=\"handshake\"", s.acl.get().map_or(0, |acl| acl.metrics.handshake_failures.get()));
    }),
    ("auth_failures_total", Kind::Counter, "Explicit sign-ins refused.", false, |out, s| {
        out.one(s.acl.get().map_or(0, |acl| acl.metrics.auth_failures.get()));
    }),
    ("subscribers", Kind::Gauge, "Clients with open pinned output, sampled each second.", false, |out, s| {
        out.one(s.subscriber_count.get());
    }),
    ("subscriber_bytes", Kind::Gauge, "Memory charged for subscriber output, sampled each second.", false, |out, s| {
        out.one(s.subscriber_bytes.get());
    }),
    ("subscribers_closed_total", Kind::Counter, "Subscriber outputs forcibly closed.", false, |out, s| {
        if let Some(acl) = s.acl.get() {
            for (reason, counter) in ["slow", "memory", "revoked", "recovery"].into_iter().zip(acl.subscribers.closed.iter()) {
                out.with(format_args!("reason=\"{reason}\""), counter.get());
            }
        }
    }),
    ("requests_total", Kind::Counter, "Client requests answered, before reply suppression.", false, |out, s| {
        if let Some(acl) = s.acl.get() {
            for (route, counts) in ["read", "write", "local"].into_iter().zip(&acl.metrics.requests) {
                for (result, count) in ["ok", "error", "loading", "fenced", "denied", "unknown"].into_iter().zip(counts) {
                    out.with(format_args!("route=\"{route}\",result=\"{result}\""), count.get());
                }
            }
        }
    }),
    ("member_changes_refused_total", Kind::Counter, "RING ADD, PROMOTE, REMOVE and ADDR that changed nothing.", false, |out, s| {
        if let Some(acl) = s.acl.get() {
            for (reason, count) in CHANGE_REFUSED.into_iter().zip(&acl.metrics.changes_refused) {
                out.with(format_args!("reason=\"{reason}\""), count.get());
            }
        }
    }),
    ("write_seconds", Kind::Histogram, "Time from actor admission to a reply for an ordered client write.", false, |out, s| {
        for (mode, histogram) in [Mode::Async, Mode::Quorum, Mode::Full].into_iter().zip(&s.writes) {
            out.labeled_histogram(&format!("mode=\"{}\"", mode.as_str()), histogram);
        }
    }),
];

/// writes the samples of one metric. all of a scrape have the same look, and the same peers
pub(crate) struct Samples<'a> {
    text: String,
    name: &'static str,
    look: Look,
    bases: crate::status::BaseStats,
    peers: Vec<Shown<'a>>,
    traffic: &'a BTreeMap<NodeId, Arc<crate::transport::PeerTraffic>>,
    voters: Voters,
}

impl Samples<'_> {
    fn one(&mut self, value: impl Display) {
        self.line("", "", value);
    }

    fn any(&mut self, value: Option<impl Display>) {
        if let Some(value) = value {
            self.one(value);
        }
    }

    fn with(&mut self, labels: impl Display, value: impl Display) {
        self.line("", labels, value);
    }

    /// a sample of each peer that has a value
    fn each_peer<T: Display>(&mut self, value: impl Fn(&Shown<'_>) -> Option<T>) {
        let peers = std::mem::take(&mut self.peers);
        for shown in &peers {
            if let Some(value) = value(shown) {
                self.with(format_args!("peer=\"{}\"", shown.peer.id), value);
            }
        }
        self.peers = peers;
    }

    /// the buckets are read one after the other, so the count is their sum and not a value of its own
    fn histogram(&mut self, histogram: &Histogram) {
        self.labeled_histogram("", histogram);
    }

    fn labeled_histogram(&mut self, labels: &str, histogram: &Histogram) {
        let buckets = if labels.is_empty() {
            String::new()
        } else {
            format!("{labels},")
        };
        let mut count = 0;
        for (at, held) in histogram.counts.iter().enumerate() {
            count += held.load(Relaxed);
            match BUCKETS.get(at) {
                Some(&bound) => {
                    let bound = bound as f64 / 1e6;
                    self.line("_bucket", format_args!("{buckets}le=\"{bound}\""), count);
                }
                None => self.line("_bucket", format_args!("{buckets}le=\"+Inf\""), count),
            }
        }
        self.line("_sum", labels, histogram.sum_us.load(Relaxed) as f64 / 1e6);
        self.line("_count", labels, count);
    }

    fn line(&mut self, suffix: &str, labels: impl Display, value: impl Display) {
        let labels = labels.to_string();
        let (open, close) = if labels.is_empty() {
            ("", "")
        } else {
            ("{", "}")
        };
        let name = self.name;
        writeln!(
            self.text,
            "valkeyraft_{name}{suffix}{open}{labels}{close} {value}"
        )
        .expect("write into a String");
    }
}

/// the begins of the names of what an arbiter has not: a backend, clients, own writes and base files
const OF_A_MEMBER: &[&str] = &[
    "access_",
    "acl_",
    "ahead_",
    "appl",
    "auth_",
    "backend_",
    "base_",
    "chosen_",
    "client",
    "clock_refused_",
    "commit_",
    "feed_",
    "give_way",
    "last_",
    "log_time_",
    "member_changes_",
    "proposed_",
    "reap",
    "rebuild_",
    "requests_",
    "snapshot",
    "subscriber",
    "write",
];

/// whether a node of this kind has the metric. a line that says nothing would raise an alert, or hide one
fn shows(arbiter: bool, name: &str) -> bool {
    if arbiter {
        !OF_A_MEMBER.iter().any(|begin| name.starts_with(begin))
    } else {
        !name.starts_with("arbiter_")
    }
}

pub(crate) fn text(status: &Status) -> String {
    let (look, peers) = status.members();
    // Counters survive a change of route. Show only the peers of this turn, as for the gauges.
    let mut traffic = status.handshake_failures.counters();
    traffic.retain(|id, _| peers.binary_search_by_key(id, |p| p.peer.id).is_ok());
    let mut out = Samples {
        traffic: &traffic,
        text: String::with_capacity(16 * 1024),
        name: "",
        voters: status.voters(&look, &peers),
        bases: status
            .bases
            .stats(look.turn.cursor, status.wal_written.get(), status.now()),
        look,
        peers,
    };
    let arbiter = status.arbiter.is_some();
    for &(name, kind, help, of_the_actor, write) in METRICS {
        if !shows(arbiter, name) {
            continue;
        }
        out.name = name;
        let kind = kind.word();
        writeln!(
            out.text,
            "# HELP valkeyraft_{name} {help}\n# TYPE valkeyraft_{name} {kind}"
        )
        .expect("write into a String");
        if !(of_the_actor && out.look.starting()) {
            write(&mut out, status);
        }
    }
    out.text
}

fn resident_memory() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib * 1024)
}

#[cfg(test)]
mod tests;
