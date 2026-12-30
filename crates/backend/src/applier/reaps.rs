//! which reaps of a native window the applier leaves out (docs/decisions.md A9a). `plan` decides from the
//! entries and `Planned::decide` from the look. the encoder does what they say.

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use valkeyraft_cmd::{DeadlineEffect, deadline_effect};
use valkeyraft_proto::{Entry, Slot};
use valkeyraft_resp::{parse_int, split_array};

use super::{Applier, INFRA_ERRORS};
use crate::{
    Error, Result,
    conn::{describe, error_code},
};

/// for one entry the look costs as much as its first reap
const LOOK_MIN_ENTRIES: usize = 2;
/// bounds the time of the looks of a window
const LOOK_KEYS: usize = 4096;
/// the name of a first reap in the line about a finding
pub(super) const FIRST: &str = "first";
/// log lines about findings in any minute, whatever their number
const MAX_LINES: usize = 10;
const MINUTE: Duration = Duration::from_secs(60);

/// what happens to a reap that provably deletes nothing. the data are the same in each mode while the
/// list of deadline effects is right (decisions A9b)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReapMode {
    /// it runs as all others
    #[default]
    Always,
    /// it is left out
    Needed,
    /// it runs and says what it deleted
    Audit,
}

impl ReapMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::Needed => "needed",
            Self::Audit => "audit",
        }
    }
}

impl FromStr for ReapMode {
    type Err = String;

    fn from_str(text: &str) -> std::result::Result<Self, String> {
        match text {
            "always" => Ok(Self::Always),
            "needed" => Ok(Self::Needed),
            "audit" => Ok(Self::Audit),
            _ => Err(format!("{text:?} is not always, needed or audit")),
        }
    }
}

/// what the encoder does with one reap
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reap {
    Run,
    LeaveOut,
    /// REPORT_LUA in its place, with the same keys and instant
    Audit,
}

/// the reaps of one entry
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ReapPlan {
    /// the same for each entry of the window that runs (rule R3)
    pub(super) first: Reap,
    /// one for each of `Entry.boundaries`; one that is not here runs
    boundaries: Vec<Reap>,
    pub(super) last: Reap,
}

impl ReapPlan {
    /// each reap runs
    pub(super) const fn all() -> Self {
        Self {
            first: Reap::Run,
            boundaries: Vec::new(),
            last: Reap::Run,
        }
    }

    /// the reap of `Entry.boundaries[n]`
    pub(super) fn boundary(&self, n: usize) -> Reap {
        self.boundaries.get(n).copied().unwrap_or(Reap::Run)
    }
}

/// an entry above the marker in its window
pub(super) struct Ready<'a> {
    pub(super) slot: Slot,
    pub(super) entry: &'a Entry,
    pub(super) t_eff: u64,
    /// a Cmd or a Txn that was not aborted or rejected: only these have the reaps of a plan
    pub(super) runs: bool,
}

/// the plans of a window as its entries give them, and the look that its first reaps wait for
pub(super) struct Planned<'a> {
    window: &'a [Option<Ready<'a>>],
    /// one for each item; one without an entry is `ReapPlan::all`. each first reap is `Run` still
    plans: Vec<ReapPlan>,
    /// what becomes of a reap that deletes nothing
    spared: Reap,
    first: First,
    /// the keys to ask for by database, in the order of the slots, each once. empty without a look
    pub(super) look: BTreeMap<u8, Vec<Bytes>>,
    /// the t_eff of the last entry, of whatever kind: no reap of the window looks at a later instant
    pub(super) end: u64,
}

/// what the entries say about the first reaps
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum First {
    /// they run in `always`, and no rule was asked
    Always,
    /// they run: a command can make a key due by the end of the window
    Command,
    /// they run: a look is not worth it, or would ask for too many keys
    NotAsked,
    /// the look decides
    Look,
}

/// rule R1 for each entry of a window, and the points 1 and 2 of rule R3.
/// R1: after the first reap no declared key has a deadline at or before t_eff, and ts_ms is not later,
/// so a boundary or last reap finds something only when a command in front of it can make a key due at
/// its instant.
/// R3: when no declared key is due by the end of the window at its start, and no command makes one due
/// by then, no first reap finds anything
pub(super) fn plan<'a>(
    mode: ReapMode,
    effect: impl Fn(&[Bytes]) -> DeadlineEffect,
    window: &'a [Option<Ready<'a>>],
) -> Planned<'a> {
    let end = window.iter().flatten().last().map_or(0, |last| last.t_eff);
    let mut planned = Planned {
        window,
        plans: vec![ReapPlan::all(); window.len()],
        spared: Reap::Run,
        first: First::Always,
        look: BTreeMap::new(),
        end,
    };
    let spared = match mode {
        ReapMode::Always => return planned,
        ReapMode::Needed => Reap::LeaveOut,
        ReapMode::Audit => Reap::Audit,
    };
    let sparing = |proved| if proved { spared } else { Reap::Run };
    let mut harmless_window = true;
    for (ready, plan) in window.iter().zip(&mut planned.plans) {
        let Some(ready) = ready.as_ref().filter(|ready| ready.runs) else {
            continue;
        };
        let entry = ready.entry;
        let effects: Vec<_> = if entry.touches.is_empty() {
            entry.cmds.iter().map(|argv| effect(argv)).collect()
        } else {
            // it writes outside its declared keys, so the list is not asked (D9)
            vec![DeadlineEffect::Unknown; entry.cmds.len()]
        };
        // the commands in front of the first one that can make a declared key due at an instant
        let harmless = |at| {
            effects
                .iter()
                .take_while(|e| makes_none_due(**e, at))
                .count()
        };
        let before = harmless(entry.ts_ms);
        plan.boundaries = entry
            .boundaries
            .iter()
            .map(|boundary| sparing(boundary.at as usize <= before))
            .collect();
        plan.last = sparing(harmless(ready.t_eff) == effects.len());
        harmless_window &= harmless(end) == effects.len();
    }
    planned.spared = spared;
    planned.first = if !harmless_window {
        First::Command
    } else if let Some(look) = look(window) {
        planned.look = look;
        First::Look
    } else {
        First::NotAsked
    };
    planned
}

/// the keys of the first reaps, unless point 2 of rule R3 fails
fn look(window: &[Option<Ready<'_>>]) -> Option<BTreeMap<u8, Vec<Bytes>>> {
    let reaped: Vec<_> = window
        .iter()
        .flatten()
        .filter(|ready| ready.runs && !ready.entry.keys.is_empty())
        .collect();
    if reaped.len() < LOOK_MIN_ENTRIES {
        return None;
    }
    let mut look = BTreeMap::<_, Vec<_>>::new();
    let mut asked = HashSet::new();
    for entry in reaped.iter().map(|ready| ready.entry) {
        for key in &entry.keys {
            if asked.insert((entry.db, key)) {
                if asked.len() > LOOK_KEYS {
                    return None;
                }
                look.entry(entry.db).or_default().push(key.clone());
            }
        }
    }
    Some(look)
}

impl Planned<'_> {
    /// point 3 of rule R3, from one reply for each database of the look: the first reaps go together or
    /// not at all. `read` is how reading exchange 1 ended, and `replies` are those of the looks that it
    /// reached. an error says that the connection or the backend cannot be trusted; the counts hold
    /// with it too
    pub(super) fn decide(
        mut self,
        replies: &[Bytes],
        read: Result<()>,
    ) -> (Result<Vec<ReapPlan>>, ReapCounts) {
        let mut counts = ReapCounts {
            look_keys: self.look.values().map(|keys| keys.len() as u64).sum(),
            ..ReapCounts::default()
        };
        let mut failed = read.err();
        let mut without_due = 0;
        for (keys, reply) in self.look.values().zip(replies) {
            match due_keys(reply, keys.len()) {
                Ok(Some(0)) => without_due += 1,
                Ok(Some(_)) => {}
                Ok(None) => counts.look_errors += 1,
                Err(error) => failed = failed.or(Some(error)),
            }
        }
        if let Some(error) = failed {
            return (Err(error), counts);
        }
        match self.first {
            First::Always => {}
            First::Command => counts.windows_command = 1,
            First::NotAsked => counts.windows_not_asked = 1,
            First::Look => {
                if without_due == self.look.len() {
                    counts.windows_left_out = 1;
                    for (ready, plan) in self.window.iter().zip(&mut self.plans) {
                        if ready.as_ref().is_some_and(|ready| ready.runs) {
                            plan.first = self.spared;
                        }
                    }
                } else if counts.look_errors > 0 {
                    counts.windows_not_asked = 1;
                } else {
                    counts.windows_due = 1;
                }
            }
        }
        (Ok(self.plans), counts)
    }
}

/// how many of the keys that a look asked for are due, None when the backend refused the look. the due
/// keys are named by their indexes among those asked, each greater than the one in front of it
fn due_keys(reply: &[u8], asked: usize) -> Result<Option<usize>> {
    match error_code(reply) {
        Some(code) if INFRA_ERRORS.contains(&code) => {}
        Some(_) => return Ok(None),
        None => {
            let mut last = 0;
            let next_index = |i: &&[u8]| {
                parse_int(i)
                    .is_some_and(|i| i > std::mem::replace(&mut last, i) && i <= asked as i64)
            };
            if let Ok(due) = split_array(reply)
                && due.iter().all(next_index)
            {
                return Ok(Some(due.len()));
            }
        }
    }
    Err(Error::Backend(format!(
        "a look replied {}",
        describe(reply)
    )))
}

fn makes_none_due(effect: DeadlineEffect, at: u64) -> bool {
    match effect {
        DeadlineEffect::None => true,
        DeadlineEffect::Sets(deadline) => is_after(deadline, at),
        DeadlineEffect::Unknown => false,
    }
}

/// a deadline is signed and an instant is not: a negative one is in the past, as 0 is. both are compared
/// in binary64, as the script does; rounding never reverses two integers, so rule R1 holds in this order
fn is_after(deadline: i64, at: u64) -> bool {
    deadline as f64 > at as f64
}

/// reaps of committed entries in native windows, since the counters were made, each in one of the first
/// three; and the windows whose first exchange was answered, each in one of the `windows_` by the first
/// point of rule R3 that failed. `always` asks no rule and counts no window. a window that retries in
/// exchange 1 counts only its look_keys and look_errors: no window by its first failed point and no reap
/// left out
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReapCounts {
    pub run: u64,
    pub left_out: u64,
    /// sent as an audit
    pub audited: u64,
    /// first reaps among the last two
    pub first: u64,
    /// audits that deleted a key, which the list of deadline effects says they cannot
    pub findings: u64,
    pub windows_left_out: u64,
    pub windows_command: u64,
    /// also those whose look was refused
    pub windows_not_asked: u64,
    pub windows_due: u64,
    pub look_keys: u64,
    /// looks that the backend refused
    pub look_errors: u64,
}

/// the node keeps the counts and the limit on log lines across opens. readers never block the writer
#[derive(Default)]
pub struct ReapStats {
    run: AtomicU64,
    left_out: AtomicU64,
    audited: AtomicU64,
    first: AtomicU64,
    findings: AtomicU64,
    windows_left_out: AtomicU64,
    windows_command: AtomicU64,
    windows_not_asked: AtomicU64,
    windows_due: AtomicU64,
    look_keys: AtomicU64,
    look_errors: AtomicU64,
    lines: Mutex<Lines>,
}

impl ReapStats {
    pub fn counts(&self) -> ReapCounts {
        ReapCounts {
            run: self.run.load(Relaxed),
            left_out: self.left_out.load(Relaxed),
            audited: self.audited.load(Relaxed),
            first: self.first.load(Relaxed),
            findings: self.findings.load(Relaxed),
            windows_left_out: self.windows_left_out.load(Relaxed),
            windows_command: self.windows_command.load(Relaxed),
            windows_not_asked: self.windows_not_asked.load(Relaxed),
            windows_due: self.windows_due.load(Relaxed),
            look_keys: self.look_keys.load(Relaxed),
            look_errors: self.look_errors.load(Relaxed),
        }
    }
}

/// the state of an applier about its reaps. no rule reads the counts
pub(super) struct Reaps {
    pub(super) mode: ReapMode,
    pub(super) effect: fn(&[Bytes]) -> DeadlineEffect,
    stats: Arc<ReapStats>,
}

impl Default for Reaps {
    fn default() -> Self {
        Self {
            mode: ReapMode::default(),
            effect: deadline_effect,
            stats: Arc::default(),
        }
    }
}

impl Reaps {
    /// adds what one entry or one window counted; findings come from `found` only
    pub(super) fn count(&mut self, more: ReapCounts) {
        let add = |counter: &AtomicU64, n| {
            if n != 0 {
                counter.fetch_add(n, Relaxed);
            }
        };
        add(&self.stats.run, more.run);
        add(&self.stats.left_out, more.left_out);
        add(&self.stats.audited, more.audited);
        add(&self.stats.first, more.first);
        add(&self.stats.windows_left_out, more.windows_left_out);
        add(&self.stats.windows_command, more.windows_command);
        add(&self.stats.windows_not_asked, more.windows_not_asked);
        add(&self.stats.windows_due, more.windows_due);
        add(&self.stats.look_keys, more.look_keys);
        add(&self.stats.look_errors, more.look_errors);
    }

    /// an audited reap of the last entry of `until`, which is committed, deleted a key. nothing else
    /// follows from it (decisions A9b). `until` begins with the window, whose first slot is `window`. the
    /// line has no key and no value
    pub(super) fn found(&mut self, reap: &'static str, window: Slot, until: &[Option<Ready<'_>>]) {
        let findings = self.stats.findings.fetch_add(1, Relaxed) + 1;
        if let Some(victim) = until.iter().flatten().last()
            && self.stats.lines.lock().unwrap().allow(Instant::now())
        {
            // what a boundary or last reap finds comes from its own entry
            let causes = if reap == FIRST { 0 } else { until.len() - 1 };
            tracing::error!(
                slot = victim.slot,
                db = victim.entry.db,
                reap,
                window,
                commands = commands(&until[causes..]),
                findings,
                "a reap that the rules leave out deleted a key: the list of deadline effects is wrong. \
                 the cause can be any of these commands; the command of the slot is often only the victim"
            );
        }
    }
}

/// the distinct commands of the entries that ran, each with the slot of its first use
fn commands(entries: &[Option<Ready<'_>>]) -> String {
    let mut names: Vec<(String, Slot)> = Vec::new();
    for ready in entries.iter().flatten().filter(|ready| ready.runs) {
        for name in ready.entry.cmds.iter().filter_map(|argv| argv.first()) {
            let name = String::from_utf8_lossy(name).to_ascii_uppercase();
            if !names.iter().any(|(known, _)| *known == name) {
                names.push((name, ready.slot));
            }
        }
    }
    names
        .iter()
        .map(|(name, slot)| format!("{name} at {slot}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// when the last lines were written
#[derive(Default)]
struct Lines(VecDeque<Instant>);

impl Lines {
    fn allow(&mut self, now: Instant) -> bool {
        if self.0.len() == MAX_LINES {
            if now.duration_since(self.0[0]) < MINUTE {
                return false;
            }
            self.0.pop_front();
        }
        self.0.push_back(now);
        true
    }
}

impl Applier {
    /// use the mode of this process and keep the counts of earlier connections
    pub fn configure_reaps(&mut self, mode: ReapMode, stats: Arc<ReapStats>) {
        self.reaps.mode = mode;
        self.reaps.stats = stats;
    }

    /// tests can supply another list of deadline effects
    #[doc(hidden)]
    pub fn set_reaps(&mut self, mode: ReapMode, effect: fn(&[Bytes]) -> DeadlineEffect) {
        self.reaps.mode = mode;
        self.reaps.effect = effect;
    }

    pub fn reap_counts(&self) -> ReapCounts {
        self.reaps.stats.counts()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        fmt::Write,
        sync::{Arc, Mutex},
    };

    use DeadlineEffect::{None as Nothing, Sets, Unknown};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use valkeyraft_proto::{Boundary, EntryId, EntryKind, Mode, Touch, Value};

    use super::*;
    use crate::{
        applier::{ApplyItem, LOOK_LUA, REAP_LUA, REPORT_LUA},
        conn::Conn,
    };

    /// a transaction whose every command declares the keys beside it, as an origin makes it
    fn entry(ts_ms: u64, cmds: &[(&str, &[&str])]) -> Entry {
        let bytes = |words: &[&str]| -> Vec<Bytes> {
            words
                .iter()
                .map(|w| Bytes::copy_from_slice(w.as_bytes()))
                .collect()
        };
        let mut keys: Vec<_> = cmds.iter().flat_map(|(_, keys)| bytes(keys)).collect();
        keys.sort_unstable();
        keys.dedup();
        Entry {
            id: EntryId {
                origin: 0,
                incarnation: 1,
                seq: 0,
            },
            ts_ms,
            seed: 0,
            db: 3,
            kind: EntryKind::Txn,
            mode: Mode::Quorum,
            keys,
            cmds: cmds
                .iter()
                .map(|(line, _)| bytes(&line.split(' ').collect::<Vec<_>>()))
                .collect(),
            boundaries: (0..)
                .zip(cmds)
                .skip(1)
                .map(|(at, (_, keys))| Boundary {
                    at,
                    keys: bytes(keys),
                })
                .collect(),
            watch: Vec::new(),
            touches: Vec::new(),
        }
    }

    /// what the test wrote into a command as its effect
    fn written(argv: &[Bytes]) -> DeadlineEffect {
        match argv {
            [name] if name == "none" => Nothing,
            [name, at] if name == "sets" => Sets(std::str::from_utf8(at).unwrap().parse().unwrap()),
            _ => Unknown,
        }
    }

    fn ready(entry: &Entry, t_eff: u64, runs: bool) -> Option<Ready<'_>> {
        Some(Ready {
            slot: 7,
            entry,
            t_eff,
            runs,
        })
    }

    /// the plan of an entry that is alone in its window, so without a look
    fn planned(mode: ReapMode, entry: &Entry, t_eff: u64, runs: bool) -> ReapPlan {
        let window = [None, ready(entry, t_eff, runs)];
        let planned = plan(mode, written, &window);
        let mut plans = planned.decide(&[], Ok(())).0.unwrap();
        assert_eq!(plans[0], ReapPlan::all());
        plans.pop().unwrap()
    }

    /// decisions A9a: each boundary and last reap that rule R1 leaves out, and each that it keeps. a
    /// letter for the first reap, for each boundary and for the last one: `-` is left out
    #[test]
    fn a_reap_is_left_out_when_no_command_in_front_of_it_makes_a_key_due() {
        let (ts, t_eff) = (100, 110);
        let far = i64::MAX.to_string();
        for (cmds, want) in [
            ("none", "R-"),
            ("none|none|none", "R---"),
            ("sets 111|none", "R--"),
            // due for the last reap, which looks at t_eff, and not for a boundary, which looks at ts_ms
            ("sets 110|none", "R-R"),
            ("sets 101|none", "R-R"),
            ("sets 100|none", "RRR"),
            ("sets 0|none", "RRR"),
            // a deadline in the past is no far one
            ("sets -1|none", "RRR"),
            ("sets -9223372036854775808|none", "RRR"),
            (&format!("sets {far}|none"), "R--"),
            // each command in front of the boundary counts, not only the last one
            ("sets 100|none|none", "RRRR"),
            ("none|sets 100|none|none", "R-RRR"),
            ("unknown|none|none", "RRRR"),
            ("none|none|unknown", "R--R"),
        ] {
            let cmds: Vec<(_, &[_])> = cmds.split('|').map(|c| (c, &["k"][..])).collect();
            let entry = entry(ts, &cmds);
            let letters = |plan: &ReapPlan, spared| -> String {
                std::iter::once(plan.first)
                    .chain((0..cmds.len() - 1).map(|n| plan.boundary(n)))
                    .chain([plan.last])
                    .map(|reap| match reap {
                        Reap::Run => 'R',
                        reap if reap == spared => '-',
                        _ => '?',
                    })
                    .collect()
            };
            let needed = planned(ReapMode::Needed, &entry, t_eff, true);
            assert_eq!(letters(&needed, Reap::LeaveOut), want, "{cmds:?}");
            let audit = planned(ReapMode::Audit, &entry, t_eff, true);
            assert_eq!(letters(&audit, Reap::Audit), want, "{cmds:?}");
            for mode in [ReapMode::Needed, ReapMode::Audit] {
                assert_eq!(planned(mode, &entry, t_eff, false), ReapPlan::all());
            }
            // the list is not even asked
            let window = [ready(&entry, t_eff, true), ready(&entry, t_eff, true)];
            let always = plan(ReapMode::Always, |_| panic!("asked"), &window);
            assert!(always.look.is_empty());
            let (always, counts) = always.decide(&[], Ok(()));
            let always = always.unwrap();
            assert_eq!(always, [ReapPlan::all(), ReapPlan::all()]);
            assert_eq!(counts, ReapCounts::default());
            // D9: nor for an entry that writes outside its declared keys
            let touching = Entry {
                touches: vec![Touch::Db(1)],
                ..entry.clone()
            };
            let window = [ready(&touching, t_eff, true)];
            for mode in [ReapMode::Needed, ReapMode::Audit] {
                let plans = plan(mode, |_| panic!("asked"), &window);
                let plans = plans.decide(&[], Ok(())).0.unwrap();
                assert_eq!(letters(&plans[0], Reap::Run), "R".repeat(cmds.len() + 1));
            }
        }
        assert!(!is_after(i64::MAX, u64::MAX));
        // in binary64 both are 2^63
        assert!(!is_after(i64::MAX, i64::MAX as u64 - 1));
        assert!(is_after(i64::MAX, 1 << 62));
    }

    /// decisions A9a: above 2^53 the script cannot tell each instant from the next one, so a reap that
    /// the integers would leave out stays
    #[test]
    fn a_deadline_is_compared_as_the_script_compares_it() {
        const TS: u64 = 1 << 53;
        for (deadline, want) in [(TS + 1, Reap::Run), (TS + 2, Reap::LeaveOut)] {
            let set = format!("sets {deadline}");
            let entry = entry(TS, &[(&set, &["k"]), ("none", &["k"])]);
            let plan = planned(ReapMode::Needed, &entry, TS, true);
            assert_eq!((plan.boundary(0), plan.last), (want, want), "{deadline}");
        }
    }

    /// decisions A9a: what the entries of a window say about its first reaps, points 1 and 2 of rule R3.
    /// an entry is its t_eff, its command and its keys; `!` in front of a command: it does not run, `~`: it
    /// has touches
    #[test]
    fn the_entries_say_whether_a_look_can_spare_the_first_reaps() {
        type Case<'a> = (&'a [(u64, &'a str, &'a [&'a str])], First, &'a [&'a str]);
        let cases: [Case<'_>; 15] = [
            (
                &[(100, "none", &["b", "a"]), (110, "none", &["c", "a"])],
                First::Look,
                &["a", "b", "c"],
            ),
            // a deadline at the end of the window or before it, whatever the t_eff of its entry is
            (
                &[(100, "sets 111", &["a"]), (110, "none", &["a"])],
                First::Look,
                &["a"],
            ),
            (
                &[(100, "sets 110", &["a"]), (110, "none", &["a"])],
                First::Command,
                &[],
            ),
            (
                &[(100, "sets 101", &["a"]), (110, "none", &["a"])],
                First::Command,
                &[],
            ),
            (
                &[(100, "sets -1", &["a"]), (110, "none", &["a"])],
                First::Command,
                &[],
            ),
            (
                &[(100, "none", &["a"]), (110, "sets 110", &["a"])],
                First::Command,
                &[],
            ),
            // the end is that of the last entry of any kind
            (
                &[
                    (100, "sets 115", &["a"]),
                    (110, "none", &["a"]),
                    (120, "!none", &[]),
                ],
                First::Command,
                &[],
            ),
            (
                &[(100, "unknown", &["a"]), (110, "none", &["a"])],
                First::Command,
                &[],
            ),
            (
                &[(100, "~none", &["a"]), (110, "none", &["a"])],
                First::Command,
                &[],
            ),
            // an entry without a key of its own can make a key due too
            (
                &[
                    (100, "unknown", &[]),
                    (110, "none", &["a"]),
                    (110, "none", &["b"]),
                ],
                First::Command,
                &[],
            ),
            // what does not run fails no point, and nobody asks for its keys
            (
                &[
                    (100, "none", &["a"]),
                    (105, "!unknown", &["x"]),
                    (110, "none", &["b"]),
                ],
                First::Look,
                &["a", "b"],
            ),
            (&[(100, "none", &["a"])], First::NotAsked, &[]),
            (
                &[(100, "none", &["a"]), (110, "!none", &["b"])],
                First::NotAsked,
                &[],
            ),
            (
                &[(100, "none", &["a"]), (110, "none", &[])],
                First::NotAsked,
                &[],
            ),
            (&[(100, "!none", &["a"])], First::NotAsked, &[]),
        ];
        for (window, first, asked) in cases {
            let entries: Vec<_> = window
                .iter()
                .map(|(ts, cmd, keys)| {
                    let mut entry = entry(*ts, &[(cmd.trim_start_matches(['!', '~']), keys)]);
                    if cmd.starts_with('~') {
                        entry.touches = vec![Touch::Db(1)];
                    }
                    entry
                })
                .collect();
            let ready: Vec<_> = window
                .iter()
                .zip(&entries)
                .map(|((t_eff, cmd, _), entry)| ready(entry, *t_eff, !cmd.starts_with('!')))
                .collect();
            let planned = plan(ReapMode::Needed, written, &ready);
            assert_eq!(planned.first, first, "{window:?}");
            let keys: Vec<_> = planned.look.values().flatten().collect();
            assert_eq!(keys, asked, "{window:?}");
            assert_eq!(planned.end, window.last().unwrap().0);
        }
    }

    /// decisions A9b: what the line about a finding names is the first use of each command that ran
    #[test]
    fn a_finding_names_each_command_of_the_window_once() {
        let lines = [
            "set k v",
            "GETEX k PXAT 1",
            "FLUSHDB",
            "GET k|INCR k|SET k v",
        ];
        let entries = lines.map(|line| {
            let cmds: Vec<(_, &[_])> = line.split('|').map(|cmd| (cmd, &["k"][..])).collect();
            entry(1, &cmds)
        });
        let mut window: Vec<_> = (7..)
            .zip(&entries)
            .map(|(slot, entry)| {
                Some(Ready {
                    slot,
                    entry,
                    t_eff: 1,
                    runs: slot != 9,
                })
            })
            .collect();
        window.insert(1, None);
        let names = "SET at 7, GETEX at 8, GET at 10, INCR at 10";
        assert_eq!(commands(&window), names);
        assert_eq!(commands(&window[4..]), "GET at 10, INCR at 10, SET at 10");
    }

    /// decisions A9a: a key is asked for once in each database, in the order of the slots, and more than
    /// `LOOK_KEYS` of them are not asked for
    #[test]
    fn a_look_names_each_key_once_and_not_too_many() {
        let in_db = |db, keys: &[&str]| Entry {
            db,
            ..entry(100, &[("none", keys)])
        };
        let entries = [
            in_db(5, &["z"]),
            in_db(2, &["b", "c"]),
            in_db(5, &["a", "z"]),
            in_db(2, &["a", "c"]),
        ];
        let window = entries.each_ref().map(|entry| ready(entry, 100, true));
        let planned = plan(ReapMode::Audit, written, &window);
        let look = [(2, vec!["b", "c", "a"]), (5, vec!["z", "a"])];
        let look = look.map(|(db, keys)| (db, keys.into_iter().map(Bytes::from).collect()));
        assert_eq!(planned.look, BTreeMap::from(look));

        let names: Vec<_> = (0..=LOOK_KEYS).map(|n| n.to_string()).collect();
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        for (count, first) in [(LOOK_KEYS, First::Look), (LOOK_KEYS + 1, First::NotAsked)] {
            let entries = [in_db(0, &names[..count]), in_db(0, &names[..2])];
            let window = entries.each_ref().map(|entry| ready(entry, 100, true));
            let planned = plan(ReapMode::Needed, written, &window);
            assert_eq!(planned.first, first, "{count}");
            assert_eq!(planned.look.len(), usize::from(first == First::Look));
        }
    }

    /// decisions A9a: the outcomes of a look in two databases, of two keys and of one, for the first reaps
    #[test]
    fn the_first_reaps_go_when_each_look_names_no_key() {
        let entries = [(0, "a"), (0, "b"), (1, "a")].map(|(db, key)| Entry {
            db,
            ..entry(100, &[("none", &[key])])
        });
        let mut window: Vec<_> = entries.iter().map(|e| ready(e, 100, true)).collect();
        window.push(ready(&entries[0], 100, false));
        let (none, first, second) = ("*0\r\n", "*1\r\n:1\r\n", "*1\r\n:2\r\n");
        let refused = "-ERR Error running script\r\n";
        let count = |field: fn(&mut ReapCounts) -> &mut u64, errors| {
            let mut counts = ReapCounts {
                look_keys: 3,
                look_errors: errors,
                ..ReapCounts::default()
            };
            *field(&mut counts) = 1;
            Ok(counts)
        };
        // the error replies that a window which retries has seen
        let retry = |look_errors| {
            Err(ReapCounts {
                look_keys: 3,
                look_errors,
                ..ReapCounts::default()
            })
        };
        for (replies, want) in [
            ([none, none], count(|c| &mut c.windows_left_out, 0)),
            ([first, none], count(|c| &mut c.windows_due, 0)),
            ([none, first], count(|c| &mut c.windows_due, 0)),
            (
                ["*2\r\n:1\r\n:2\r\n", none],
                count(|c| &mut c.windows_due, 0),
            ),
            ([refused, none], count(|c| &mut c.windows_not_asked, 1)),
            ([none, refused], count(|c| &mut c.windows_not_asked, 1)),
            ([second, refused], count(|c| &mut c.windows_not_asked, 1)),
            ([refused, refused], count(|c| &mut c.windows_not_asked, 2)),
            // nothing that a look answers, or an error that says nothing about the script
            ([none, second], retry(0)),
            ([none, "*1\r\n:0\r\n"], retry(0)),
            ([none, "*1\r\n$1\r\na\r\n"], retry(0)),
            ([none, "*-1\r\n"], retry(0)),
            ([none, ":0\r\n"], retry(0)),
            (["+OK\r\n", none], retry(0)),
            (["*2\r\n:1\r\n:1\r\n", none], retry(0)),
            (["*2\r\n:2\r\n:1\r\n", none], retry(0)),
            ([first, "-LOADING no\r\n"], retry(0)),
            (["-OOM no\r\n", refused], retry(1)),
            ([refused, "-LOADING no\r\n"], retry(1)),
        ] {
            for (mode, spared) in [
                (ReapMode::Needed, Reap::LeaveOut),
                (ReapMode::Audit, Reap::Audit),
            ] {
                let planned = plan(mode, written, &window);
                let (got, counts) = planned.decide(&replies.map(Bytes::from), Ok(()));
                let want = match want {
                    Ok(want) => want,
                    Err(seen) => {
                        assert!(got.is_err(), "{replies:?}");
                        assert_eq!(counts, seen, "{replies:?}");
                        continue;
                    }
                };
                let plans = got.unwrap();
                assert_eq!(counts, want, "{replies:?}");
                let gone = want.windows_left_out == 1;
                let first = if gone { spared } else { Reap::Run };
                let firsts: Vec<_> = plans.iter().map(|plan| plan.first).collect();
                assert_eq!(firsts, [first, first, first, Reap::Run], "{replies:?}");
            }
        }
        // a look without its reply says nothing
        let planned = plan(ReapMode::Needed, written, &window);
        let (plans, counts) = planned.decide(&[Bytes::from(none)], Ok(()));
        let plans = plans.unwrap();
        assert_eq!(counts.windows_left_out, 0);
        assert!(plans.iter().all(|plan| plan.first == Reap::Run));
    }

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 11) % n
        }
    }

    const KEYS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

    /// the deadline of each key that has one
    type Model = BTreeMap<Bytes, i64>;

    /// deletes what is due, as REAP_LUA does, and says how many keys that were
    fn reap(model: &mut Model, keys: &[Bytes], at: u64) -> usize {
        let before = model.len();
        model.retain(|key, deadline| !(keys.contains(key) && *deadline as f64 <= at as f64));
        before - model.len()
    }

    /// the worst that a command may do by its effect: it moves deadlines among its keys, and gives its
    /// own one to any of them. with `anywhere` it does what no effect bounds
    fn run(model: &mut Model, rng: &mut Rng, argv: &[Bytes], keys: &[Bytes], now: u64) {
        let pick = |rng: &mut Rng| keys[rng.below(keys.len() as u64) as usize].clone();
        let (from, to) = (pick(rng), pick(rng));
        match rng.below(4) {
            0 => drop(model.remove(&from)),
            1 | 2 => {
                if let Some(deadline) = model.get(&from).copied() {
                    model.insert(to, deadline);
                }
            }
            _ => {}
        }
        match written(argv) {
            Nothing => {}
            // valkey stores a negative deadline as 0
            Sets(deadline) => drop(model.insert(pick(rng), deadline.max(0))),
            Unknown => {
                for key in KEYS {
                    if rng.below(2) == 0 {
                        model.insert(key.into(), (now + rng.below(12)) as i64 - 6);
                    }
                }
            }
        }
    }

    /// random windows on a model with every reap: one that the plan leaves out deletes nothing there
    #[test]
    fn a_reap_that_the_plan_leaves_out_deletes_nothing() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut model = Model::new();
        let (mut now, mut t_eff) = (1_000u64, 0);
        // left out, run without need and run with an effect, for first, boundary and last reaps
        let mut seen = [[0; 3]; 3];
        let mut touching = 0;
        for _ in 0..20_000 {
            now += rng.below(6);
            // with a near deadline in most windows the first reaps would hardly ever go
            let calm = rng.below(2) == 0;
            let entries: Vec<_> = (0..1 + rng.below(8))
                .map(|_| {
                    // the clocks of the origins differ
                    let ts = now - rng.below(8);
                    let cmds: Vec<_> = (0..1 + rng.below(4))
                        .map(|_| {
                            let line = match rng.below(10) {
                                0..=4 if calm => format!("sets {}", now + 10 + rng.below(9)),
                                _ if calm => "none".into(),
                                0 => "unknown".into(),
                                1 => format!("sets -{}", rng.below(9)),
                                2..=4 => {
                                    format!("sets {}", (ts + rng.below(16)).saturating_sub(4))
                                }
                                _ => "none".to_string(),
                            };
                            let from = rng.below(KEYS.len() as u64 - 1) as usize;
                            (line, &KEYS[from..from + 1 + rng.below(2) as usize])
                        })
                        .collect();
                    let cmds: Vec<_> = cmds.iter().map(|(line, keys)| (&line[..], *keys)).collect();
                    let mut entry = entry(ts, &cmds);
                    // the list says less about such an entry than it does
                    if !calm && rng.below(6) == 0 {
                        entry.touches = vec![Touch::Db(1)];
                    }
                    entry
                })
                .collect();
            let window: Vec<_> = entries
                .iter()
                .map(|entry| {
                    t_eff = t_eff.max(entry.ts_ms);
                    ready(entry, t_eff, true)
                })
                .collect();
            let planned = plan(ReapMode::Needed, written, &window);
            let looks: Vec<_> = planned
                .look
                .values()
                .map(|keys| {
                    let due = |key| model.get(key).is_some_and(|d| *d as f64 <= t_eff as f64);
                    let due = (1..).zip(keys).filter(|(_, key)| due(*key));
                    let due: Vec<_> = due.map(|(i, _)| format!(":{i}\r\n")).collect();
                    Bytes::from(format!("*{}\r\n{}", due.len(), due.concat()))
                })
                .collect();
            let plans = planned.decide(&looks, Ok(())).0.unwrap();
            for (ready, plan) in window.iter().flatten().zip(&plans) {
                let entry = ready.entry;
                let mut check = |which: usize, what, deleted| {
                    let kind = match (what, deleted) {
                        (Reap::Run, 0) => 1,
                        (Reap::Run, _) => 2,
                        (_, 0) => 0,
                        _ => panic!("{deleted} keys were due for a reap left out: {entry:?}"),
                    };
                    seen[which][kind] += 1;
                    if !entry.touches.is_empty() {
                        assert_eq!(what, Reap::Run, "{entry:?}");
                        touching += 1;
                    }
                };
                let deleted = reap(&mut model, &entry.keys, ready.t_eff);
                check(0, plan.first, deleted);
                for (i, argv) in entry.cmds.iter().enumerate() {
                    let keys = match i.checked_sub(1) {
                        Some(n) => {
                            let keys = &entry.boundaries[n].keys;
                            let deleted = reap(&mut model, keys, entry.ts_ms);
                            check(1, plan.boundary(n), deleted);
                            keys
                        }
                        None => &entry.keys,
                    };
                    let unbounded = [Bytes::from_static(b"unknown")];
                    let argv = if entry.touches.is_empty() {
                        &argv[..]
                    } else {
                        &unbounded
                    };
                    run(&mut model, &mut rng, argv, keys, now);
                }
                let deleted = reap(&mut model, &entry.keys, ready.t_eff);
                check(2, plan.last, deleted);
            }
        }
        println!(
            "[left out, no effect, effect] of first, boundary and last reaps: {seen:?}, {touching}"
        );
        assert!(seen.iter().flatten().all(|&n| n > 1_000), "{seen:?}");
        assert!(touching > 1_000);
    }

    #[test]
    fn a_mode_is_one_of_three_words() {
        for (text, mode) in [
            ("always", ReapMode::Always),
            ("needed", ReapMode::Needed),
            ("audit", ReapMode::Audit),
        ] {
            assert_eq!(text.parse(), Ok(mode));
        }
        assert!("Needed".parse::<ReapMode>().is_err());
        assert_eq!(ReapMode::default(), ReapMode::Always);
    }

    #[test]
    fn at_most_ten_lines_fall_into_any_minute() {
        let start = Instant::now();
        let mut lines = Lines::default();
        let mut written = Vec::new();
        for second in 0..300 {
            let now = start + Duration::from_secs(second);
            if lines.allow(now) {
                written.push(second);
            }
        }
        assert_eq!(written.len(), 50);
        for window in written.windows(MAX_LINES + 1) {
            assert!(window[MAX_LINES] - window[0] >= 60, "{window:?}");
        }
    }

    /// the lines that this thread logs
    struct Log(Arc<Mutex<Vec<String>>>);

    impl tracing::Subscriber for Log {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut line = event.metadata().level().to_string();
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    write!(line, " {field}={value:?}").unwrap();
                },
            );
            self.0.lock().unwrap().push(line);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// decisions A9b: a finding changes nothing for the window. the backend of this test answers what a
    /// wrong list would make it answer
    #[tokio::test]
    async fn a_finding_is_counted_and_logged_and_changes_nothing() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let audited = entry(
            5,
            &[
                ("getex secret-key pxat 1", &["secret-key"]),
                ("GET secret-key", &["secret-key"]),
                ("GET other-key", &["other-key"]),
            ],
        );
        let value = Value::Entry(audited.into());
        // MULTI, SELECT, the first reap, three commands with two boundaries, the last reap
        let transaction = |[first, boundary, last]: [&str; 3]| {
            let exec =
                format!("*8\r\n+OK\r\n{first}$1\r\nv\r\n{boundary}$-1\r\n*0\r\n$-1\r\n{last}");
            format!("+OK\r\n{}{exec}", "+QUEUED\r\n".repeat(8))
        };
        const SLOTS: u64 = 12;
        let (none, one, two) = ("*0\r\n", "*1\r\n:1\r\n", "*2\r\n:1\r\n:2\r\n");
        // of the reaps of each entry the first, the first boundary and the last one, how the window ends,
        // the findings, and the second line
        for (reaps, committed, findings, second) in [
            ([none, none, none], true, 0, None),
            // empty by its length, however that is spelled
            ([none, "*00\r\n", none], true, 0, None),
            // the cause is in the entry
            (
                [none, one, none],
                true,
                SLOTS,
                Some(["slot=8 ", "\"boundary\"", "\"GETEX at 8, GET at 8\""]),
            ),
            (
                [none, one, two],
                true,
                2 * SLOTS,
                Some(["slot=7 ", "\"last\"", "\"GETEX at 7, GET at 7\""]),
            ),
            // the cause can stand anywhere in front of it
            (
                [two, none, none],
                true,
                SLOTS,
                Some(["slot=8 ", "\"first\"", "\"GETEX at 7, GET at 7\""]),
            ),
            // these say nothing about what the reap did
            ([none, ":0\r\n", none], false, 0, None),
            ([":0\r\n", none, none], false, 0, None),
            ([none, none, "*1\r\n$1\r\nk\r\n"], false, 0, None),
            ([none, none, "-OOM no\r\n"], false, 0, None),
        ] {
            let mut applier = Applier {
                conn: Conn::connect(&addr).await.unwrap(),
                marker: Some((6, 1)),
                wbuf: Default::default(),
                poisoned: false,
                registry: None,
                loaded_wrappers: Default::default(),
                address: String::new(),
                silent: None,
                reaps: Reaps::default(),
            };
            applier.set_reaps(ReapMode::Audit, |_| Nothing);
            let (mut backend, _) = listener.accept().await.unwrap();
            let replies = [
                // the look names no key
                "+OK\r\n+OK\r\n*0\r\n+OK\r\n".into(),
                transaction(reaps).repeat(SLOTS as usize),
                "+OK\r\n+OK\r\n".into(),
            ];
            backend
                .write_all(replies.concat().as_bytes())
                .await
                .unwrap();
            let items: Vec<_> = (7..7 + SLOTS)
                .map(|slot| ApplyItem {
                    slot,
                    value: &value,
                    reply_resp3: Some(false),
                    watch_aborted: false,
                    mark: None,
                })
                .collect();
            let logged = Arc::new(Mutex::new(Vec::new()));
            // no other test of this crate reaches the call that writes these lines, so no thread without
            // a subscriber can switch it off for the process
            let guard = tracing::subscriber::set_default(Log(logged.clone()));
            let out = applier.apply_batch(&items).await;
            drop(guard);
            let logged = std::mem::take(&mut *logged.lock().unwrap());
            let logged: Vec<_> = logged.iter().filter(|l| l.contains("leave out")).collect();
            let case = format!("{reaps:?}: {out:?}");
            let lines = if second.is_some() { MAX_LINES } else { 0 };
            assert_eq!(out.is_ok(), committed, "{case}");
            assert_eq!(applier.reap_counts().findings, findings, "{case}");
            assert_eq!(logged.len(), lines, "{case}");
            if !committed {
                continue;
            }
            for outcome in out.unwrap() {
                let super::super::ApplyOutcome::Applied { replies, .. } = outcome else {
                    panic!("{outcome:?}");
                };
                assert_eq!(replies, ["$1\r\nv\r\n", "$-1\r\n", "$-1\r\n"]);
            }
            assert_eq!(applier.marker(), Some((6 + SLOTS, 5)));
            let counts = applier.reap_counts();
            assert_eq!(
                (counts.run, counts.left_out, counts.audited, counts.first),
                (0, 0, 4 * SLOTS, SLOTS)
            );
            if let Some([slot, reap, commands]) = second {
                let line = logged[1];
                for part in ["ERROR", "db=3 ", "window=7 ", "often only the victim", slot] {
                    assert!(line.contains(part), "{part}: {line}");
                }
                for part in [format!("reap={reap}"), format!("commands={commands}")] {
                    assert!(line.contains(&part), "{part}: {line}");
                }
                assert!(!line.contains("key="), "{line}");
                assert!(!line.contains("-key"), "{line}");
            }
            drop(applier);
            let mut sent = Vec::new();
            backend.read_to_end(&mut sent).await.unwrap();
            let sent = String::from_utf8(sent).unwrap();
            assert_eq!(sent.matches(REPORT_LUA).count(), 4 * SLOTS as usize);
            assert_eq!(sent.matches(LOOK_LUA).count(), 1);
        }
    }

    /// decisions A9a: no transaction is sent before each look was answered as a look answers. a look that
    /// the backend refuses changed nothing, and each first reap runs. the backend has answered before it
    /// is asked, and then closes
    #[tokio::test]
    async fn a_look_is_judged_before_a_transaction_is_sent() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let values = [(0, "a"), (1, "b"), (0, "b")].map(|(db, key)| {
            Value::Entry(
                Entry {
                    db,
                    ..entry(5, &[("none", &[key])])
                }
                .into(),
            )
        });
        let items: Vec<_> = (0..)
            .zip(&values)
            .map(|(slot, value)| ApplyItem {
                slot,
                value,
                reply_resp3: Some(false),
                watch_aborted: false,
                mark: None,
            })
            .collect();
        // the replies to the two looks with their SELECT, and the first reaps that follow, if any may
        for (looks, reaps) in [
            ("+OK\r\n*0\r\n+OK\r\n*0\r\n+OK\r\n", Some(0)),
            ("+OK\r\n*1\r\n:2\r\n+OK\r\n*0\r\n+OK\r\n", Some(3)),
            ("+OK\r\n-ERR no\r\n+OK\r\n*0\r\n+OK\r\n", Some(3)),
            ("+OK\r\n*0\r\n+OK\r\n-MISCONF no\r\n+OK\r\n", None),
            ("+OK\r\n*0\r\n+OK\r\n*1\r\n:2\r\n+OK\r\n", None),
            ("+OK\r\n*0\r\n-ERR no\r\n*0\r\n+OK\r\n", None),
            ("+OK\r\n*0\r\n+OK\r\n*0\r\n+QUEUED\r\n", None),
            ("+OK\r\n*0\r\n+OK\r\n", None),
        ] {
            let mut applier = Applier::unchecked(addr.clone()).await;
            applier.set_reaps(ReapMode::Needed, written);
            let (mut backend, _) = listener.accept().await.unwrap();
            let replies = format!("+OK\r\n{looks}");
            backend.write_all(replies.as_bytes()).await.unwrap();
            backend.shutdown().await.unwrap();
            let error = applier.apply_batch(&items).await.unwrap_err();
            let unsent = matches!(&error, Error::Retryable { applied, failed_slot: None, .. }
                if applied.is_empty());
            let lost = matches!(error, Error::NeedsRebuild(_));
            assert_eq!(
                (unsent, lost),
                (reaps.is_none(), reaps.is_some()),
                "{looks:?}"
            );
            // a socket that is closed with unread replies is reset, and the backend loses what it got
            while applier.conn.read_more().await.is_ok() {}
            drop(applier);
            let mut sent = Vec::new();
            backend.read_to_end(&mut sent).await.unwrap();
            let sent = String::from_utf8(sent).unwrap();
            assert_eq!(sent.matches(LOOK_LUA).count(), 2);
            assert_eq!(sent.contains("MULTI"), reaps.is_some(), "{looks:?}");
            assert_eq!(
                sent.matches(REAP_LUA).count(),
                reaps.unwrap_or(0),
                "{looks:?}"
            );
        }
    }
}
