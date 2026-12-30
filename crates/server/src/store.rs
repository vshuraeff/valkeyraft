use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout, timeout_at};
use valkeyraft_backend::{
    AclMutationOutcome, Applier, ApplyItem, ApplyOutcome, Checked, Clear, Contents, Deadlines,
    Error as BackendError, Expected, Feed, FlaggedReader, Hints, LoadDeadlines, LoadError, Look,
    MAX_BATCH_BYTES, Pinned, RdbEnd, ReadPool, ReapMode, ScriptRejection, Take, TakeError,
    encoded_len, loading_process, look,
};
use valkeyraft_cmd::acl::{backend_read, backend_user, client_user};
use valkeyraft_proto::{ACL_LOG_KEY, Lineage, STATE_DB, Slot, Value, Watch};

use crate::api::{
    AppliedReplies, CoreLog, Delivery, End, FenceReply, GIVEN_UP, LOADING, ReadBatch, Reply,
    StoreEvent, StoreRequest, TakeTo, Used, WatchReply,
};
use crate::auth::Acl;
use crate::basefile::{self, BaseDir, Refusal, Sha256Value, TouchTable, Verified};
use crate::config::Config;
use crate::drain::{State, reached};
use crate::failpoints::{Failpoint, Failpoints};
use crate::node::error_reply;
use crate::node::wall_ms;
use crate::pinned::{
    Boundary, Fence, MAX_PINNED, PIN_TIMEOUT, PINNED_FULL, Pin, Subscribers, pinnable,
};
use crate::private_keys::COLLISIONS;
use crate::reap::{Lease, STEP_TIMEOUT};
use crate::status::{self, Status};

mod batch;
mod cut;
mod history;
pub(crate) mod identity;
mod install;
pub(crate) mod open;
mod recovery;
mod revoke;
mod schedule;
mod take;
mod watch;
use batch::Batching;
use history::{Answer, History, Logged};
use identity::Record;
use install::Install;
use open::{Facts, Held, Instead, Judged, Place, Process, Source, Verdict, Why};
use recovery::{MAX_FAILURES, Recovery};
use revoke::AclWrite;
use schedule::Schedule;
use take::{Taking, due, passes};

const MAX_BATCH_DELIVERIES: usize = 256;
const MAX_FAILED_BATCH_WINDOWS: usize = 3;
/// how often the log repeats that the backend still loads its dataset
const LOADING_LOG: Duration = Duration::from_secs(60);

/// names of function libraries that a node shows of a backend that is not its own, and the characters of one
const SHOWN_LIBRARIES: usize = 16;
const SHOWN_NAME: usize = 64;

#[derive(Clone, Copy)]
pub(crate) struct Timing {
    step_timeout: Duration,
    retry_delay: Duration,
    waiting_check: Duration,
    /// from `REPLICAOF` until the backend has come to the feed. None: that of the contract
    feed_connect: Option<Duration>,
    /// before a take begins again. the next pause is twice as long
    take_pause: Duration,
    /// a take without any data is late after this and its holds
    take_late: Duration,
}

pub(crate) const TIMING: Timing = Timing {
    step_timeout: STEP_TIMEOUT,
    retry_delay: Duration::from_millis(50),
    waiting_check: Duration::from_millis(500),
    feed_connect: None,
    take_pause: Duration::from_secs(1),
    take_late: Duration::from_secs(120),
};

struct Backend {
    applier: Applier,
    reads: ReadPool,
    flagged: FlaggedReader,
    /// the verified backend process: a connection opened later must reach the same one
    run_id: String,
    /// this node built it in this open, or the log agreed at the marker where it was resumed (decisions
    /// C1). until then nothing is applied to it and nothing is read from it
    confirmed: bool,
    /// that of its record (decisions A9b)
    needed_from: Option<Slot>,
    /// where the store has to begin. none: where it does already
    start: Option<Start>,
}

/// the backend holds every slot below `next`. t_eff is that of the slot below it
struct Start {
    next: Slot,
    t_eff: u64,
    touches: TouchTable,
}

impl Start {
    /// at the base file that was checked. none: at slot 0 of the log
    fn at(file: Option<&mut Verified>) -> Self {
        match file {
            Some(file) => Self {
                next: file.file().meta().next,
                t_eff: file.file().meta().t_eff,
                touches: std::mem::take(&mut file.table),
            },
            None => Self {
                next: 0,
                t_eff: 0,
                touches: TouchTable::default(),
            },
        }
    }
}

impl Backend {
    async fn revoke_monitors(
        &mut self,
        subscribers: &Subscribers,
    ) -> valkeyraft_backend::Result<()> {
        let users = subscribers.monitor_users();
        if users.is_empty() {
            return Ok(());
        }
        let commands: Vec<_> = users
            .iter()
            .map(|user| {
                [
                    "ACL".into(),
                    "DRYRUN".into(),
                    backend_user(user),
                    "MONITOR".into(),
                ]
            })
            .collect();
        let deadline = Instant::now() + PIN_TIMEOUT;
        let replies = timeout_at(deadline, self.reads.exec_all(0, false, &commands))
            .await
            .map_err(|_| BackendError::Backend("monitor permission check timed out".into()))??;
        let denied = users
            .into_iter()
            .zip(replies)
            .filter(|(_, reply)| reply != b"+OK\r\n".as_slice())
            .map(|(user, _)| user)
            .collect();
        let closed = subscribers.revoke_monitors(&denied);
        if !closed.is_empty() {
            timeout_at(deadline, self.applier.disconnect(&closed))
                .await
                .map_err(|_| BackendError::Backend("monitor revocation timed out".into()))??;
        }
        Ok(())
    }
}
/// what an open takes hold of before it changes anything in the backend
struct Acquired {
    reads: ReadPool,
    flagged: FlaggedReader,
    /// its connection has cut off the applier before it
    applier: Applier,
    /// why the marker cannot be trusted
    unverified: Option<String>,
    run_id: String,
}

enum Found {
    Ready(Box<Acquired>),
    /// the run id of a process that loads its dataset
    Loading(String),
}

impl Found {
    /// within one step timeout: a backend that stops answering is one that does not answer. dropping it
    /// half way closes its connections. `patient`: a connection that is refused or closed is tried
    /// again within that time, because a process that restarts is away for seconds. a load that began
    /// during the open makes any node patient, and the caller learns of it
    async fn at(
        config: &Config,
        patient: &mut bool,
        timing: Timing,
    ) -> valkeyraft_backend::Result<Self> {
        let mut told = None;
        let attempts = async {
            loop {
                match Self::attempt(config).await {
                    // it began to load after it was asked
                    Err(error @ BackendError::Loading) => {
                        *patient = true;
                        told = Some(error);
                    }
                    Err(error @ (BackendError::Io(_) | BackendError::Closed)) if *patient => {
                        told = Some(error);
                    }
                    found => return found,
                }
                tokio::time::sleep(timing.retry_delay).await;
            }
        };
        match (answered(timing.step_timeout, attempts).await, told) {
            // the attempt under way was told nothing yet, so say what the one before it was told. it
            // stays an open without an answer
            (Err(late), Some(told)) if unanswered(&late) => {
                let why = format!(
                    "not open within {:?}, the last try ended with: {told}",
                    timing.step_timeout,
                );
                Err(std::io::Error::new(std::io::ErrorKind::TimedOut, why).into())
            }
            (found, _) => found,
        }
    }

    async fn attempt(config: &Config) -> valkeyraft_backend::Result<Self> {
        let addr = &config.backend_addr;
        // a loading process can need longer than STEP_TIMEOUT for all the commands below, and would
        // pass for a silent one
        if let Some(run_id) = loading_process(addr).await? {
            return Ok(Self::Loading(run_id));
        }
        // the settings first: without import-mode the flagged reader fails too, and does not say why
        let checked = Checked::connect(addr, config.allow_insecure.contains("backend")).await?;
        let recorded = Record::load(&config.wal_dir)?.map(|record| record.run_id);
        let checked = checked.judge_role(recorded.as_deref()).await?;
        // after a backend restart, a connection from before it fails. the address can also move to another
        // process while the old one lives on, so each reader is asked which one it reached
        let reads = ReadPool::connect(addr, config.read_pool)
            .await?
            .with_read_guard(is_read);
        let mut flagged = FlaggedReader::connect(addr).await?;
        let (mut applier, unverified) = Applier::inspect_checked(checked).await?;
        let run_id = applier.run_id().await?;
        for reader in reads.run_ids() {
            same_process(&run_id, reader)?;
        }
        same_process(&run_id, &flagged.run_id().await?)?;
        Ok(Self::Ready(Box::new(Acquired {
            reads,
            flagged,
            applier,
            unverified,
            run_id,
        })))
    }
}

/// a reader that reached another process than the applier would show other data than the node wrote. it
/// ends an open like a connection that broke, as a restart in the middle does: the next try finds one
/// process
fn same_process(applier: &str, reader: &str) -> valkeyraft_backend::Result<()> {
    if applier == reader {
        return Ok(());
    }
    let why = format!(
        "the backend changed during the open: the applier reached process {applier}, a reader process \
         {reader}"
    );
    Err(std::io::Error::new(std::io::ErrorKind::ConnectionAborted, why).into())
}

/// a flagged reader for a backend that is open: it has to reach the process of the applier
async fn flagged_again(addr: &str, applier: &str) -> valkeyraft_backend::Result<FlaggedReader> {
    let mut flagged = FlaggedReader::connect(addr).await?;
    same_process(applier, &flagged.run_id().await?)?;
    Ok(flagged)
}

/// what the backend answers within the bound, else an error that `unanswered` knows
async fn answered<T>(
    bound: Duration,
    answer: impl Future<Output = valkeyraft_backend::Result<T>>,
) -> valkeyraft_backend::Result<T> {
    timeout(bound, answer)
        .await
        .unwrap_or_else(|late| Err(std::io::Error::from(late).into()))
}

/// the error is the silence of the backend, not an answer
fn unanswered(error: &BackendError) -> bool {
    matches!(error, BackendError::Io(error) if error.kind() == std::io::ErrorKind::TimedOut)
}

enum Local {
    Online(Box<Backend>),
    /// a backend that gets no command that changes it, until the log or a base file proves that it may
    /// (decisions C9)
    Waiting(Kept),
    /// a backend with data that nothing proves to be those of this node (decisions C9): it gets no command
    /// that changes it, and no open before it is empty or publishes a marker that the log holds
    Foreign(ForeignData),
    /// the process with this run id loads its dataset, so its marker cannot be read yet
    Loading(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Kept {
    /// none: it has no verified one, or nothing at all, and there is no base file to build it from
    marker: Option<(Slot, u64)>,
    why: Why,
}

impl Kept {
    /// the name of its log line
    fn event(&self) -> &'static str {
        match self.why {
            Why::NoBaseFile => "no_base_file",
            _ => "backend_kept",
        }
    }

    fn show(&self, status: &Status) {
        let how = match self.why {
            Why::NoBaseFile | Why::ForeignData => return status.no_base_file(),
            Why::NotReached => status::Backend::KeptAhead,
            Why::Contradicted => status::Backend::KeptOther,
            Why::NoBaseTEff => status::Backend::NoBaseTEff,
            Why::BelowBase => status::Backend::KeptUnproved,
        };
        status.backend_kept(self.marker.map_or(0, |(slot, _)| slot), how);
    }
}

/// what an operator is told of it
#[derive(Clone, Debug, PartialEq, Eq)]
struct ForeignData {
    contents: Contents,
    libraries: Vec<String>,
}

/// names of function libraries as a node shows them: they are text of somebody else
pub(crate) fn shown(names: Vec<String>) -> Vec<String> {
    // a comma ends a name in RING INFO
    let printable = |c: char| match c {
        '!'..='~' if c != ',' => c,
        _ => '?',
    };
    let shown = |name: String| name.chars().take(SHOWN_NAME).map(printable).collect();
    names.into_iter().take(SHOWN_LIBRARIES).map(shown).collect()
}

impl ForeignData {
    fn new(contents: Contents, names: Vec<String>) -> Self {
        Self {
            contents,
            libraries: shown(names),
        }
    }

    fn keys(&self) -> u64 {
        self.contents.databases.iter().map(|(_, keys)| keys).sum()
    }

    fn show(&self, status: &Status) {
        status.backend_foreign(self.keys(), self.libraries.clone());
    }

    fn tell(&self, backend: &str) {
        let keys = self.keys();
        let Self {
            contents,
            libraries,
        } = self;
        tracing::warn!(
            event = "foreign_data",
            backend,
            keys,
            ?libraries,
            "keeping a backend with data that no record shows to be those of this node ({contents}): \
             LOADING until an operator empties it. docs/decisions.md C9 says how"
        );
    }
}

/// what this node has to prove a marker and to build a backend: its log, as the core holds it, and its base
/// files. asked for at each open, so nothing here is older than the open
struct Sources {
    core: CoreLog,
    bases: Option<(Arc<BaseDir>, basefile::Expected)>,
    /// the good files by their tail and meta alone. nothing rests on one of them before `check`
    files: Vec<(open::BaseFile, basefile::BaseFile)>,
    /// those of them whose every byte was read in this open
    checked: Vec<(open::BaseFile, Verified)>,
}

/// what makes a base file one of this node
pub(crate) fn expected(config: &Config, lineage: Lineage) -> basefile::Expected {
    basefile::Expected {
        cluster_name: config.cluster_name.clone(),
        lineage,
        levels: crate::LEVELS,
        profile: valkeyraft_backend::PROFILE.into(),
    }
}

impl Sources {
    fn reject(&self, file: &basefile::BaseFile) -> std::io::Result<()> {
        match &self.bases {
            Some((dir, _)) => dir.reject(file),
            None => Ok(()),
        }
    }

    async fn of(
        config: &Config,
        events: &mpsc::UnboundedSender<StoreEvent>,
        marker: Option<(Slot, u64)>,
    ) -> valkeyraft_backend::Result<Self> {
        let bases = ask(events, Vec::new()).await.bases;
        let bases = bases.map(|(dir, lineage)| (dir, expected(config, lineage)));
        let mut found = Self {
            core: CoreLog::default(),
            bases,
            files: Vec::new(),
            checked: Vec::new(),
        };
        let files = found.with_bases(|dir, expected| Ok(dir.candidates(expected)?));
        let files = files.await?.unwrap_or_default();
        let last = files
            .iter()
            .filter_map(|file| file.meta().next.checked_sub(1));
        let slots = last.chain(marker.map(|(slot, _)| slot)).collect();
        // the one answer by which the files and the marker are judged
        found.core = ask(events, slots).await;
        for file in files {
            let facts = open::BaseFile::from(file.meta());
            match open::place(&found.core, &facts) {
                Place::Good => found.files.push((facts, file)),
                Place::Outside => {}
                Place::OtherHistory => {
                    // with a damaged meta its value would be refused for another file, which is good
                    let checked = found.with_bases(move |dir, expected| dir.verify(file, expected));
                    if let Some(file) = checked.await? {
                        let path = file.file().path().display();
                        tracing::warn!(%path, "base file with another t_eff than the log: refused");
                        found.reject(file.file())?;
                    }
                }
            }
        }
        Ok(found)
    }

    /// away from the threads of the runtime: a file can have GBs
    async fn with_bases<T: Send + 'static>(
        &self,
        work: impl FnOnce(&BaseDir, &basefile::Expected) -> Result<T, Refusal> + Send + 'static,
    ) -> valkeyraft_backend::Result<Option<T>> {
        let Some((dir, expected)) = self.bases.clone() else {
            return Ok(None);
        };
        let done = tokio::task::spawn_blocking(move || work(&dir, &expected)).await;
        match done.map_err(std::io::Error::other)? {
            Ok(done) => Ok(Some(done)),
            Err(Refusal::Io(error)) => Err(error.into()),
            // the file has lost its name, or it is none of this node
            Err(_) => Ok(None),
        }
    }

    /// reads all of a file before it is a proof, a start or the source of a build. one that is not good is no
    /// longer among the files. the table is to be judged again
    async fn check(&mut self, next: Slot) -> valkeyraft_backend::Result<()> {
        let Some(at) = self.files.iter().position(|(file, _)| file.next == next) else {
            return Ok(());
        };
        let (facts, file) = self.files.swap_remove(at);
        let since = Instant::now();
        let checked = self.with_bases(move |dir, expected| dir.verify(file, expected));
        if let Some(file) = checked.await? {
            let (took, bytes) = (since.elapsed(), file.file().file_len());
            tracing::info!(next, bytes, ?took, "base file checked");
            self.checked.push((facts, file));
        }
        Ok(())
    }

    fn is_checked(&self, next: Slot) -> bool {
        self.checked.iter().any(|(file, _)| file.next == next)
    }

    fn take(&mut self, next: Slot) -> std::io::Result<Verified> {
        let at = self.checked.iter().position(|(file, _)| file.next == next);
        let at = at.ok_or_else(|| {
            std::io::Error::other(format!("the base file of slot {next} was not read"))
        })?;
        Ok(self.checked.swap_remove(at).1)
    }

    fn judge(&self, held: Held, record: Option<&Record>, acl_log: bool) -> Judged {
        let checked = self.checked.iter().map(|(file, _)| *file);
        let files = self.files.iter().map(|(file, _)| *file);
        let files: Vec<_> = files.chain(checked).collect();
        open::judge(&Facts {
            held: self
                .core
                .recovery_held(held, record.and_then(|r| r.lineage)),
            process: Process::of(record),
            acl_log,
            core: &self.core,
            files: &files,
        })
    }

    /// for the operator: why a backend is kept, and until when
    fn waits_for(&self, kept: Kept) -> String {
        let base = self.core.base;
        let Some((slot, t_eff)) = kept.marker else {
            return no_base_file(base);
        };
        let why = match kept.why {
            Why::NoBaseFile | Why::ForeignData => return no_base_file(base),
            Why::NotReached => {
                return format!("LOADING until the log reaches its marker, slot {slot}");
            }
            Why::Contradicted => {
                let held = match self.core.instead(slot) {
                    Some(Instead::Noop) => "a noop".to_owned(),
                    Some(Instead::Entry(t_eff)) => format!("an entry with t_eff {t_eff}"),
                    None => "something else".to_owned(),
                };
                format!(
                    "the log of this node holds {held} there. never restore the WAL of one node \
                     alone, or the nodes keep different data without an error"
                )
            }
            Why::BelowBase => format!(
                "the log of this node begins above it, at slot {base}, so nothing here can confirm it"
            ),
            Why::NoBaseTEff => format!(
                "the log of this node begins at slot {base} and does not say with which t_eff \
                 (no_base_t_eff), so nothing here can confirm it"
            ),
        };
        format!(
            "LOADING until an operator acts: its marker is slot {slot} with t_eff {t_eff}, and {why}. \
             docs/decisions.md A9 says what an operator does"
        )
    }
}

fn no_base_file(base: Slot) -> String {
    format!(
        "LOADING: the log of this node begins at slot {base}, and base_dir has no good file for the slots \
         below it (no_base_file)"
    )
}

impl Local {
    /// opens the backend, and does with it what `open::judge` says. the data of a process that nothing proves
    /// to be ours, and those that the log cannot give again, get no command that changes them. every step
    /// runs on the connection that read the marker. `runs` is where the store begins already, if it has a log
    #[allow(clippy::too_many_arguments)]
    async fn open(
        config: &Config,
        patient: &mut bool,
        rebuild: bool,
        mut install: Option<Install>,
        acl: &Acl,
        runs: Option<Slot>,
        events: &mpsc::UnboundedSender<StoreEvent>,
        timing: Timing,
        status: &Status,
    ) -> valkeyraft_backend::Result<Self> {
        acl.reopening();
        let addr = &config.backend_addr;
        // before anything else, so a restart of the node does not lose the request
        if rebuild {
            identity::ask_for_a_rebuild(&config.wal_dir)?;
        }
        let Acquired {
            reads,
            mut flagged,
            mut applier,
            unverified,
            run_id,
        } = match Found::at(config, patient, timing).await? {
            Found::Ready(acquired) => *acquired,
            Found::Loading(run_id) => return Ok(Self::Loading(run_id)),
        };
        status.backend_open();
        // a flush or an ACL restore takes as long as the data needs. once begun, it runs to completion.
        let record = Record::load(&config.wal_dir)?;
        let marker = applier.marker();
        let held = match (&unverified, marker) {
            (Some(_), _) => Held::Unproved,
            (None, Some(marker)) => Held::Verified(marker),
            (None, None) => Held::Empty,
        };
        let mut sources = Sources::of(config, events, marker).await?;
        let mut reason = match (unverified, &record) {
            (Some(reason), _) => format!("unverified backend: {reason}"),
            (None, Some(record)) if record.run_id == run_id => {
                "a backend that needs recovery".into()
            }
            _ => "a backend process this node did not build".to_string(),
        };
        let own = record.as_ref().filter(|r| r.run_id == run_id);
        let proved = own.and_then(|r| r.lineage);
        let lineage = sources.core.bases.as_ref().map(|(_, id)| *id);
        install = install.filter(|install| {
            install.fits(sources.core.recovery_held(held, proved), Process::of(own))
        });
        let mut points = None;
        let mut acl_log = true;
        // each pass but the last leaves one file less that is not read, or gives the ACL log up
        let mut passes = sources.files.len() + 2;
        // nothing in here changes the data of the backend, and its users only after the last check
        let judged = loop {
            let Some(left) = passes.checked_sub(1) else {
                return Err(std::io::Error::other("the choice of a base file does not end").into());
            };
            passes = left;
            if let Some(Install { file, points: hits }) = install.take() {
                points = Some(hits);
                reason = "the backend, for a base file above the log".into();
                break sources.install(file).await?;
            }
            let judged = sources.judge(held, own, acl_log);
            let unread = judged
                .rests_on(runs)
                .find(|next| !sources.is_checked(*next));
            if let Some(next) = unread {
                sources.check(next).await?;
                continue;
            }
            if !matches!(judged.verdict, Verdict::Resume { .. }) {
                break judged;
            }
            match applier.restore_acl(acl.initial()).await {
                Err(BackendError::NeedsRebuild(error)) => {
                    reason = format!("backend with an unreadable ACL log: {error}");
                    acl_log = false;
                }
                result => {
                    status.acl_log_is(result?);
                    break judged;
                }
            }
        };
        sources.tell(status);
        let (verdict, uses) = (judged.verdict, judged.uses(runs));
        let file = uses.and_then(Source::file);
        let mut file = file.map(|next| sources.take(next)).transpose()?;
        let needed = config.apply_reaps == ReapMode::Needed;
        let needed_from = match verdict {
            Verdict::Build { source, .. } => file
                .as_ref()
                .and_then(|f| f.file().meta().needed_from)
                .or_else(|| needed.then(|| source.first())),
            Verdict::Resume { .. } => record
                .as_ref()
                .and_then(|record| record.needed_from)
                .or_else(|| {
                    needed.then(|| {
                        marker
                            .expect("resume at a verified marker")
                            .0
                            .saturating_add(1)
                    })
                }),
            Verdict::Keep(_) => None,
        };
        let identity = |rebuild, lineage| Record {
            run_id: run_id.clone(),
            lineage,
            rebuild,
            needed_from,
        };
        let confirmed = match verdict {
            Verdict::Keep(Why::ForeignData) => {
                let read = async {
                    let contents = applier.contents().await?;
                    let names = match contents.libraries {
                        0 => Vec::new(),
                        _ => applier.library_names().await?,
                    };
                    Ok(ForeignData::new(contents, names))
                };
                let foreign = match read.await {
                    // it began to load behind the marker
                    Err(BackendError::Loading) => return Ok(Self::Loading(run_id)),
                    foreign => foreign?,
                };
                foreign.tell(addr);
                foreign.show(status);
                return Ok(Self::Foreign(foreign));
            }
            Verdict::Keep(why) => {
                let kept = Kept { marker, why };
                let mut until = sources.waits_for(kept);
                let recorded = record.map(|record| record.run_id);
                if let (Why::Contradicted, Some(marker)) = (why, marker)
                    && let Some(instead) = sources.core.instead(marker.0)
                {
                    identity::note_verdict(&config.wal_dir, &run_id, marker, instead);
                }
                if let (Why::BelowBase, Some(marker)) = (why, marker)
                    && let Some(held) = identity::noted_verdict(&config.wal_dir, &run_id, marker)
                {
                    until.push_str(&format!(". before, it held {held} there"));
                }
                let event = kept.event();
                tracing::warn!(event, backend = %addr, run_id, ?recorded, "keeping {reason}: {until}");
                kept.show(status);
                return Ok(Self::Waiting(kept));
            }
            Verdict::Resume { confirmed, .. } => {
                if let Some((slot, _)) = marker {
                    tracing::info!("resuming at the backend marker, slot {slot}");
                }
                if !identity::feed_proven(config) {
                    tracing::warn!(
                        event = "feed_unproven",
                        "no load has shown that the backend reaches this node at feed_advertise with \
                         feed_listen: a backend that restarts could not be built"
                    );
                }
                confirmed
            }
            Verdict::Build { source, flush } => {
                if flush {
                    tracing::warn!(
                        event = "backend_rebuild",
                        ?marker,
                        run_id,
                        ?record,
                        ?source,
                        "rebuilding {reason}"
                    );
                }
                status.progressed();
                let clear = if flush { Clear::All } else { Clear::BesideKeys };
                if !sync_log(events).await {
                    // no flush, and no failed open either: `Drain::run_store` drops the store here
                    std::future::pending::<()>().await;
                }
                identity(true, proved).write(&config.wal_dir)?;
                let step = status.drain.step().await;
                applier.clear(clear).await?;
                status.drain.step_ends(step).await;
                if let (Some(points), Some(file)) = (&points, &file) {
                    // recorded and empty
                    points.hit(Failpoint::AfterInstallFlush);
                    if !Install::moves_the_log(file.file().meta(), events).await {
                        let why = "the log does not take the base file any more";
                        return Err(std::io::Error::other(why).into());
                    }
                }
                let loaded = load(config, &mut applier, file.as_ref(), timing).await;
                if let (Err(LoadError::Marker { .. }), Some(file)) = (&loaded, &file) {
                    sources.reject(file.file())?;
                }
                loaded.map_err(|error| match error {
                    LoadError::Applier(error) => error,
                    error => {
                        let next = file.as_ref().map(|file| file.file().meta().next);
                        let what = next.map_or("an empty dataset".into(), |next| {
                            format!("the base file of slot {next}")
                        });
                        std::io::Error::other(format!("load of {what}: {error}")).into()
                    }
                })?;
                if let Some(points) = &points {
                    points.hit(Failpoint::AfterInstallLoad);
                }
                status.rebuilds.add(flush.into());
                status.progressed();
                let entries = applier.restore_acl(acl.initial()).await?;
                status.acl_log_is(entries);
                true
            }
        };
        if answered(STEP_TIMEOUT, COLLISIONS.attach(&mut flagged))
            .await
            .is_err()
        {
            // a failed census can leave unread replies. keep the possible-user bits
            // and replace the flagged connection before admitting reads.
            COLLISIONS.uncertain();
            tracing::warn!("resident private key census was inconclusive");
            flagged = answered(STEP_TIMEOUT, flagged_again(addr, &run_id)).await?;
        }
        if let Verdict::Build { .. } = verdict {
            identity::prove_feed(config)?;
        }
        // even an equal record can be the result of a rename without a directory sync
        let lineage = if confirmed { lineage } else { proved };
        if needed || matches!(verdict, Verdict::Build { .. }) || lineage != proved {
            identity(false, lineage).write(&config.wal_dir)?;
        }
        applier.configure_reaps(config.apply_reaps, status.reap_stats.clone());
        status.needed_from.set(needed_from);
        let proven = identity::feed_proven(config);
        status.bases.change(|known| known.feed_proven = proven);
        // a store that begins there already goes on with its log
        let start = uses.filter(|source| runs != Some(source.first()));
        let start = start.map(|_| Start::at(file.as_mut()));
        Ok(Self::Online(Box::new(Backend {
            applier,
            reads,
            flagged,
            run_id,
            confirmed,
            needed_from,
            start,
        })))
    }
}

/// step 5 of a build (decisions C9, C10): the RDB of the file, whose bytes were all checked in this open, or
/// the own empty dataset of the backend. so the way from the backend to this node is proven before anything
/// depends on it
async fn load(
    config: &Config,
    applier: &mut Applier,
    file: Option<&Verified>,
    timing: Timing,
) -> Result<(), LoadError> {
    let nothing = match file {
        None => Some(rdb_of_nothing(applier, timing).await?),
        Some(_) => None,
    };
    let mut tried = false;
    loop {
        let lifecycle = &config.lifecycle;
        let feed = Feed::bind(&lifecycle.feed_listen, lifecycle.feed_advertise());
        let mut feed = feed.await.map_err(BackendError::from)?;
        if let Some(connect) = timing.feed_connect {
            feed.deadlines = LoadDeadlines {
                connect,
                ..feed.deadlines
            };
        }
        let loaded = if let Some(file) = file {
            let (rdb, end) = file.rdb_stream().map_err(BackendError::from)?;
            let marker = Expected::Marker(file.file().meta().marker);
            feed.load(applier, rdb, end, marker).await
        } else {
            let (rdb, end) = nothing.as_ref().expect("taken above");
            feed.load(applier, &rdb[..], *end, Expected::Empty).await
        };
        match loaded {
            Ok(loaded) => {
                tracing::info!(bytes = loaded.bytes, took = ?loaded.took, "backend loaded");
                return Ok(());
            }
            // it has changed nothing in the backend, and a SYN can be lost
            Err(error @ LoadError::NotConnected { .. }) if !tried => {
                tracing::warn!(event = "feed_unreachable", %error, "trying the load once more");
                tried = true;
            }
            Err(LoadError::NotEmpty(found)) if found.libraries > 0 => {
                let names = shown(applier.library_names().await?).join(", ");
                let error = LoadError::NotEmpty(found);
                let why = format!("load of an empty dataset: {error}, the libraries are {names}");
                return Err(BackendError::from(std::io::Error::other(why)).into());
            }
            Err(error) => return Err(error),
        }
    }
}

/// the RDB of a backend that was found empty or was cleared. without a hold, because nothing else writes
/// there
async fn rdb_of_nothing(
    applier: &mut Applier,
    timing: Timing,
) -> valkeyraft_backend::Result<(Vec<u8>, RdbEnd)> {
    let deadlines = Deadlines {
        fork: STEP_TIMEOUT,
        ..Deadlines::new(STEP_TIMEOUT)
    };
    let until = Instant::now() + STEP_TIMEOUT;
    loop {
        let mut rdb = Vec::new();
        let taken = async {
            let ready = Take::prepare(applier, deadlines).await?.connect().await?;
            let snapshot = ready.begin(applier).await?;
            snapshot
                .read(|piece| {
                    rdb.extend_from_slice(piece);
                    Ok(())
                })
                .await
        };
        match taken.await {
            Ok(end) => return Ok((rdb, end)),
            Err(TakeError::Applier(error)) => return Err(error),
            Err(error) if passes(&error) && Instant::now() < until => {
                tracing::info!(%error, "taking the empty dataset again");
                tokio::time::sleep(timing.retry_delay).await;
            }
            Err(error) => {
                return Err(
                    std::io::Error::other(format!("take of an empty dataset: {error}")).into(),
                );
            }
        }
    }
}

/// what the core holds, and what it says of these slots
async fn ask(events: &mpsc::UnboundedSender<StoreEvent>, slots: Vec<Slot>) -> CoreLog {
    given(question(events, slots)).await
}

fn question(
    events: &mpsc::UnboundedSender<StoreEvent>,
    slots: Vec<Slot>,
) -> oneshot::Receiver<CoreLog> {
    let (reply, answer) = oneshot::channel();
    let _ = events.send(StoreEvent::Look { slots, reply });
    answer
}

/// the answer of the actor. one that has left gives none, which is no error of the store: `Drain::run_store`
/// drops the store here
async fn given<T>(answer: oneshot::Receiver<T>) -> T {
    match answer.await {
        Ok(answer) => answer,
        Err(_) => std::future::pending().await,
    }
}

/// waits until the node has made its log durable, whatever its fsync policy is. an early slot is here before
/// its record is written, but the node answers this and `ask` at the end of a batch: what it delivered or said
/// before that is written then, so the sync covers every slot delivered here and every one that an open was
/// judged by. false: the actor has left
async fn sync_log(events: &mpsc::UnboundedSender<StoreEvent>) -> bool {
    let (done, synced) = oneshot::channel();
    events.send(StoreEvent::SyncLog(done)).is_ok() && synced.await.is_ok()
}

type RawReplies = Option<AppliedReplies>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureEvidence {
    Slot(Slot),
    Unlocated,
    Undispatched,
}

impl FailureEvidence {
    fn apply(error: &BackendError, slots: &Range<Slot>) -> Self {
        match error {
            BackendError::NeedsRebuildAt { slot, .. }
            | BackendError::UncertainApply {
                failed_slot: Some(slot),
                ..
            }
            | BackendError::Retryable {
                failed_slot: Some(slot),
                ..
            } => Self::Slot(*slot),
            BackendError::Retryable {
                failed_slot: None, ..
            } => Self::Undispatched,
            _ if slots.end - slots.start == 1 => Self::Slot(slots.start),
            _ => Self::Unlocated,
        }
    }
}

struct FailedWindow {
    slots: Range<Slot>,
    evidence: FailureEvidence,
    /// runs of all remaining entries must verify individually on the process that failed the batch
    verify_on: Option<String>,
    next_singleton: Slot,
}

impl FailedWindow {
    fn for_apply(
        error: &BackendError,
        slots: Range<Slot>,
        backend: &Backend,
        log: &History,
    ) -> Result<Self> {
        let mut slots = slots;
        let last_attempted = match error {
            BackendError::Retryable {
                last_attempted_slot,
                ..
            } => *last_attempted_slot,
            BackendError::UncertainApply {
                last_attempted_slot,
                ..
            } => Some(*last_attempted_slot),
            _ => None,
        };
        if let Some(last) = last_attempted {
            ensure!(
                slots.contains(&last),
                "last attempted slot {last} is outside {slots:?}"
            );
            slots.end = last + 1;
        }
        let evidence = FailureEvidence::apply(error, &slots);
        if let FailureEvidence::Slot(slot) = evidence {
            ensure!(
                slots.contains(&slot),
                "failed slot {slot} is outside {slots:?}"
            );
        }
        let items = log.range(slots.clone());
        let batched = attempted_batch(evidence, &backend.applier, items);
        Ok(Self::new(slots, evidence, batched, &backend.run_id))
    }

    fn new(slots: Range<Slot>, evidence: FailureEvidence, batched: bool, run_id: &str) -> Self {
        Self {
            next_singleton: slots.start,
            slots,
            evidence,
            verify_on: batched.then(|| run_id.to_string()),
        }
    }

    fn verified_singleton(&mut self, slot: Slot) -> bool {
        if self.verify_on.is_none() || self.next_singleton != slot {
            return false;
        }
        self.next_singleton += 1;
        if self.next_singleton == self.slots.end {
            self.verify_on = None;
            return true;
        }
        false
    }
}

/// what the backend of a node that waits said last. only a change is logged, and a long load
enum Heard {
    Answer,
    Nothing,
    Loading { since: Instant, logged: Instant },
}

/// how the first attempt of a batch ended. the slots that it verified are told by then
enum Attempt {
    Whole,
    /// the log holds something else at the marker where the backend was resumed. nothing was applied
    Contradicted,
    /// the backend did not verify these slots
    Failed(FailedWindow),
    /// it has applied each slot, and a connection ended in what an ACL write asks for after that
    Cut(BackendError),
}

struct Store {
    config: Config,
    timing: Timing,
    backend: Local,
    /// from the start on, while the store runs a backend. while it waits it has no start and no log, and the
    /// node gives it no slot
    log: History,
    started: bool,
    /// the node gave its log once more, and every slot that it had sent before lies below this one
    fresh: Slot,
    /// what the core held at the first open, to be applied like what comes later
    given: Vec<Delivery>,
    /// the node knows every slot below this one to be applied
    reported: Slot,
    touches: TouchTable,
    /// the table as it was at the start of the log: a recovery certifies the log again from here. no
    /// verdict may depend on where the log begins
    touches_at_start: TouchTable,
    events: mpsc::UnboundedSender<StoreEvent>,
    points: Arc<Failpoints>,
    /// recovery generation: a pinned connection closes once it changes (B4)
    pins: tokio::sync::watch::Sender<u64>,
    pin_slots: Arc<Semaphore>,
    acl: Arc<Acl>,
    scanner: Option<Arc<Lease>>,
    hints: Arc<Hints>,
    heard: Heard,
    /// set aside while the backend loads its dataset
    recovery: Option<Recovery>,
    batching: Batching,
    status: Arc<Status>,
    /// the process and its contradicted marker that are noted for the operator already
    noted: Option<(String, (Slot, u64))>,
    /// a recovery gives it up, and so does the end of the store
    taking: Option<Taking>,
    take_turn: Arc<Semaphore>,
    schedule: Schedule,
    /// for the next open
    install: Option<Install>,
    /// an install has ended the sessions, and what they asked for can still be in the queue
    sessions_ended: bool,
}

/// `serve` for a test that has no use for the rest
#[cfg(test)]
pub(crate) async fn run(
    config: Config,
    mut req: mpsc::UnboundedReceiver<StoreRequest>,
    events: mpsc::UnboundedSender<StoreEvent>,
    points: Arc<Failpoints>,
    acl: Arc<Acl>,
    hints: Arc<Hints>,
    status: Arc<Status>,
) -> Result<()> {
    let store = serve(config, &mut req, events, points, acl, hints, status, TIMING);
    store.await.map(drop)
}

/// the queue belongs to the caller: it can outlive the store
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve(
    config: Config,
    req: &mut mpsc::UnboundedReceiver<StoreRequest>,
    events: mpsc::UnboundedSender<StoreEvent>,
    points: Arc<Failpoints>,
    acl: Arc<Acl>,
    hints: Arc<Hints>,
    status: Arc<Status>,
    timing: Timing,
) -> Result<End> {
    let (backend, node, drains) = (config.backend_addr.clone(), events.clone(), status.clone());
    let proven = identity::feed_proven(&config);
    status.bases.change(|known| known.feed_proven = proven);
    let store = Store::open(config, events, points, acl, hints, status, timing);
    let work = async { take_requests(store.await?, req).await };
    let end = drains.drain.run_store(node.closed(), work).await?;
    if end == End::Done {
        check_marker(&backend, &drains).await;
        drains.drain.store_ends();
    }
    Ok(end)
}

async fn take_requests(
    mut store: Store,
    req: &mut mpsc::UnboundedReceiver<StoreRequest>,
) -> Result<()> {
    let mut check = interval(store.timing.waiting_check);
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // only this loop may use the read pool. it cannot start a read during validation or replay.
    let mut remaining = std::mem::take(&mut store.given).into_iter();
    let mut deferred_read = None;
    loop {
        if remaining.len() == 0 {
            remaining = Vec::new().into_iter();
            let next_take = store.take_by_itself();
            let next = match deferred_read.take() {
                Some(read) => Some(read),
                None => tokio::select! {
                    request = req.recv() => request,
                    _ = check.tick(), if !matches!(store.backend, Local::Online(_)) => {
                        store.check_waiting().await?;
                        // requests get their turn after a check that took longer than the interval
                        check.reset();
                        continue;
                    }
                    () = store.acl.backend_moved() => {
                        store.send(StoreEvent::Recovering);
                        let why = "a password check reached another process than the applier";
                        store.recover_read(BackendError::Backend(why.into())).await?;
                        continue;
                    }
                    () = at(next_take) => continue,
                    due = due(&mut store.taking) => {
                        let aside = store.take_goes_on(due, req).await?;
                        remaining = aside.deliveries.into_iter();
                        deferred_read = aside.request;
                        continue;
                    }
                },
            };
            if store.sessions_ended && next.as_ref().is_some_and(StoreRequest::is_of_a_session) {
                // its session has ended, and it would run on the new data
                if let Some(StoreRequest::Take(_, reply)) = next {
                    drop(reply.send(error_reply(GIVEN_UP)));
                }
                continue;
            }
            match next {
                Some(StoreRequest::Apply(deliveries)) => remaining = deliveries.into_iter(),
                Some(StoreRequest::Read {
                    db,
                    resp3,
                    argv,
                    reply,
                }) => {
                    store.read(db, resp3, argv, reply).await?;
                    continue;
                }
                Some(StoreRequest::Reads { db, batch }) => {
                    store.read_all(db, batch).await?;
                    continue;
                }
                Some(StoreRequest::Watch { db, keys, reply }) => {
                    store.watch(db, keys, reply).await?;
                    continue;
                }
                Some(StoreRequest::Broken { watch, reply }) => {
                    // the entry that is proposed next has no earlier time, unless the clock steps back:
                    // then a transaction that runs goes without candidates
                    let t_eff = store.log.t_eff().max(wall_ms());
                    // a client that has gone needs no answer
                    let _ = reply.send(store.touches.breaks(&watch, t_eff));
                    continue;
                }
                Some(StoreRequest::Fence {
                    open,
                    script,
                    read_generation,
                    reply,
                }) => {
                    store.fence(open, script, read_generation, reply).await?;
                    continue;
                }
                Some(StoreRequest::Redirect { target, reply }) => {
                    store.redirect(target, reply).await?;
                    continue;
                }
                Some(StoreRequest::Scanner { reader, reply }) => {
                    store.lease_scanner(reader, reply).await?;
                    continue;
                }
                Some(StoreRequest::Take(to, reply)) => {
                    store.take(to, reply);
                    continue;
                }
                Some(StoreRequest::TakeForPeer { lowest, reply }) => {
                    // a peer that has gone needs no answer
                    let _ = reply.send(store.take_for_a_peer(lowest));
                    continue;
                }
                Some(StoreRequest::LookAtFiles) => {
                    store.look_at_files();
                    continue;
                }
                Some(StoreRequest::Stands(reply)) => {
                    let _ = reply.send(store.stands());
                    continue;
                }
                Some(StoreRequest::Install { file, fit, reply }) => {
                    let taken = store.use_file(file, fit).await?;
                    // an attempt that has ended needs no answer
                    let _ = reply.send(taken);
                    continue;
                }
                Some(StoreRequest::SessionsEnded) => {
                    store.sessions_ended = false;
                    continue;
                }
                None => break,
            }
        }

        let mut batch: Vec<_> = remaining.by_ref().take(MAX_BATCH_DELIVERIES).collect();
        // after a hold a request can wait already: what comes now is behind it
        while deferred_read.is_none() && batch.len() < MAX_BATCH_DELIVERIES {
            match req.try_recv() {
                Ok(StoreRequest::Apply(deliveries)) => {
                    remaining = deliveries.into_iter();
                    batch.extend(remaining.by_ref().take(MAX_BATCH_DELIVERIES - batch.len()));
                }
                Ok(read) => {
                    deferred_read = Some(read);
                    break;
                }
                Err(_) => break,
            }
        }
        store.deliver(batch).await?;
    }
    Ok(())
}

async fn at(time: Option<Instant>) {
    match time {
        Some(time) => tokio::time::sleep_until(time).await,
        None => std::future::pending().await,
    }
}

/// S5 of a stop with a batch whose end is not known, because its connection broke: a new open cuts off
/// what the old one still holds (A9) and reads the marker, and changes nothing. a marker that is pending,
/// or no answer, leaves the doubt and forces the stop. the drain keeps the time
async fn check_marker(backend: &str, status: &Status) {
    let drain = &status.drain;
    if !drain.marker_in_doubt() {
        return;
    }
    match Applier::inspect(backend, status.allow_insecure.contains("backend")).await {
        Ok((_, None)) => drain.marker_doubt(false),
        Ok((_, Some(reason))) => tracing::warn!(%reason, "the stop leaves a backend to rebuild"),
        Err(error) => tracing::warn!(%error, "the stop cannot read the marker of the backend"),
    }
}

impl Store {
    async fn open(
        config: Config,
        events: mpsc::UnboundedSender<StoreEvent>,
        points: Arc<Failpoints>,
        acl: Arc<Acl>,
        hints: Arc<Hints>,
        status: Arc<Status>,
        timing: Timing,
    ) -> Result<Store> {
        crate::backup::remove_parts(&config);
        let mut recovery = Recovery::new(false, 0);
        let mut patient = false;
        let backend = loop {
            let opened = Local::open(
                &config,
                &mut patient,
                false,
                None,
                &acl,
                None,
                &events,
                timing,
                &status,
            );
            match opened.await {
                // it has seen a load, so it has the budget of a running node
                Err(error) if patient => {
                    status.backend_failed(&error);
                    recovery.open_failed(error).context("open local backend")?;
                }
                opened => break opened.context("open local backend")?,
            };
            tokio::time::sleep(timing.retry_delay).await;
        };
        let mut store = Store {
            config,
            timing,
            backend,
            log: History::new(0, 0),
            started: false,
            fresh: 0,
            given: Vec::new(),
            reported: 0,
            touches: TouchTable::default(),
            touches_at_start: TouchTable::default(),
            events,
            points,
            pins: tokio::sync::watch::Sender::new(0),
            pin_slots: Arc::new(Semaphore::new(MAX_PINNED)),
            acl,
            scanner: None,
            hints,
            noted: None,
            heard: Heard::Answer,
            recovery: None,
            batching: Batching::default(),
            status,
            taking: None,
            take_turn: Arc::new(Semaphore::new(1)),
            schedule: Schedule::default(),
            install: None,
            sessions_ended: false,
        };
        store.status.rebuild_ends();
        if let Local::Online(backend) = &mut store.backend {
            let start = backend.start.take().expect("the first open names a start");
            store.hints.open(&backend.run_id);
            store.acl.verified(Some(&backend.run_id));
            store.given = store.begin(start).await;
        }
        if let Local::Loading(run_id) = &store.backend {
            // the first check can meet another process already
            recovery.met_loading(run_id.clone())?;
            store.recovery = Some(recovery);
            store.loads();
        }
        store.online();
        Ok(store)
    }

    /// the log begins here from now on, and the node gives it again from there: these are the slots
    async fn begin(&mut self, start: Start) -> Vec<Delivery> {
        let Start {
            next,
            t_eff,
            touches,
        } = start;
        let (log, answer) = oneshot::channel();
        self.send(StoreEvent::Started { next, t_eff, log });
        let deliveries = given(answer).await;
        tracing::info!(next, t_eff, "the store begins");
        self.started = true;
        self.log = History::new(next, t_eff);
        self.touches.copy_from(&touches);
        self.touches_at_start = touches;
        self.reported = self.reported.max(next);
        self.status.applied_below(self.reported);
        deliveries
    }

    /// the store runs no backend any more: until an open finds one it has no start, no log and no table
    fn end(&mut self, backend: Local) {
        self.backend = backend;
        self.started = false;
        self.log = History::new(0, 0);
        self.touches = TouchTable::default();
        self.touches_at_start = TouchTable::default();
        self.send(StoreEvent::Waiting);
    }

    /// drops the items below this slot, which has to lie at or below the applied index + 1. `touches` is the
    /// table as it was there. neither the backend nor the present table changes. returns what nobody needs
    fn cut(&mut self, to: Slot, touches: TouchTable) -> Result<(Vec<Logged>, TouchTable)> {
        ensure!(
            to <= self.reported,
            "cut at slot {to} above the applied slots, the next one is {}",
            self.reported,
        );
        let dropped = self.log.cut(to)?;
        let before = std::mem::replace(&mut self.touches_at_start, touches);
        Ok((dropped, before))
    }

    /// an actor that has left hears nothing. that is no error of the store, and `Drain::run_store` ends it
    fn send(&self, event: StoreEvent) {
        if matches!(event, StoreEvent::Recovering) {
            // before any recovery step: no pinned connection may see a replay (section 10), and
            // none of this backend process counts as open once another one may have its place
            self.acl.subscribers.close_all();
            self.pins.send_modify(|generation| *generation += 1);
            self.acl.subscribers.clear_idle_pins();
            self.hints.close();
            self.acl.verified(None);
            self.status.recovering();
        }
        let _ = self.events.send(event);
    }

    /// applies a batch, cut at its limit in bytes and around an ACL write that can close a subscriber
    /// of this node
    async fn deliver(&mut self, batch: Vec<Delivery>) -> Result<()> {
        let mut together = Vec::new();
        let mut bytes = 0;
        for delivery in batch {
            let len = encoded_len(&delivery.value);
            if bytes + len > MAX_BATCH_BYTES {
                self.apply(std::mem::take(&mut together)).await?;
            }
            if together.is_empty() {
                bytes = 0;
            }
            bytes += len;
            let subscribers = &self.acl.subscribers;
            let revokes_channels = AclWrite::of(&delivery.value)
                .is_some_and(|write| !write.concerns(subscribers).is_empty());
            let revokes_monitors = writes_acl(&delivery.value) && subscribers.has_monitors();
            if revokes_channels
                || revokes_monitors
                || delivery.registration.is_some()
                || valkeyraft_proto::script::in_value(&delivery.value)
            {
                self.apply(std::mem::take(&mut together)).await?;
                self.apply(vec![delivery]).await?;
            } else {
                together.push(delivery);
                if self.batching.active() {
                    self.apply(std::mem::take(&mut together)).await?;
                }
            }
        }
        self.apply(together).await
    }

    /// applies entries in order
    async fn apply(&mut self, deliveries: Vec<Delivery>) -> Result<()> {
        for delivery in deliveries {
            // the node gives it again with the log of a start, or did so already
            if !self.started || delivery.slot < self.fresh {
                if let Some(registration) = delivery.registration {
                    registration.fail();
                }
                continue;
            }
            self.log.push(delivery)?;
        }
        if !self.started {
            return Ok(());
        }
        // the replies went out in the attempt, or nobody has them: a recovery tells the slots that are left
        match self.attempt().await? {
            Attempt::Whole => Ok(()),
            Attempt::Contradicted => self.reopen().await,
            Attempt::Failed(window) => self.recover_rest(Recovery::after(window, false)).await,
            Attempt::Cut(error) => self.recover_read(error).await,
        }
    }

    /// applies the slots that the node was not told of. it owns their replies: each slot that the backend has
    /// verified is told in here, once and with its reply, whatever ends the attempt after that. so it calls no
    /// recovery, which tells the slots that it finds and has no reply for them. a stop can drop it behind the
    /// batch in hand: no client waits any more, and the next life finds the slots at the marker
    async fn attempt(&mut self) -> Result<Attempt> {
        let (start, end) = (self.reported, self.log.next());
        if start == end {
            return Ok(Attempt::Whole);
        }
        // a mark goes out with the first application or not at all
        let boundaries: Vec<_> = self
            .log
            .range_mut(start..end)
            .iter_mut()
            .map(|item| item.delivery.boundary.take())
            .collect();
        let Local::Online(backend) = &mut self.backend else {
            unreachable!("a log without a backend");
        };
        // the slot of the marker can arrive after the backend was resumed. up to there the applier skips
        // every slot, and nothing above it is applied before the log agrees
        if !backend.confirmed {
            let marker = backend.applier.marker().expect("resumed at a marker");
            match self.log.answer(marker) {
                Answer::Agrees => {
                    backend.confirmed = true;
                    let confirmed = &self.status.backend_confirmed;
                    confirmed.store(true, Ordering::Release);
                }
                Answer::NotReached => {}
                Answer::Contradicts | Answer::BelowStart => {
                    self.send(StoreEvent::Recovering);
                    fail_registrations(self.log.range_mut(start..end));
                    return Ok(Attempt::Contradicted);
                }
            }
        }

        let acl_change = self
            .log
            .range(start..end)
            .iter()
            .any(|item| writes_acl(&item.delivery.value));
        let subscribers = self.acl.subscribers.clone();
        // local lines cannot pass an ACL change until its monitor permissions are enforced.
        let _monitor_gate = if acl_change {
            Some(subscribers.monitor_gate.write().await)
        } else {
            None
        };
        let revoked_channels = match self.log.range(start..end) {
            [item] => AclWrite::of(&item.delivery.value)
                .filter(|write| !write.concerns(&subscribers).is_empty()),
            _ => None,
        };
        let before = match &revoked_channels {
            Some(write) => backend.before(write).await,
            None => Ok(None),
        };
        let certification = certify(
            &mut self.touches,
            &mut backend.applier,
            self.log.range_mut(start..end),
        )
        .await;
        let first = &mut self.log.range_mut(start..end)[0];
        let registration = first.delivery.registration.take();
        let registration = registration.filter(|_| !first.watch_aborted);
        let read_deadline = Instant::now() + PIN_TIMEOUT;
        let prepare_registration = async || {
            if let Some(registration) = &registration
                && registration.before_apply(read_deadline).await.is_err()
            {
                registration.fail();
            }
        };
        if certification.is_ok() && !valkeyraft_proto::script::in_value(&first.delivery.value) {
            prepare_registration().await;
        }

        let batch = self.log.range(start..end);
        let mut replies = vec![None; batch.len()];
        let ran;
        // claimed only now: a wait or a recovery, which closes every pinned connection first, sends none
        let boundaries: Vec<_> = boundaries
            .into_iter()
            .zip(batch)
            .map(|(boundary, item)| {
                boundary.filter(|boundary| {
                    certification.is_ok()
                        && (valkeyraft_proto::script::in_value(&item.delivery.value)
                            || boundary.claim())
                })
            })
            .collect();
        let status = self.status.clone();
        let mut step = Some(status.drain.step().await);
        let sent = Instant::now();
        let result = match certification {
            Ok(()) => {
                status.drain.marker_doubt(true);
                apply(
                    &mut backend.applier,
                    batch,
                    Some(&boundaries),
                    prepare_registration,
                )
                .await
            }
            Err(error) => Err(error),
        };
        // the reply is verified. what follows is dropped at a stop, the registration of the reads too: nobody
        // reads through a pin any more
        if result.is_ok() {
            status.drain.marker_doubt(false);
            status.drain.step_ends(step.take()).await;
        }
        let verified: &[ApplyOutcome] = match &result {
            Ok(outcomes)
            | Err(BackendError::UnsupportedApply {
                applied: outcomes, ..
            }) => outcomes,
            Err(_) => &[],
        };
        let monitor_ran: Vec<_> = verified
            .iter()
            .map(|outcome| matches!(outcome, ApplyOutcome::Applied { .. }))
            .collect();
        let recovering = result.is_err();
        let mut script_hashes = Vec::new();
        if let Some(registration) = &registration
            && (recovering
                || (!registration.failed()
                    && matches!(verified.first(), Some(ApplyOutcome::Applied { .. }))
                    && registration.register(read_deadline).await.is_err()))
        {
            registration.fail();
        }
        match result {
            Ok(mut outcomes) => {
                ensure!(outcomes.len() == replies.len(), "missing backend outcomes");
                self.status.apply.observe(sent.elapsed());
                self.status.progressed();
                self.observe_batch(&outcomes);
                for outcome in &mut outcomes {
                    if let ApplyOutcome::Applied {
                        script_hashes: hashes,
                        ..
                    } = outcome
                        && !hashes.is_empty()
                    {
                        script_hashes = std::mem::take(hashes);
                    }
                }
                finish_marks(&boundaries, &outcomes);
                ran = matches!(
                    outcomes.last(),
                    Some(ApplyOutcome::Applied {
                        acl: Some(AclMutationOutcome::Ok | AclMutationOutcome::Deleted(_)),
                        ..
                    })
                );
                self.record(start, &mut replies, outcomes, true)?;
            }
            Err(BackendError::UnsupportedApply {
                slot,
                command,
                reason,
                applied,
            }) => {
                let verified = applied.len();
                let refused = start + verified as Slot;
                ensure!(
                    refused < end && slot == refused,
                    "unsupported apply at unexpected slot {slot}: {reason}"
                );
                finish_marks(&boundaries, &applied);
                let error = BackendError::UnsupportedApply {
                    slot,
                    command,
                    reason,
                    applied: Vec::new(),
                };
                if verified != 0 {
                    let monitor_output = if !acl_change && subscribers.has_monitors() {
                        Some(subscribers.monitor_gate.read().await)
                    } else {
                        None
                    };
                    self.monitor_applied(start, &monitor_ran, &[]);
                    drop(monitor_output);
                    // whatever goes wrong from here on, the error of the apply ends the node
                    let told = self
                        .record(start, &mut replies, applied, false)
                        .and_then(|()| {
                            replies.truncate(verified);
                            self.report(replies, false)
                        });
                    if let Err(error) = told {
                        tracing::warn!(%error, "the slots before an unsupported entry are not reported");
                    }
                    // let the node handle the acknowledged outcomes before stopping this worker. from S5
                    // on no client waits for one
                    let mut states = status.drain.states();
                    tokio::select! {
                        () = reached(&mut states, State::StoreStop) => {}
                        _ = sync_log(&self.events) => {}
                    }
                }
                return Err(error.into());
            }
            Err(mut error) => {
                let applied = match &mut error {
                    BackendError::Retryable { applied, .. }
                    | BackendError::UncertainApply { applied, .. } => std::mem::take(applied),
                    _ => Vec::new(),
                };
                let failed_at = start + applied.len() as Slot;
                ensure!(
                    failed_at < end,
                    "a failed apply batch has no unverified slot"
                );
                let failed = FailedWindow::for_apply(&error, failed_at..end, backend, &self.log)?;
                if failed_a_batch(&error, &applied, &failed.slots) {
                    self.batching.interrupt_batch_streak();
                }
                self.send(StoreEvent::Recovering);
                tracing::warn!(first_slot = start, %error, "apply needs recovery");
                self.record(start, &mut replies, applied, false)?;
                replies.truncate((failed_at - start) as usize);
                self.report(replies, false)?;
                status.drain.step_ends(step).await;
                return Ok(Attempt::Failed(failed));
            }
        }
        let mut cut = None;
        if acl_change && let Local::Online(backend) = &mut self.backend {
            let revoked = async {
                let before = before?;
                if let Some(write) = revoked_channels
                    && ran
                {
                    backend.revoke(&subscribers, &write, before).await?;
                }
                backend.revoke_monitors(&subscribers).await
            };
            if let Err(error) = revoked.await {
                // it closes every subscriber and monitor, so those from which the write took a permission too
                self.send(StoreEvent::Recovering);
                cut = Some(error);
            }
        }
        let _monitor_output = if !acl_change && subscribers.has_monitors() {
            Some(subscribers.monitor_gate.read().await)
        } else {
            None
        };
        self.monitor_applied(start, &monitor_ran, &script_hashes);
        self.report(replies, false)?;
        Ok(cut.map_or(Attempt::Whole, Attempt::Cut))
    }

    fn observe_batch(&mut self, outcomes: &[ApplyOutcome]) {
        if self.batching.observe(outcomes) {
            tracing::warn!("single-entry stretch complete, trying batches again");
            self.send(StoreEvent::BatchFallback(false));
        }
    }

    fn monitor_applied(&self, start: Slot, ran: &[bool], script_hashes: &[(usize, Bytes)]) {
        let subscribers = &self.acl.subscribers;
        if !subscribers.has_monitors() {
            return;
        }
        let items = self.log.range(start..self.log.next());
        for (item, ran) in items.iter().zip(ran) {
            if *ran
                && !item.watch_aborted
                && let Value::Entry(entry) = &item.delivery.value
                && entry.id.origin != self.config.node_id
            {
                let origin = entry.id.origin;
                let origins = subscribers.origins.lock().expect("no panic");
                let known = origins.get(&origin).filter(|addr| !addr.is_empty());
                let source = known.map_or_else(|| format!("node-{origin}"), String::clone);
                drop(origins);
                let mut db = entry.db;
                let scripting = valkeyraft_proto::script::in_value(&item.delivery.value);
                let mut hashes = script_hashes.iter().peekable();
                let monitored = entry.cmds.iter().enumerate().filter_map(|(position, argv)| {
                    if valkeyraft_cmd::unused_reply(argv) == valkeyraft_cmd::UnusedReply::Skip {
                        return None;
                    }
                    if let [select, value] = &argv[..]
                        && select.eq_ignore_ascii_case(b"select")
                        && let Some(selected) = valkeyraft_cmd::parse_i64(value)
                            .and_then(|selected| u8::try_from(selected).ok())
                    {
                        db = selected;
                    }
                    // Keep the remote ACL audit event. The shared renderer redacts its payload.
                    let acl_audit = db == STATE_DB
                        && matches!(&argv[..], [command, key, ..]
                            if command.eq_ignore_ascii_case(b"rpush") && key.as_ref() == ACL_LOG_KEY.as_bytes());
                    if scripting
                        && let Some((_, sha)) = hashes.next_if(|(at, _)| *at == position)
                    {
                        return Some((db, Cow::Owned(crate::monitor::applied_script(argv, sha))));
                    }
                    ((db < STATE_DB || acl_audit)
                        && !valkeyraft_cmd::script::is_prepared_lookup(argv)
                        && crate::monitor::native(argv))
                        .then_some((db, Cow::Borrowed(argv.as_slice())))
                });
                subscribers.monitor_lines(source, monitored);
            }
        }
    }

    /// tells the node that the next verified slots are applied, with their replies
    fn report(&mut self, replies: Vec<RawReplies>, reopened: bool) -> Result<()> {
        let start = self.reported;
        let end = start + replies.len() as Slot;
        ensure!(
            end <= self.log.next(),
            "reported more outcomes than logged entries"
        );
        self.reported = end;
        self.status.applied_below(end);
        let items = self.log.range(start..end);
        // first application of these slots: a session of a deleted user is closed even if the
        // user is created again later; replays during recovery mark nothing
        self.acl.deleted(
            items
                .iter()
                .filter(|item| !item.watch_aborted)
                .flat_map(|item| deleted_users(&item.delivery.value))
                .collect(),
        );
        // before any reply: the origin's next command sees the new ACL (B6)
        if reopened || items.iter().any(|item| writes_acl(&item.delivery.value)) {
            self.acl.changed();
        }
        let mut kinds = [0; 4];
        for (item, replies) in items.iter().zip(replies) {
            if let Value::Entry(entry) = &item.delivery.value {
                kinds[entry.kind as usize] += 1;
            }
            let id = match &item.delivery.value {
                Value::Entry(entry) if entry.id.origin == self.config.node_id => Some(entry.id),
                _ => None,
            };
            let replies = if item.watch_aborted {
                Some(AppliedReplies::WatchAborted)
            } else {
                replies
            };
            self.send(StoreEvent::Applied {
                slot: item.delivery.slot,
                id,
                replies,
                t_eff: item.t_eff,
            });
        }
        for (counter, count) in self.status.entries.iter().zip(kinds) {
            counter.add(count);
        }
        Ok(())
    }

    /// the backend is open and holds every reported slot
    fn online(&self) {
        let Local::Online(backend) = &self.backend else {
            return;
        };
        let confirmed = &self.status.backend_confirmed;
        confirmed.store(backend.confirmed, Ordering::Release);
        self.acl.changed();
        self.send(StoreEvent::Online {
            marker: backend.applier.marker().map(|(slot, _)| slot),
        });
    }

    /// after a recovery, which can have found slots in the log that nobody was told of
    fn report_rest(&mut self) -> Result<()> {
        let unreported = self.log.range(self.reported..self.log.next()).len();
        self.report(vec![None; unreported], true)
    }

    /// opens the backend again, whatever process answers now
    async fn reopen(&mut self) -> Result<()> {
        let end = self.log.next().max(self.reported);
        let recovery = self.recovery.take();
        let recovery = recovery.unwrap_or_else(|| Recovery::new(false, end));
        if self.recover(recovery).await? {
            self.report_rest()?;
            self.online();
        }
        Ok(())
    }

    /// what is at the address of the backend the node waits for
    async fn look(&mut self) -> valkeyraft_backend::Result<Look> {
        // the store takes nothing in meanwhile, and a process can accept and never answer
        let seen = answered(self.timing.step_timeout, look(&self.config.backend_addr)).await;
        match &seen {
            Ok(_) => {}
            Err(BackendError::Loading) => self.loads(),
            Err(error) => self.no_answer(error),
        }
        seen
    }

    /// the backend the node waits for gave no marker, or went silent during an open. only the first
    /// time is logged, and the return of the answers
    fn no_answer(&mut self, error: &BackendError) {
        self.status.backend_failed(error);
        match std::mem::replace(&mut self.heard, Heard::Nothing) {
            Heard::Nothing => return,
            Heard::Loading { .. } => self.send(StoreEvent::Loading(false)),
            Heard::Answer => {}
        }
        let backend = &self.config.backend_addr;
        tracing::warn!(backend, %error, "no answer from the backend the node waits for");
    }

    fn answers(&mut self) {
        let backend = &self.config.backend_addr;
        match std::mem::replace(&mut self.heard, Heard::Answer) {
            Heard::Answer => {}
            Heard::Nothing => {
                tracing::info!(backend, "the backend the node waits for answers again");
            }
            Heard::Loading { since, .. } => {
                let seconds = since.elapsed().as_secs();
                tracing::info!(backend, seconds, "the backend has loaded its dataset");
                self.send(StoreEvent::Loading(false));
            }
        }
    }

    /// the backend answered that it loads its dataset, which can take any time (decisions A9)
    fn loads(&mut self) {
        self.status.backend_failed(&BackendError::Loading);
        let backend = &self.config.backend_addr;
        let now = Instant::now();
        if let Heard::Loading { since, logged } = &mut self.heard {
            if now - *logged >= LOADING_LOG {
                *logged = now;
                let seconds = (now - *since).as_secs();
                tracing::info!(backend, seconds, "the backend still loads its dataset");
            }
            return;
        }
        tracing::warn!(
            backend,
            "the backend loads its dataset: LOADING until that is over"
        );
        self.heard = Heard::Loading {
            since: now,
            logged: now,
        };
        self.send(StoreEvent::Loading(true));
    }

    /// the log holds the marker now, a base file came, the backend was emptied, or another process answers,
    /// with a marker of its own or none
    async fn check_waiting(&mut self) -> Result<()> {
        let kept = match &self.backend {
            Local::Online(_) => return Ok(()),
            // an open asks first whether the process still loads
            Local::Loading(_) => return self.reopen().await,
            Local::Waiting(kept) => Some(*kept),
            Local::Foreign(_) => None,
        };
        let Ok(mut seen) = self.look().await else {
            // nothing is served meanwhile, so the node can wait for an answer
            return Ok(());
        };
        let no_file = kept.is_some_and(|kept| kept.why == Why::NoBaseFile);
        match &seen.marker {
            // an open would come to the same end, but it cuts off an applier that writes there (a
            // wrong backend_addr)
            &Ok(Some(marker)) => {
                let known = kept.filter(|kept| {
                    // for ever. every other answer can change with the log or with a file
                    kept.marker == Some(marker) && kept.why == Why::Contradicted
                });
                let why = match known {
                    Some(kept) => kept.why,
                    None => match self.judge(&mut seen, no_file).await {
                        Some((Verdict::Keep(Why::ForeignData), _)) => {
                            self.answers();
                            let Local::Foreign(foreign) = &self.backend else {
                                // the open counts the keys and reads the names of the libraries
                                return self.reopen().await;
                            };
                            foreign.show(&self.status);
                            return Ok(());
                        }
                        Some((Verdict::Keep(why), until)) => {
                            let marker = Some(marker);
                            let now = Kept { marker, why };
                            if kept != Some(now) {
                                let (backend, event) = (&self.config.backend_addr, now.event());
                                tracing::warn!(event, backend, "keeping the backend: {until}");
                                self.backend = Local::Waiting(now);
                            }
                            why
                        }
                        Some(_) => return self.reopen().await,
                        None => return Ok(()),
                    },
                };
                self.answers();
                let marker = Some(marker);
                Kept { marker, why }.show(&self.status);
                self.contradicted(&mut seen, why).await;
                Ok(())
            }
            _ if no_file => {
                // whatever it holds, what is missing is a file to build it from
                if matches!(
                    self.judge(&mut seen, no_file).await,
                    Some((Verdict::Build { .. }, _))
                ) {
                    return self.reopen().await;
                }
                self.answers();
                self.status.no_base_file();
                Ok(())
            }
            // another applier writes there
            Err(why) if kept.is_some() => {
                self.no_answer(&BackendError::Backend(why.clone()));
                Ok(())
            }
            // data that prove nothing, still: the same reason to open nothing
            _ if kept.is_none() && seen.contents.as_ref().is_some_and(|c| !c.is_empty()) => {
                self.answers();
                let contents = seen.contents.take().expect("checked above");
                let foreign = ForeignData::new(contents, std::mem::take(&mut seen.libraries));
                // also after a check without an answer, whose error is shown by now
                foreign.show(&self.status);
                if !matches!(&self.backend, Local::Foreign(known) if *known == foreign) {
                    foreign.tell(&self.config.backend_addr);
                    self.backend = Local::Foreign(foreign);
                }
                Ok(())
            }
            _ => self.reopen().await,
        }
    }

    /// what the table says of such a backend in this process, or in one that no record names, and until when it
    /// is kept. none: the backend or disk gave no answer, so the next check asks again.
    /// no file is read as a whole here:
    /// what a file permits is a new open, which reads it
    async fn judge(&mut self, seen: &mut Look, no_file: bool) -> Option<(Verdict, String)> {
        // without a verified marker the check only asks whether there is a source for a build
        let marker = seen.marker.as_ref().ok().copied().flatten();
        let held = marker.map_or(Held::Empty, Held::Verified);
        let core = ask(&self.events, Vec::new()).await;
        // A file can be a start below the marker of this process (row 2). After a recovery
        // the record also tells whether the marker belongs to the present lineage.
        let prior = core
            .bases
            .as_ref()
            .is_some_and(|(dir, _)| !dir.prior.is_empty());
        let run_id = if marker.is_some() && (no_file || prior) {
            match answered(self.timing.step_timeout, seen.run_id()).await {
                Ok(id) => Some(id),
                Err(error) => {
                    self.no_answer(&error);
                    return None;
                }
            }
        } else {
            None
        };
        let ahead = marker.is_some_and(|(slot, _)| slot >= core.cursor);
        let sources = if ahead && run_id.is_none() {
            // most checks end here, without a look at the disk
            Sources {
                core,
                bases: None,
                files: Vec::new(),
                checked: Vec::new(),
            }
        } else {
            match Sources::of(&self.config, &self.events, marker).await {
                Ok(sources) => sources,
                Err(error) => {
                    crate::log::limited!(warn, None, %error, "the base files are not judged");
                    return None;
                }
            }
        };
        let record = match run_id {
            None => None,
            Some(run_id) => match Record::load(&self.config.wal_dir) {
                Ok(record) => record.filter(|r| r.run_id == run_id),
                Err(error) => {
                    crate::log::limited!(warn, None, %error, "the backend is not judged");
                    return None;
                }
            },
        };
        // Only a missing file can let row 2 resume before the log catches up. A check
        // does not prove that an unreadable ACL log has become readable.
        let verdict = sources
            .judge(held, record.as_ref(), !ahead || no_file)
            .verdict;
        let why = match verdict {
            Verdict::Keep(why) if why != Why::ForeignData => why,
            _ => return Some((verdict, String::new())),
        };
        Some((verdict, sources.waits_for(Kept { marker, why })))
    }

    /// notes for the operator that the log holds something else at the marker of the process that was seen
    async fn contradicted(&mut self, seen: &mut Look, why: Why) {
        let (&Ok(Some(marker)), Why::Contradicted) = (&seen.marker, why) else {
            return;
        };
        // the check comes again if this one gets no answer
        if let Ok(run_id) = answered(self.timing.step_timeout, seen.run_id()).await {
            let found = (run_id, marker);
            if self.noted.as_ref() == Some(&found) {
                return;
            }
            let core = ask(&self.events, vec![marker.0]).await;
            if let Some(instead) = core.instead(marker.0)
                && identity::note_verdict(&self.config.wal_dir, &found.0, marker, instead)
            {
                self.noted = Some(found);
            }
        }
    }

    async fn read(
        &mut self,
        db: u8,
        resp3: bool,
        mut argv: Vec<Bytes>,
        reply: Reply,
    ) -> Result<()> {
        let wrapper = match argv.as_slice() {
            [verb, id, text, ..] if verb.as_ref() == valkeyraft_cmd::script::LOCAL_PREPARED => {
                Some((id.clone(), text.clone()))
            }
            _ => None,
        };
        ensure!(
            db < STATE_DB && (is_read(&argv) || wrapper.is_some()),
            "invalid request to read pool"
        );
        let Some(backend) = self.readable() else {
            drop(reply.send(Bytes::from_static(LOADING)));
            return Ok(());
        };
        let result = async {
            if let Some((id, text)) = wrapper {
                let Some(sha) = backend
                    .applier
                    .cache_script_read(id.clone(), text.clone())
                    .await?
                else {
                    return Ok(Bytes::from_static(valkeyraft_proto::script::NOSCRIPT));
                };
                argv.drain(..3);
                argv.insert(0, sha);
                argv.insert(0, Bytes::from_static(b"EVALSHA_RO"));
                COLLISIONS.command(db, &argv);
                let reply = backend.reads.exec(db, resp3, &argv).await?;
                if reply.starts_with(b"-NOSCRIPT ")
                    && backend.applier.cache_script_read(id, text).await?.is_some()
                {
                    return backend.reads.exec(db, resp3, &argv).await;
                }
                Ok(reply)
            } else {
                COLLISIONS.command(db, &argv);
                backend.reads.exec(db, resp3, &argv).await
            }
        }
        .await;
        match result {
            Ok(frame) => drop(reply.send(self.acl.subscribers.hide(&argv, frame))),
            Err(error) => {
                // a broken read socket may mean the backend restarted. reverify and replay before
                // allowing the pool to replace that socket or sending any more client reads.
                self.send(StoreEvent::Recovering);
                drop(reply.send(Bytes::from_static(LOADING)));
                self.recover_read(error).await?;
            }
        }
        Ok(())
    }

    /// the reads of a blocking command's turn (B2); a read error retries at this same log position
    async fn read_all(&mut self, db: u8, batch: ReadBatch) -> Result<()> {
        let ReadBatch {
            reads,
            pin,
            reply,
            first_room: _room,
        } = batch;
        ensure!(
            db < STATE_DB && reads.iter().all(|(_, argv)| is_read(argv)),
            "invalid request to read pool"
        );
        'snapshot: for _ in 0..MAX_FAILURES {
            // a stale authorization cannot register keys on a tracking connection. take the
            // snapshot on the pool so the client can recheck its original arguments.
            let pin = pin
                .as_ref()
                .filter(|pin| pin.judged == self.acl.generation());
            let (pooled, pinned) = match (pin, reads.split_last()) {
                (Some(pin), Some(((_, argv), pooled))) => (pooled, Some((pin, argv))),
                _ => (reads.as_slice(), None),
            };
            // also after a recovery: it can end with a node that waits for its log
            let Some(backend) = self.readable() else {
                drop(reply.send(Err(Bytes::from_static(LOADING))));
                return Ok(());
            };
            let mut frames = Vec::with_capacity(reads.len());
            for group in pooled.chunk_by(|a, b| a.0 == b.0) {
                if reply.is_closed() {
                    return Ok(());
                }
                let argvs: Vec<&[Bytes]> = group.iter().map(|(_, argv)| &argv[..]).collect();
                match backend.reads.exec_all(db, group[0].0, &argvs).await {
                    Ok(replies) => frames.extend(replies),
                    Err(error) => {
                        self.send(StoreEvent::Recovering);
                        self.recover_read(error).await?;
                        continue 'snapshot;
                    }
                }
            }
            if let Some((pin, argv)) = pinned {
                if reply.is_closed() {
                    return Ok(());
                }
                match pin.read(db, argv.clone()).await {
                    Ok(frame) => frames.push(frame),
                    Err(_) => {
                        drop(reply.send(Err(Bytes::from_static(LOADING))));
                        return Ok(());
                    }
                }
            }
            drop(reply.send(Ok(frames)));
            return Ok(());
        }
        drop(reply.send(Err(Bytes::from_static(
            b"-ERR the reads of a blocking command are unavailable\r\n",
        ))));
        Ok(())
    }

    fn readable(&mut self) -> Option<&mut Backend> {
        match &mut self.backend {
            Local::Online(backend) => backend.confirmed.then_some(backend),
            Local::Waiting(_) | Local::Foreign(_) | Local::Loading(_) => None,
        }
    }

    async fn watch(&mut self, db: u8, keys: Vec<Bytes>, reply: WatchReply) -> Result<()> {
        ensure!(db < STATE_DB, "invalid database for watch");
        let from = self.log.next();
        let seen_ms = self.log.t_eff().max(wall_ms());
        let Some(backend) = self.readable() else {
            drop(reply.send(Err(Bytes::from_static(LOADING))));
            return Ok(());
        };
        COLLISIONS.keys(db, &keys);
        match backend.flagged.deadlines(db, &keys).await {
            Ok(deadlines) => {
                let watches = keys
                    .into_iter()
                    .zip(deadlines)
                    .map(|(key, deadline)| Watch {
                        db,
                        key,
                        from,
                        seen_ms,
                        deadline,
                    })
                    .collect();
                drop(reply.send(Ok(watches)));
            }
            Err(error) => {
                self.send(StoreEvent::Recovering);
                drop(reply.send(Err(Bytes::from_static(LOADING))));
                self.recover_read(error).await?;
            }
        }
        Ok(())
    }

    /// holds the loop between batches until the fence is dropped (A9), for a read on a pinned
    /// connection or a change of its subscriptions. `open` also opens one, in RESP3 when true, and
    /// checks that it reached the backend process that the applier verified: after a backend
    /// restart that nothing else has noticed, a new connection would open onto an empty or older
    /// keyspace (A8). a failure to open is handled like a failed read of the pool, but not a backend
    /// that takes too long to answer: nothing says that it is another one, so only this client is
    /// refused
    async fn fence(
        &mut self,
        open: Option<crate::pinned::OpenPin>,
        script: Option<(Bytes, Bytes)>,
        read_generation: u64,
        reply: FenceReply,
    ) -> Result<()> {
        let Some(backend) = self.readable() else {
            drop(reply.send(Err(Bytes::from_static(LOADING))));
            return Ok(());
        };
        let script_sha = if let Some((id, wrapper)) = script {
            match backend.applier.cache_script_read(id, wrapper).await {
                Ok(Some(sha)) => Some(sha),
                Ok(None) => {
                    drop(reply.send(Err(Bytes::from_static(valkeyraft_proto::script::NOSCRIPT))));
                    return Ok(());
                }
                Err(error) => {
                    self.send(StoreEvent::Recovering);
                    drop(reply.send(Err(Bytes::from_static(LOADING))));
                    return self.recover_read(error).await;
                }
            }
        } else {
            None
        };
        let verified = backend.run_id.clone();
        let deadline = Instant::now() + PIN_TIMEOUT;
        let mut pin = None;
        if let Some(crate::pinned::OpenPin { resp3, output }) = open {
            if output
                .as_ref()
                .is_some_and(|target| !target.output.is_open())
            {
                drop(reply.send(Err(Bytes::from_static(LOADING))));
                return Ok(());
            }
            let Ok(slot) = self.pin_slots.clone().try_acquire_owned() else {
                drop(reply.send(Err(Bytes::from_static(PINNED_FULL))));
                return Ok(());
            };
            match self.open_pinned(&verified, false, deadline).await {
                Ok(Some(conn)) if output.as_ref().is_none_or(|target| target.output.is_open()) => {
                    let subscribers = self.acl.subscribers.clone();
                    let generation = self.pins.subscribe();
                    pin = Some(Pin::start(
                        conn,
                        generation,
                        slot,
                        resp3,
                        subscribers,
                        output,
                    ));
                }
                Ok(Some(_)) => {
                    drop(reply.send(Err(Bytes::from_static(LOADING))));
                    return Ok(());
                }
                Ok(None) => {
                    crate::log::limited!(warn, None, "a pinned connection did not open in time");
                    drop(reply.send(Err(Bytes::from_static(LOADING))));
                    return Ok(());
                }
                Err(error) => {
                    self.send(StoreEvent::Recovering);
                    drop(reply.send(Err(Bytes::from_static(LOADING))));
                    return self.recover_read(error).await;
                }
            }
        }
        let (release, released) = oneshot::channel();
        let fence = Fence {
            _release: release,
            read_generation,
            script_sha,
            deadline,
            pin,
        };
        if reply.send(Ok(fence)).is_ok() {
            // dropping the fence ends this wait (nothing is ever sent); the holder stops at the
            // deadline, so this wait is bounded too
            let _ = released.await;
        }
        Ok(())
    }

    async fn redirect(
        &mut self,
        target: Arc<crate::pinned::Subscription>,
        reply: crate::api::RedirectReply,
    ) -> Result<()> {
        use crate::pinned::RedirectSink;
        let Some(backend) = self.readable() else {
            drop(reply.send(Err(Bytes::from_static(LOADING))));
            return Ok(());
        };
        let verified = backend.run_id.clone();
        if !target.output.is_open() {
            drop(reply.send(Err(Bytes::from_static(crate::api::REDIRECT_MISSING))));
            return Ok(());
        }
        if let Some(sink) = target.incoming_redirect() {
            drop(reply.send(Ok(sink)));
            return Ok(());
        }
        let Ok(slot) = self.pin_slots.clone().try_acquire_owned() else {
            drop(reply.send(Err(Bytes::from_static(PINNED_FULL))));
            return Ok(());
        };
        match self
            .open_pinned(&verified, true, Instant::now() + PIN_TIMEOUT)
            .await
        {
            Ok(Some(conn)) if target.output.is_open() => {
                let sink = RedirectSink::start(
                    conn,
                    self.pins.subscribe(),
                    slot,
                    target.clone(),
                    self.acl.subscribers.clone(),
                );
                target.attach_redirect(&sink);
                drop(reply.send(Ok(sink)));
            }
            Ok(Some(_)) => drop(reply.send(Err(Bytes::from_static(crate::api::REDIRECT_MISSING)))),
            Ok(None) => drop(reply.send(Err(Bytes::from_static(LOADING)))),
            Err(error) => {
                self.send(StoreEvent::Recovering);
                drop(reply.send(Err(Bytes::from_static(LOADING))));
                self.recover_read(error).await?;
            }
        }
        Ok(())
    }

    /// None: not open by the deadline
    async fn open_pinned(
        &self,
        verified: &str,
        redirect: bool,
        deadline: Instant,
    ) -> valkeyraft_backend::Result<Option<Pinned>> {
        if !redirect && let Some(conn) = self.acl.subscribers.reuse(verified) {
            return Ok(Some(conn));
        }
        let connect = Pinned::connect_with_protocol(&self.config.backend_addr, redirect);
        let Ok(conn) = timeout_at(deadline, connect).await else {
            return Ok(None);
        };
        let conn = conn?;
        if conn.run_id() != verified {
            return Err(BackendError::Backend(
                "the backend was restarted since it was verified".into(),
            ));
        }
        Ok(Some(conn.with_guard(pinnable)))
    }

    /// leases the background reap its connection, opened before this check of the backend (B8). the
    /// applier waits one round trip, once per connection
    async fn lease_scanner(
        &mut self,
        reader: FlaggedReader,
        reply: oneshot::Sender<Arc<Lease>>,
    ) -> Result<()> {
        // while the store waits there is no lease, so nothing scans a backend that is kept
        let Some(backend) = self.readable() else {
            return Ok(());
        };
        match backend.applier.verify().await {
            Ok(()) => {
                let lease = Lease::new(reader);
                self.scanner = Some(lease.clone());
                drop(reply.send(lease));
            }
            Err(error) => {
                self.send(StoreEvent::Recovering);
                self.recover_read(error).await?;
            }
        }
        Ok(())
    }

    async fn recover_read(&mut self, error: BackendError) -> Result<()> {
        crate::log::limited!(warn, None, %error, "read backend disconnected");
        // the backend lost or changed what this applier published (Applier::verify)
        let rebuild = matches!(
            error,
            BackendError::NeedsRebuild(_) | BackendError::NeedsRebuildAt { .. }
        );
        let recovery = Recovery::new(rebuild, self.log.next());
        self.recover_rest(recovery).await
    }

    /// of a store that ran until now, whose replies have gone out
    async fn recover_rest(&mut self, recovery: Recovery) -> Result<()> {
        if self.recover(recovery).await? {
            self.report_rest()?;
            self.send(StoreEvent::Recovered);
        }
        Ok(())
    }

    /// reopens the backend and applies the log above its marker. false: nothing was applied, because
    /// the backend that answers now has to wait for the log or loads its dataset, or the one the node
    /// waits for is away
    async fn recover(&mut self, mut recovery: Recovery) -> Result<bool> {
        self.give_take_up();
        if let Some(lease) = self.scanner.take() {
            lease.revoke().await;
        }
        let mut waiting = matches!(self.backend, Local::Waiting(_) | Local::Foreign(_));
        'reopen: loop {
            tokio::time::sleep(self.timing.retry_delay).await;
            let mut patient = !waiting;
            let opened = Local::open(
                &self.config,
                &mut patient,
                recovery.rebuild,
                self.install.take(),
                &self.acl,
                self.started.then(|| self.log.start()),
                &self.events,
                self.timing,
                &self.status,
            );
            let mut backend = match opened.await {
                Ok(Local::Online(mut backend)) => {
                    // an open verifies the marker or rebuilds, so does the one of a backend that waits
                    self.status.drain.marker_doubt(false);
                    self.answers();
                    waiting = false;
                    if let Some(start) = backend.start.take() {
                        // nobody reads before all of them are applied
                        for delivery in self.begin(start).await {
                            self.log.push(delivery)?;
                        }
                        self.fresh = self.log.next();
                        fail_registrations(self.log.range_mut(self.log.start()..self.fresh));
                    }
                    backend
                }
                Ok(Local::Loading(run_id)) => {
                    self.loads();
                    // a node that waits for the log goes on as it is
                    if !waiting {
                        recovery.met_loading(run_id.clone())?;
                        self.recovery = Some(recovery);
                        let loading = Local::Loading(run_id);
                        // also when it met a load before: it can have begun in between
                        match self.started {
                            true => self.end(loading),
                            false => self.backend = loading,
                        }
                    }
                    return Ok(false);
                }
                Ok(kept) => {
                    // the marker of a foreign one can be the `pending` of a batch of this life
                    if matches!(kept, Local::Waiting(_)) {
                        self.status.drain.marker_doubt(false);
                    }
                    self.answers();
                    self.end(kept);
                    return Ok(false);
                }
                Err(error) => {
                    self.status.backend_failed(&error);
                    // a node that waits outlives its backend (decisions A9)
                    if waiting && unanswered(&error) {
                        self.no_answer(&error);
                        return Ok(false);
                    }
                    if waiting && !self.look().await.is_ok_and(|look| look.marker.is_ok()) {
                        return Ok(false);
                    }
                    recovery.open_failed(error)?;
                    continue;
                }
            };
            let mut start = self.log.start();
            if let Some(marker) = backend.applier.marker() {
                match self.log.answer(marker) {
                    // it can have reached the marker after the open had asked for it
                    Answer::Agrees => {
                        backend.confirmed = true;
                        start = marker.0 + 1;
                    }
                    Answer::NotReached => start = self.log.next(),
                    // only Noops lie between it and the start: the open has proved it
                    Answer::BelowStart => {}
                    // row 1 of C9, by a log that is newer than the open. the next check judges the backend by
                    // that one, and tells the operator
                    Answer::Contradicts => {
                        let marker = Some(marker);
                        let why = Why::NotReached;
                        let kept = Kept { marker, why };
                        kept.show(&self.status);
                        self.end(Local::Waiting(kept));
                        return Ok(false);
                    }
                }
            }
            // A verified rejection advanced the marker without applying the slot's write set.
            self.touches.copy_from(&self.touches_at_start);
            if let Err(error) = certify(
                &mut self.touches,
                &mut backend.applier,
                self.log.range_mut(self.log.start()..start),
            )
            .await
            {
                recovery.rebuild = matches!(
                    error,
                    BackendError::NeedsRebuild(_) | BackendError::NeedsRebuildAt { .. }
                );
                self.status.backend_failed(&error);
                recovery.open_failed(error)?;
                continue;
            }
            recovery.opened();
            self.status.progressed();
            for window in recovery.isolated.values_mut() {
                if window
                    .verify_on
                    .as_ref()
                    .is_some_and(|id| *id != backend.run_id)
                {
                    window.verify_on = None;
                }
            }

            let first_slot = start;
            let began = Instant::now();
            while start < self.log.next() {
                let mut end = replay_end(
                    start,
                    self.log.next(),
                    recovery.failed_batches == MAX_FAILED_BATCH_WINDOWS,
                    &self.batching,
                    &recovery.isolated,
                );
                end = start + within_limit(self.log.range(start..end)) as Slot;
                if let Some(at) = self
                    .log
                    .range(start..end)
                    .iter()
                    .position(|item| valkeyraft_proto::script::in_value(&item.delivery.value))
                {
                    end = start + at.max(1) as Slot;
                }
                certify(
                    &mut self.touches,
                    &mut backend.applier,
                    self.log.range_mut(start..end),
                )
                .await?;
                let status = self.status.clone();
                let step = status.drain.step().await;
                status.drain.marker_doubt(true);
                let items = self.log.range_mut(start..end);
                let result = apply(&mut backend.applier, items, None, async || {}).await;
                let verified = verified_replay_prefix(start, &result, &mut recovery.failures);
                match result {
                    Ok(outcomes) => {
                        status.drain.marker_doubt(false);
                        ensure!(outcomes.len() == items.len(), "missing replay outcomes");
                        for (item, outcome) in items.iter_mut().zip(&outcomes) {
                            record_script_touches(&mut self.touches, item, outcome);
                            count_acl_log(&status, outcome);
                        }
                        self.status.progressed();
                        self.observe_batch(&outcomes);
                        if end == start + 1
                            && let Some((_, window)) =
                                recovery.isolated.range_mut(..=start).next_back()
                            && window.verified_singleton(start)
                            && let Some(stretch) = self.batching.confirmed(window.slots.clone())
                        {
                            tracing::warn!(
                                first_slot = window.slots.start,
                                last_slot = window.slots.end - 1,
                                stretch,
                                "verified entries that failed as a batch; applying single entries before trying batches again"
                            );
                            self.send(StoreEvent::BatchFallback(true));
                        }
                        status.drain.step_ends(step).await;
                    }
                    Err(error @ BackendError::UnsupportedApply { .. }) => return Err(error.into()),
                    Err(error) => {
                        ensure!(
                            verified < end,
                            "a failed replay batch has no unverified slot"
                        );
                        let window =
                            FailedWindow::for_apply(&error, verified..end, &backend, &self.log)?;
                        let evidence = window.evidence;
                        recovery.rebuild = false;
                        let learned = window.slots.end - window.slots.start > 1;
                        let applied = match &error {
                            BackendError::Retryable { applied, .. } => applied.as_slice(),
                            _ => &[],
                        };
                        if failed_a_batch(&error, applied, &window.slots) {
                            self.batching.interrupt_batch_streak();
                        }
                        if learned {
                            recovery.isolated.insert(window.slots.start, window);
                            recovery.failed_batches += 1;
                        }
                        let error = match evidence {
                            FailureEvidence::Slot(at) => {
                                if !learned
                                    && let Some((_, window)) =
                                        recovery.isolated.range_mut(..=at).next_back()
                                    && window.slots.contains(&at)
                                {
                                    window.verify_on = None;
                                }
                                recovery.slot_failed(at, error)?
                            }
                            FailureEvidence::Unlocated | FailureEvidence::Undispatched => {
                                recovery.slot = verified;
                                tracing::warn!(first_slot = start, %error, "replay failed without locating a slot");
                                error
                            }
                        };
                        recovery.replay_failed(self.log.start()..verified, learned, &error)?;
                        continue 'reopen;
                    }
                }
                start = end;
            }
            if start > first_slot {
                tracing::info!(
                    event = "backend_replay",
                    first_slot,
                    end = start,
                    elapsed_ms = began.elapsed().as_secs_f64() * 1000.0,
                    "backend replay complete"
                );
            }
            self.hints.open(&backend.run_id);
            self.acl.verified(Some(&backend.run_id));
            self.status.rebuild_ends();
            let confirmed = &self.status.backend_confirmed;
            confirmed.store(backend.confirmed, Ordering::Release);
            self.backend = Local::Online(backend);
            return Ok(true);
        }
    }

    fn record(
        &mut self,
        first: Slot,
        replies: &mut [RawReplies],
        outcomes: Vec<ApplyOutcome>,
        eligible_failpoint: bool,
    ) -> Result<()> {
        ensure!(outcomes.len() <= replies.len(), "too many backend outcomes");
        let mut local_exec = false;
        let items = self.log.range_mut(first..first + outcomes.len() as Slot);
        for ((item, reply), outcome) in items.iter_mut().zip(replies).zip(outcomes) {
            record_script_touches(&mut self.touches, item, &outcome);
            count_acl_log(&self.status, &outcome);
            let delivery = &item.delivery;
            let (slot, result) = match outcome {
                ApplyOutcome::Skipped { slot } => (slot, None),
                ApplyOutcome::Applied { slot, replies, .. } => {
                    (slot, Some(AppliedReplies::Backend(replies)))
                }
                ApplyOutcome::ScriptRejected { slot, reason, .. } => {
                    (slot, Some(AppliedReplies::ScriptRejected(reason)))
                }
            };
            ensure!(
                delivery.slot == slot,
                "out-of-order backend outcome for slot {slot}"
            );
            if let Some(mut result) = result
                && delivery.reply_resp3.is_some()
                && let Value::Entry(entry) = &delivery.value
                && entry.id.origin == self.config.node_id
            {
                local_exec = true;
                if let AppliedReplies::Backend(frames) = &mut result {
                    for (argv, frame) in entry.cmds.iter().zip(frames) {
                        *frame = self.acl.subscribers.hide(argv, std::mem::take(frame));
                    }
                }
                reply.get_or_insert(result);
            }
        }
        if eligible_failpoint && local_exec {
            self.points.hit(Failpoint::AfterExecBeforeReply);
        }
        Ok(())
    }
}

/// one acl change per entry. even a refused mutation appends to the list
fn count_acl_log(status: &Status, outcome: &ApplyOutcome) {
    if let ApplyOutcome::Applied { acl: Some(_), .. } = outcome
        && let Some(entries) = status.acl_log_entries.get()
    {
        status.acl_log_is(entries + 1);
    }
}

fn record_script_touches(touches: &mut TouchTable, item: &mut Logged, outcome: &ApplyOutcome) {
    if !item.watch_aborted
        && valkeyraft_proto::script::in_value(&item.delivery.value)
        && matches!(outcome, ApplyOutcome::Applied { .. })
    {
        touches.record(&item.delivery.value, item.delivery.slot);
    }
}

/// Certify an ordered window. Script-bearing slots stand alone until preflight decides whether
/// they apply. Within an already verified prefix, its rejection journal supplies that decision.
async fn certify(
    touches: &mut TouchTable,
    applier: &mut Applier,
    log: &mut [Logged],
) -> valkeyraft_backend::Result<()> {
    let marker = applier.marker();
    for item in log {
        let delivery = &item.delivery;
        if valkeyraft_proto::script::in_value(&delivery.value) {
            item.watch_aborted = touches.aborted(&delivery.value, item.t_eff);
            if !item.watch_aborted
                && marker.is_some_and(|(slot, _)| delivery.slot <= slot)
                && !applier.script_rejected(delivery.slot).await?
            {
                touches.record(&delivery.value, delivery.slot);
            }
        } else {
            item.watch_aborted = touches.certify(&delivery.value, delivery.slot, item.t_eff);
        }
    }
    Ok(())
}

fn finish_marks(boundaries: &[Option<Boundary>], outcomes: &[ApplyOutcome]) {
    for (i, boundary) in boundaries.iter().enumerate() {
        if let Some(boundary) = boundary
            && !matches!(
                outcomes.get(i),
                Some(
                    ApplyOutcome::Applied { marked: 1.., .. }
                        | ApplyOutcome::ScriptRejected { marked: 1.., .. }
                        | ApplyOutcome::ScriptRejected {
                            reason: ScriptRejection::RetryEval,
                            ..
                        }
                        | ApplyOutcome::Skipped { .. }
                )
            )
        {
            boundary.lost();
        }
    }
}

fn verified_replay_prefix(
    start: Slot,
    result: &valkeyraft_backend::Result<Vec<ApplyOutcome>>,
    failures: &mut BTreeMap<Slot, u8>,
) -> Slot {
    let verified = start
        + match result {
            Ok(outcomes)
            | Err(BackendError::Retryable {
                applied: outcomes, ..
            })
            | Err(BackendError::UncertainApply {
                applied: outcomes, ..
            }) => outcomes.len() as Slot,
            Err(_) => 0,
        };
    // clear a slot's failure count only when this replay has verified it
    let slots = start..verified;
    while let Some((&slot, _)) = failures.range(slots.clone()).next() {
        failures.remove(&slot);
    }
    verified
}

fn replay_end(
    start: Slot,
    next: Slot,
    single: bool,
    batching: &Batching,
    isolated: &BTreeMap<Slot, FailedWindow>,
) -> Slot {
    if single
        || isolated
            .range(..=start)
            .next_back()
            .is_some_and(|(_, window)| window.slots.contains(&start))
    {
        return start + 1;
    }
    // capped before it is added: the log can end next to the highest slot
    let most = (next - start).min(MAX_BATCH_DELIVERIES as Slot);
    let end = batching.limit(start, start + most);
    let next_window = isolated.range(start..end).next();
    next_window.map_or(end, |(&at, _)| at)
}

/// how many of the items one batch takes: the first in any case, and those after it up to
/// MAX_BATCH_BYTES together
fn within_limit(items: &[Logged]) -> usize {
    let mut bytes = 0;
    let fitting = items.iter().take_while(|item| {
        bytes += encoded_len(&item.delivery.value);
        bytes <= MAX_BATCH_BYTES
    });
    fitting.count().max(1)
}

/// waiting or re-opening retires the pin before its pending log deliveries are reported.
fn fail_registrations(items: &mut [Logged]) {
    for item in items {
        if let Some(registration) = item.delivery.registration.take()
            && !item.watch_aborted
        {
            registration.fail();
        }
    }
}

fn is_read(argv: &[Bytes]) -> bool {
    backend_read(argv)
}

/// the client users an entry deletes with ACL DELUSER (backend form, `vr:` names)
fn deleted_users(value: &Value) -> Vec<Bytes> {
    let Value::Entry(entry) = value else {
        return Vec::new();
    };
    entry
        .cmds
        .iter()
        .filter(|cmd| cmd.len() > 2 && &cmd[0][..] == b"ACL" && &cmd[1][..] == b"DELUSER")
        .flat_map(|cmd| &cmd[2..])
        .filter_map(|name| client_user(name).map(Bytes::copy_from_slice))
        .collect()
}

/// an ordered ACL write: SETUSER, DELUSER, SETROLE, DELROLE (B6)
fn writes_acl(value: &Value) -> bool {
    matches!(value, Value::Entry(entry) if entry.cmds.iter().any(|cmd| cmd.first().is_some_and(|name| name.eq_ignore_ascii_case(b"acl"))))
}

fn attempted_batch(evidence: FailureEvidence, applier: &Applier, log: &[Logged]) -> bool {
    if evidence == FailureEvidence::Undispatched {
        return false;
    }
    let marker = applier.marker();
    log.iter()
        .filter(|item| {
            matches!(item.delivery.value, Value::Entry(_))
                && marker.is_none_or(|(slot, _)| item.delivery.slot > slot)
        })
        .take(2)
        .count()
        == 2
}

/// whether the applier's window that failed held more than one slot. `unverified` runs from the
/// first slot without a verified outcome to the last one attempted. only a refusal at queue time
/// leaves verified entries of its own window, at the end of `applied`. when the refused entry
/// opened its window, those of the window before it look the same and are counted in: a streak
/// that ends without need keeps the failed windows longer
fn failed_a_batch(
    error: &BackendError,
    applied: &[ApplyOutcome],
    unverified: &Range<Slot>,
) -> bool {
    let start = match error {
        BackendError::Retryable {
            failed_slot: Some(_),
            ..
        } => applied.iter().rev().find_map(|outcome| match outcome {
            ApplyOutcome::Applied { window, .. } => Some(*window),
            ApplyOutcome::ScriptRejected { slot, .. } => Some(*slot),
            ApplyOutcome::Skipped { .. } => None,
        }),
        _ => None,
    };
    unverified.end - start.unwrap_or(unverified.start) > 1
}

/// `first_attempt` supplies the marks and enables replies only on the first attempt
async fn apply(
    applier: &mut Applier,
    log: &[Logged],
    first_attempt: Option<&[Option<Boundary>]>,
    before_script: impl AsyncFnOnce(),
) -> valkeyraft_backend::Result<Vec<ApplyOutcome>> {
    let items: Vec<_> = log
        .iter()
        .enumerate()
        .map(|(at, item)| {
            if let Value::Entry(entry) = &item.delivery.value {
                COLLISIONS.entry(entry);
            }
            ApplyItem {
                slot: item.delivery.slot,
                value: &item.delivery.value,
                reply_resp3: first_attempt.and(item.delivery.reply_resp3),
                watch_aborted: item.watch_aborted,
                mark: first_attempt
                    .and_then(|boundaries| boundaries[at].as_ref())
                    .map(|b| &b.mark),
            }
        })
        .collect();
    if let [item] = items.as_slice()
        && valkeyraft_proto::script::in_value(item.value)
    {
        return applier
            .apply_script(
                *item,
                || {
                    first_attempt
                        .and_then(|boundaries| boundaries[0].as_ref())
                        .is_some_and(Boundary::claim)
                },
                before_script,
            )
            .await;
    }
    applier.apply_batch(&items).await
}

#[cfg(test)]
mod tests;
