//! the taking of a base file by a running store (docs/decisions.md C8, steps 1 to 10).
//!
//! only `Store::hold` stands in the way of the batches. what comes before it and after it runs beside them, on
//! a thread that may block. the file gets its name after its own sync and that of the log, and never once the
//! take was given up: whoever drops `Taking` takes the file under construction away in the same step.
//!
//! when the file is a kept file the same take goes on with the cut of the log. here only the order is fixed: a
//! file is read (`cut`), the store asks for the cut and hears that the `Base` record is synced and its segments
//! are gone, and then the older files go. a recovery ends that at any point, and the next take does it.

use std::sync::atomic::Ordering::Relaxed;

use tokio::runtime::Handle;
use tokio::sync::{Notify, OwnedSemaphorePermit};
use tokio::task::{JoinHandle, spawn_blocking};
use valkeyraft_backend::{Ready, Snapshot};

use super::cut::Target;
use super::*;
use crate::backup::{self, Told};
use crate::basefile::{BaseMeta, Origin, RDB_VERSION};
use crate::status::{File, NoCut, TakeEnd};

/// how often a take is begun again when something else was in its way
const TRIES: u32 = 3;
const NO_ANSWER: &str = "the node gives no answer";
const ENDED: &str = "the log of this node has ended";
/// bytes of the dataset in each second of a take that is not late. each one is written, read and synced up to four
/// times
const SLOWEST: u64 = 8 << 20;
/// what a take leaves free in `base_dir`, which can share the volume of the log: two segments, but no more than a
/// fifth of the file so far, for which its begin found room
const BASE_RESERVE: u64 = 128 << 20;

/// the one take of a store
pub(super) struct Taking {
    reply: Option<Reply>,
    to: TakeTo,
    /// the file is one of a peer and has its name already: only the last steps are left, and the count of takes that
    /// failed stays
    adopts: bool,
    /// `next` of the file that has its name
    done: Option<Slot>,
    /// the newest kept file when it began
    newest: Option<Slot>,
    /// the older file went, because there was no room beside it
    tight: bool,
    since: Instant,
    tries: u32,
    step: Step,
    /// the next take waits until each work of this one has ended, also one that was told to stop
    turn: Arc<Turn>,
    told: Arc<Told>,
    status: Arc<Status>,
}

/// dropped with the last work of a take, also of one that was given up while its volume hangs
type Turn = (OwnedSemaphorePermit, oneshot::Sender<()>);

/// says once that a take runs longer than its size explains. its works can hang, and the store can wait for one of
/// them, so this is neither
async fn tell_when_late(mut over: oneshot::Receiver<()>, status: Arc<Status>, least: Duration) {
    let (begun, mut limit) = (Instant::now(), least);
    while timeout_at(begun + limit, &mut over).await.is_err() {
        // the take has learnt its size on the way
        let longest = least + Duration::from_secs(status.takes.size.load(Relaxed) / SLOWEST);
        if longest <= limit {
            status.takes.late.add(1);
            tracing::warn!(
                event = "take_late",
                ?limit,
                "a take of a base file or a backup still runs, and no other one begins before it ends: look \
                 whether the volumes of base_dir and backup_dir answer"
            );
            return;
        }
        limit = longest;
    }
}

enum Step {
    /// the take begins at this time, or begins again
    Pause(Instant),
    Connect(Beside<Found>),
    Write {
        work: Beside<Kept>,
        _file: Unnamed,
    },
    /// reads the file of a peer
    Adopt(Beside<Kept>),
    /// reads the file that stays beside the new one
    Check(Beside<Result<Target, NoCut>>),
    Cut {
        answer: oneshot::Receiver<Result<(), NoCut>>,
        target: Option<Box<Target>>,
    },
    /// takes the files below the target away
    Remove(Beside<()>),
}

/// a work beside the batches. dropped, it tells the work to stop
struct Beside<T> {
    task: JoinHandle<Result<T, String>>,
    _stop: oneshot::Sender<()>,
}

/// dropped, it removes the file that has no name yet. a rename after that finds nothing
struct Unnamed(Arc<BaseDir>);

impl Drop for Unnamed {
    fn drop(&mut self) {
        if let Err(error) = self.0.abandon_take() {
            tracing::warn!(%error, "the file of a take that ended stays");
        }
    }
}

/// the only place that answers a backup which has its name
impl Drop for Taking {
    fn drop(&mut self) {
        // a writer that names a backup holds the lock of the names, so it has told its name or gives none
        let named = self.told.end(&self.status);
        if named.is_none() && self.to != TakeTo::Keep {
            self.status.takes.backup_ends(None);
        }
        if let Some(reply) = self.reply.take() {
            drop(reply.send(match (named, self.done) {
                (Some(answer), _) => answer,
                (None, Some(next)) => Bytes::from(format!(":{next}\r\n")),
                (None, None) => error_reply(GIVEN_UP),
            }));
        }
    }
}

/// what the work beside the batches needs of the store
#[derive(Clone)]
pub(super) struct Around {
    pub(super) config: Config,
    events: mpsc::UnboundedSender<StoreEvent>,
    pub(super) status: Arc<Status>,
}

impl Around {
    pub(super) async fn sources(&self) -> Result<Sources, String> {
        let sources = Sources::of(&self.config, &self.events, None).await;
        let sources = sources.map_err(|error| error.to_string())?;
        sources.tell(&self.status);
        Ok(sources)
    }

    /// beside the batches and any take. `before`: the newest file as it began
    pub(super) async fn look(&self, before: Option<File>) {
        if let Ok(sources) = Sources::of(&self.config, &self.events, None).await {
            sources.tell_after(&self.status, before);
        }
    }
}

enum Found {
    Room(Box<Connected>),
    /// not before the files below this one are gone
    NoRoom(Box<Target>),
}

/// steps 1 and 2 are done
pub(super) struct Connected {
    ready: Ready,
    file: basefile::Take,
    dir: Arc<BaseDir>,
    expected: basefile::Expected,
}

/// what the hold notes beside the RDB. all of it is of one slot
struct Noted {
    next: Slot,
    marker: Option<(Slot, u64)>,
    t_eff: u64,
    needed_from: Option<Slot>,
    touches: TouchTable,
    backend_version: String,
    wal_written: i64,
    at: u64,
}

/// the file has its name
pub(super) struct Kept {
    next: Slot,
    bytes: u64,
    /// none: only an operator has the file
    kept: Option<Newest>,
}

/// the newest kept file, and what the hold noted of its slot
struct Newest {
    sha256: Sha256Value,
    /// the table below the file
    touches: TouchTable,
    wal_written: i64,
    at: u64,
}

/// what a take waits for has come
pub(super) enum Due {
    Prepare,
    Hold(Box<Connected>),
    Name(Box<Kept>),
    /// the log can be cut to this file
    Cut(Box<Target>),
    NoCut(NoCut),
    /// it was
    IsCut(Box<Target>),
    /// the older files are gone
    Removed,
    Failed(String),
}

/// what came during the hold, in its order: the slots, and the first request that could not be served
#[derive(Default)]
pub(super) struct Aside {
    pub(super) deliveries: Vec<Delivery>,
    pub(super) request: Option<StoreRequest>,
}

/// can be dropped at any time and asked again. after an answer the step is over
pub(super) async fn due(taking: &mut Option<Taking>) -> Due {
    let Some(taking) = taking else {
        return std::future::pending().await;
    };
    let done = match &mut taking.step {
        Step::Pause(until) => {
            tokio::time::sleep_until(*until).await;
            return Due::Prepare;
        }
        Step::Connect(work) => {
            let connected = work.done().await;
            connected.map(|found| match found {
                Found::Room(connected) => Due::Hold(connected),
                Found::NoRoom(target) => Due::Cut(target),
            })
        }
        Step::Write { work, .. } | Step::Adopt(work) => {
            let kept = work.done().await;
            kept.map(|kept| Due::Name(Box::new(kept)))
        }
        Step::Check(work) => {
            let checked = work.done().await;
            checked.map(|checked| match checked {
                Ok(target) => Due::Cut(Box::new(target)),
                Err(why) => Due::NoCut(why),
            })
        }
        Step::Cut { answer, target } => {
            // an actor that has left answers nothing
            let answer = answer.await.unwrap_or(Err(NoCut::Failed));
            let target = target.take().ok_or("a cut is answered once");
            Ok(match (answer, target) {
                (Ok(()), Ok(target)) => Due::IsCut(target),
                (Ok(()), Err(why)) => Due::Failed(why.into()),
                (Err(why), _) => Due::NoCut(why),
            })
        }
        Step::Remove(work) => work.done().await.map(|()| Due::Removed),
    };
    done.unwrap_or_else(Due::Failed)
}

impl<T: Send + 'static> Beside<T> {
    fn new(
        turn: Arc<Turn>,
        work: impl Future<Output = Result<T, String>> + Send + 'static,
    ) -> Self {
        let (stop, stopped) = oneshot::channel::<()>();
        let runtime = Handle::current();
        let work = async move {
            let _turn = turn;
            tokio::select! {
                biased;
                _ = stopped => Err(GIVEN_UP.into()),
                done = work => done,
            }
        };
        Self {
            task: spawn_blocking(move || runtime.block_on(work)),
            _stop: stop,
        }
    }

    async fn done(&mut self) -> Result<T, String> {
        let done = (&mut self.task).await;
        done.unwrap_or_else(|error| Err(error.to_string()))
    }
}

/// something else was in the way, and it passes: a PING of the backend to the replica that an earlier take
/// was moves the offset, and that replica or a child process can still be there
pub(super) fn passes(error: &TakeError) -> bool {
    matches!(
        error,
        TakeError::Offset { .. } | TakeError::ChildRuns | TakeError::HasReplicas(_)
    )
}

/// the rest of step 1, and step 2. `may_cut`: the older file can still go for the new one. `newest`: the newest kept
/// file when the take began
async fn connect(
    take: Take,
    around: Around,
    to: TakeTo,
    may_cut: bool,
    newest: Option<Slot>,
) -> Result<Found, String> {
    let sources = around.sources().await?;
    let bases = sources.bases.clone();
    let (dir, expected) = bases.ok_or("the log has no lineage")?;
    if !identity::feed_proven(&around.config) {
        return Err("no load has proved the feed of this node".into());
    }
    let io = |error: std::io::Error| error.to_string();
    let file_bytes = sources.newest().map(|file| file.bytes);
    let by_file = file_bytes.unwrap_or(take.used_memory);
    let larger = by_file.max(take.used_memory);
    around.status.takes.size.store(larger, Relaxed);
    // the data can have grown since the newest file. a take of the schedule goes on by that file (C8): refused, it
    // would leave the log uncut, and it stops at the reserve
    let size = if to == TakeTo::Keep { by_file } else { larger };
    let needs = size.saturating_add(size / 5);
    let lacks = |dir: &Path, free: u64| {
        let dir = dir.display();
        (free < needs)
            .then(|| format!("no room: {free} bytes are free in {dir}, the file can need {needs}"))
    };
    if let TakeTo::Backup { dir, .. } = &to {
        // the directory is the operator's: on a missing mount nothing makes one. without a
        // base file the estimate is used_memory itself
        let estimate = larger.max(file_bytes.map_or(0, |bytes| bytes.saturating_add(bytes / 5)));
        backup::room(&around.status, &around.config, dir, estimate).map_err(io)?;
    }
    let bases = &around.status.bases;
    bases.change(|known| known.next_bytes = Some(by_file));
    let base_dir = around.config.base_dir();
    let free = bases.free_in(&base_dir).map_err(io)?;
    if let Some(why) = lacks(&base_dir, free) {
        return match cut::alone(sources, &around.status, may_cut, newest).await? {
            Some(target) => Ok(Found::NoRoom(Box::new(target))),
            None => Err(why),
        };
    }
    let file = dir.take().map_err(io)?;
    let ready = take.connect().await.map_err(|error| error.to_string())?;
    Ok(Found::Room(Box::new(Connected {
        ready,
        file,
        dir,
        expected,
    })))
}

/// what the steps after the hold need of the store
struct Writer {
    around: Around,
    points: Arc<Failpoints>,
    to: TakeTo,
    /// a file for an operator is a kept file too
    due: bool,
    told: Arc<Told>,
}

impl Writer {
    /// steps 8 and 9. the meta is judged before the bytes come
    async fn write(
        self,
        snapshot: Snapshot,
        mut file: basefile::Take,
        noted: Noted,
        dir: Arc<BaseDir>,
        expected: basefile::Expected,
    ) -> Result<Kept, String> {
        let (reply, config) = oneshot::channel();
        let slot = noted.next;
        let Around {
            config: node,
            events,
            status,
        } = self.around;
        let _ = events.send(StoreEvent::ConfigAt { slot, reply });
        let mut meta = BaseMeta {
            version: BaseMeta::VERSION,
            cluster_name: node.cluster_name.clone(),
            lineage: expected.lineage,
            level: *crate::LEVELS.start(),
            profile: valkeyraft_backend::PROFILE.into(),
            backend_version: noted.backend_version,
            rdb_version: RDB_VERSION,
            next: slot,
            marker: noted.marker,
            t_eff: noted.t_eff,
            needed_from: noted.needed_from,
            config: config.await.map_err(|_| NO_ANSWER)?,
            taken_by: node.node_id,
            taken_ms: wall_ms(),
            origin: Origin::Take,
            source: None,
        };
        if self.points.take_hit(Failpoint::TakeWrongMarker) {
            // every check but the load passes it
            meta.marker = meta.marker.map(|(slot, t_eff)| (slot - 1, t_eff));
        }
        let failed = self.points.fails_each(Failpoint::FailTake);
        failed.map_err(|error| error.to_string())?;
        expected.check(&meta)?;
        let backup = match &self.to {
            TakeTo::Backup { dir, .. } => Some(dir),
            TakeTo::Keep => None,
        };
        // the two directories can share a volume, and the table behind the RDB can be large
        let base_dir = node.base_dir();
        let mut so_far = 0;
        let mut room = |more| {
            so_far += more;
            let reserve = BASE_RESERVE.min(so_far / 5);
            backup::keeps(&status, &base_dir, more, reserve, ["file", "the node"])?;
            backup.map_or(Ok(()), |dir| backup::room(&status, &node, dir, more))
        };
        let read = snapshot.read(|rdb| {
            room(rdb.len() as u64)?;
            file.write(rdb)
        });
        let read = read.await;
        read.map_err(|error| error.to_string())?;
        self.points.hit(Failpoint::AfterTakeStream);
        let refused = |refusal: Refusal| refusal.to_string();
        let ready = file.finish(&noted.touches, &meta, room);
        let ready = ready.map_err(refused)?;
        self.points.hit(Failpoint::AfterTakeSync);
        if !sync_log(&events).await {
            return Err(NO_ANSWER.into());
        }
        self.points.hit(Failpoint::AfterTakeLogSync);
        // a log that is given up answers a sync too. that decision and this one exclude each other
        let decide = || {
            let naming = status.naming();
            match status.ended.get() {
                None => Ok(naming),
                Some(_) => Err(Refusal::Unusable(ENDED.into())),
            }
        };
        let mut kept = true;
        if let TakeTo::Backup { dir, label, .. } = &self.to {
            let name = format!("{}-{slot}-{label}.vrbackup", node.cluster_name);
            let (bytes, sha256) = (ready.file().file_len(), ready.file().sha256());
            let answer = backup::answer(&name, slot, noted.t_eff, bytes, &sha256);
            let part = dir.join(backup::part_name(&node));
            let room = |more| backup::room(&status, &node, dir, more);
            let (points, to) = (&self.points, dir.join(name));
            let (told, file) = (&self.told, (slot, bytes));
            let named = told.name(&status, points, &ready, &part, &to, room, answer, file);
            named.map_err(refused)?;
            kept = self.due;
        }
        let mut done = Kept {
            next: slot,
            bytes: ready.file().file_len(),
            kept: None,
        };
        if kept {
            let file = dir.publish_if(ready, &expected, decide).map_err(refused)?;
            self.points.hit(Failpoint::AfterTakeRename);
            done.kept = Some(Newest {
                sha256: file.sha256(),
                touches: noted.touches,
                wal_written: noted.wal_written,
                at: noted.at,
            });
        }
        Ok(done)
    }
}

/// serves what the pool can read until the hold is over. such a read sees the slots below the hold, also when
/// it came behind later ones: nobody was told of those yet. one that has no reply at the end of the hold is
/// dropped with its connection and served again, behind the slots that came before it
async fn reads_go_on(
    reads: &ReadPool,
    acl: &Acl,
    req: &mut mpsc::UnboundedReceiver<StoreRequest>,
    over: &Notify,
    aside: &mut Aside,
) -> Option<(BackendError, Reply)> {
    while aside.request.is_none() {
        let request = tokio::select! {
            biased;
            () = over.notified() => return None,
            request = req.recv() => request?,
        };
        match request {
            StoreRequest::Apply(deliveries) => aside.deliveries.extend(deliveries),
            StoreRequest::Read {
                db,
                resp3,
                argv,
                reply,
            } if db < STATE_DB && is_read(&argv) => {
                COLLISIONS.command(db, &argv);
                let read = tokio::select! {
                    biased;
                    read = reads.exec(db, resp3, &argv) => read,
                    () = over.notified() => {
                        let read = StoreRequest::Read { db, resp3, argv, reply };
                        aside.request = Some(read);
                        return None;
                    }
                };
                match read {
                    Ok(frame) => drop(reply.send(acl.subscribers.hide(&argv, frame))),
                    Err(error) => return Some((error, reply)),
                }
            }
            request => aside.request = Some(request),
        }
    }
    None
}

impl Store {
    /// for one who asks: `next` of the file when all is done, or the reason why there is none
    pub(super) fn take(&mut self, to: TakeTo, reply: Reply) {
        if let Err((why, reply)) = self.begin_take(to, Some(reply)) {
            drop(reply.map(|reply| reply.send(error_reply(why))));
        }
    }

    pub(super) fn begin_take(
        &mut self,
        to: TakeTo,
        reply: Option<Reply>,
    ) -> Result<(), (&'static str, Option<Reply>)> {
        let Ok(turn) = self.take_turn.clone().try_acquire_owned() else {
            return Err(("a take runs", reply));
        };
        if self.status.ended.get().is_some() {
            return Err((ENDED, reply));
        }
        if self.readable().is_none() {
            return Err(("the store runs no confirmed backend", reply));
        }
        if let TakeTo::Backup { label, by, .. } = &to {
            let (user, addr) = (&by.user, by.addr);
            tracing::info!(event = "backup_accepted", ?user, %addr, label, "a backup begins");
        }
        let (over, is_over) = oneshot::channel();
        // each try can hold as long
        let hold = Duration::from_millis(self.config.lifecycle.take_hold_ms);
        let least = self.timing.take_late + hold * (TRIES + 1);
        tokio::spawn(tell_when_late(is_over, self.status.clone(), least));
        self.taking = Some(Taking {
            reply,
            to,
            adopts: false,
            done: None,
            newest: self.status.bases.read().newest.map(|file| file.next),
            tight: false,
            since: Instant::now(),
            tries: 0,
            step: Step::Pause(Instant::now()),
            turn: Arc::new((turn, over)),
            told: Arc::default(),
            status: self.status.clone(),
        });
        Ok(())
    }

    /// a kept file that a peer took goes the way of an own one from its name on (C12). the store can have taken or
    /// begun with a newer one since somebody asked for this: the table of C13 at the start never goes back
    pub(super) fn adopt(&mut self, file: Box<basefile::BaseFile>) -> Used {
        let next = file.meta().next;
        let newest = self.status.bases.read().newest;
        if next <= self.log.start() || newest.is_some_and(|newest| next < newest.next) {
            // it is one of the kept files all the same
            self.look_at_files();
            return Used::Passed;
        }
        if next > self.reported || self.begin_take(TakeTo::Keep, None).is_err() {
            return Used::Later(file);
        }
        let (around, sha256) = (self.around(), file.sha256());
        let written = self.status.wal_written.get() as i64;
        let at = self.status.now();
        let taking = self.taking.as_mut().expect("begun above");
        taking.adopts = true;
        let work = async move {
            let mut sources = around.sources().await?;
            let checked = sources
                .check(next)
                .await
                .and_then(|()| Ok(sources.take(next)?));
            let read = checked.map_err(|error| error.to_string())?;
            if read.file().sha256() != sha256 {
                return Err("another file has its name".into());
            }
            Ok(Kept {
                next,
                bytes: read.file().file_len(),
                kept: Some(Newest {
                    sha256,
                    touches: read.table,
                    wal_written: written,
                    at,
                }),
            })
        };
        taking.step = Step::Adopt(Beside::new(taking.turn.clone(), work));
        Used::Yes
    }

    /// between two batches
    pub(super) async fn take_goes_on(
        &mut self,
        due: Due,
        req: &mut mpsc::UnboundedReceiver<StoreRequest>,
    ) -> Result<Aside> {
        match due {
            Due::Prepare => self.prepare().await?,
            Due::Hold(connected) => return self.hold(*connected, req).await,
            Due::Name(kept) => self.keep(*kept)?,
            Due::Cut(target) => self.ask_for_the_cut(target),
            Due::NoCut(why) => self.not_cut(why),
            Due::IsCut(target) => self.remove_older(target),
            Due::Removed => self.older_files_are_gone(),
            Due::Failed(why) => self.take_fails(&why),
        }
        Ok(Aside::default())
    }

    pub(super) fn around(&self) -> Around {
        Around {
            config: self.config.clone(),
            events: self.events.clone(),
            status: self.status.clone(),
        }
    }

    /// the target was read by a work that nobody can stop, so the store asks and not the work: whatever an open
    /// asks the actor comes behind this
    fn ask_for_the_cut(&mut self, target: Box<Target>) {
        if self.readable().is_none() || target.next() > self.reported {
            return self.not_cut(NoCut::NotApplied);
        }
        let (reply, answer) = oneshot::channel();
        match target.cuts {
            true => self.send(StoreEvent::Cut {
                config: Box::new(target.meta().config.clone()),
                t_eff: target.meta().t_eff,
                reply,
            }),
            false => drop(reply.send(Ok(()))),
        }
        if let Some(taking) = &mut self.taking {
            let target = Some(target);
            taking.step = Step::Cut { answer, target };
        }
    }

    /// nothing goes then: neither a slot nor a file
    fn not_cut(&mut self, why: NoCut) {
        self.status.bases.change(|known| known.no_cut = Some(why));
        let word = why.word();
        if self
            .taking
            .as_ref()
            .is_some_and(|taking| taking.done.is_none())
        {
            return self.take_fails(&format!(
                "no room, and the log cannot be cut for it: {word}"
            ));
        }
        // the first kept file of a node has none beside it
        tracing::info!(event = "log_not_cut", why = word, "the log keeps its slots");
        self.take_ends();
    }

    fn remove_older(&mut self, target: Box<Target>) {
        self.points.hit(Failpoint::AfterLogCut);
        self.status.bases.change(|known| known.no_cut = None);
        if let Some(taking) = &mut self.taking {
            taking.tight = target.alone;
            let status = self.status.clone();
            let work = async move { target.remove_older(&status) };
            taking.step = Step::Remove(Beside::new(taking.turn.clone(), work));
        }
    }

    fn older_files_are_gone(&mut self) {
        self.points.hit(Failpoint::AfterOldFiles);
        match &mut self.taking {
            Some(taking) if taking.done.is_none() => {
                self.status.bases.change(|known| known.tight += 1);
                tracing::warn!(
                    event = "base_tight",
                    "base_dir has no room for a third base file: one stays until the next one is there"
                );
                taking.step = Step::Pause(Instant::now());
            }
            _ => self.take_ends(),
        }
    }

    async fn prepare(&mut self) -> Result<()> {
        let hold = Duration::from_millis(self.config.lifecycle.take_hold_ms);
        let around = self.around();
        let (Some(taking), Local::Online(backend)) = (&mut self.taking, &mut self.backend) else {
            return Ok(());
        };
        match Take::prepare(&mut backend.applier, Deadlines::new(hold)).await {
            Ok(take) => {
                // C14: a file for an operator moves no cut, so it makes no room either
                let may_cut = !taking.tight && taking.to == TakeTo::Keep;
                let work = connect(take, around, taking.to.clone(), may_cut, taking.newest);
                taking.step = Step::Connect(Beside::new(taking.turn.clone(), work));
                Ok(())
            }
            Err(error) => self.take_failed(error).await,
        }
    }

    /// steps 3 to 7. every delivered slot is applied, and nothing is until this returns
    async fn hold(
        &mut self,
        connected: Connected,
        req: &mut mpsc::UnboundedReceiver<StoreRequest>,
    ) -> Result<Aside> {
        let mut aside = Aside::default();
        let (around, due) = (self.around(), self.due_by_the_threshold());
        let begun = Instant::now();
        let Connected {
            ready,
            file,
            dir,
            expected,
        } = connected;
        let (Some(taking), Local::Online(backend)) = (&mut self.taking, &mut self.backend) else {
            return Ok(aside);
        };
        let next = self.log.next();
        ensure!(self.reported == next, "a take beside slots that wait");
        let noted = Noted {
            next,
            marker: backend.applier.marker(),
            t_eff: self.log.t_eff(),
            needed_from: backend.needed_from.filter(|slot| *slot < next),
            touches: self.touches.clone(),
            backend_version: ready.backend_version.clone(),
            wal_written: self.status.wal_written.get() as i64,
            at: self.status.now(),
        };
        let copied = begun.elapsed();
        let (over, Backend { applier, reads, .. }) = (Notify::new(), &mut **backend);
        let snapshot = async {
            let snapshot = ready.begin(applier).await;
            over.notify_one();
            snapshot
        };
        let going = reads_go_on(reads, &self.acl, req, &over, &mut aside);
        let (snapshot, broken) = tokio::join!(snapshot, going);
        let held = begun.elapsed();
        self.status.takes.hold.observe(held);
        tracing::info!(next, ?held, ?copied, "the hold of a take is over");
        match (snapshot, broken) {
            (_, Some((error, reply))) => {
                self.send(StoreEvent::Recovering);
                drop(reply.send(Bytes::from_static(LOADING)));
                self.recover_read(error).await?;
            }
            (Err(error), None) => {
                // the file goes before the next try makes one
                drop(file);
                self.take_failed(error).await?;
            }
            (Ok(snapshot), None) => {
                self.points.hit(Failpoint::AfterTakeHold);
                let writer = Writer {
                    around,
                    points: self.points.clone(),
                    to: taking.to.clone(),
                    due: due.is_some_and(|at| at <= begun),
                    told: taking.told.clone(),
                };
                let work = writer.write(snapshot, file, noted, dir.clone(), expected);
                let work = Beside::new(taking.turn.clone(), work);
                let _file = Unnamed(dir);
                taking.step = Step::Write { work, _file };
            }
        }
        Ok(aside)
    }

    /// step 10: the log of the store begins at the file. then the file beside it is read, and the log of the node
    /// is cut
    fn keep(&mut self, kept: Kept) -> Result<()> {
        let Kept { next, bytes, kept } = kept;
        let around = self.around();
        let Some(taking) = &mut self.taking else {
            return Ok(());
        };
        let took = taking.since.elapsed();
        taking.done = Some(next);
        let adopts = taking.adopts;
        let backup = kept.is_none();
        tracing::info!(
            event = "base_file_taken",
            next,
            bytes,
            ?took,
            backup,
            adopts,
            "base file taken"
        );
        if !adopts {
            self.status.takes.kept(took, bytes);
        }
        let Some(newest) = kept else {
            self.took(took);
            self.take_ends();
            return Ok(());
        };
        let work = cut::beside(around, newest.sha256, true);
        taking.step = Step::Check(Beside::new(taking.turn.clone(), work));
        if !adopts {
            self.took(took);
        }
        self.status.bases.change(|known| {
            known.newest_is(Some(File {
                next,
                bytes,
                local_only: false,
            }));
            known.written = Some(newest.wal_written);
            known.holds = [known.holds[1].or(known.holds[0]), Some((next, newest.at))];
        });
        let below = self.cut(next, newest.touches)?;
        // a million slots take their time
        spawn_blocking(move || drop(below));
        self.points.hit(Failpoint::AfterTakeCut);
        Ok(())
    }

    async fn take_failed(&mut self, error: TakeError) -> Result<()> {
        let Some(taking) = &mut self.taking else {
            return Ok(());
        };
        match error {
            TakeError::Applier(error) => {
                self.send(StoreEvent::Recovering);
                self.recover_read(error).await?;
            }
            error if passes(&error) && taking.tries < TRIES => {
                let pause = self.timing.take_pause * (1 << taking.tries);
                tracing::info!(%error, ?pause, "a take begins again");
                taking.tries += 1;
                taking.step = Step::Pause(Instant::now() + pause);
            }
            error => self.take_fails(&error.to_string()),
        }
        Ok(())
    }

    fn take_fails(&mut self, why: &str) {
        let Some(mut taking) = self.taking.take() else {
            return;
        };
        let took = taking.since.elapsed();
        if taking.done.is_some() {
            // it dies with its answer
            self.status
                .bases
                .change(|known| known.no_cut = Some(NoCut::Failed));
            tracing::warn!(event = "log_not_cut", why, "the log keeps its slots");
            return;
        }
        tracing::warn!(event = "take_failed", why, ?took, "no base file taken");
        self.status.takes.ends(TakeEnd::Failed);
        // the operator hears of a backup that fails, and the schedule goes on
        if taking.to == TakeTo::Keep && !taking.adopts {
            self.failed_to_take();
        }
        let what = match taking.to {
            TakeTo::Keep => "base file",
            TakeTo::Backup { .. } => "backup",
        };
        // a backup that has its name is there, whatever failed behind it: the end of the take says so
        if !taking.told.named() {
            let why = backup::without_paths(&self.config, why);
            let answer = error_reply(&format!("no {what}: {why}"));
            // who asked can have gone
            drop(taking.reply.take().map(|reply| reply.send(answer)));
        }
    }

    /// its end answers who asked
    fn take_ends(&mut self) {
        self.taking = None;
    }

    /// a recovery begins: the backend that the take reads can be another one now. a file that has its name stays,
    /// and the next one brings its cut
    pub(super) fn give_take_up(&mut self) {
        if self
            .taking
            .take()
            .is_some_and(|taking| taking.done.is_none())
        {
            tracing::warn!(event = "take_failed", "a recovery ended a take");
            self.status.takes.ends(TakeEnd::GivenUp);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::basefile::tests::Fixture;

    /// a backup that a writer can name, and the take that waits for it
    struct Backup {
        fixture: Fixture,
        status: Arc<Status>,
        told: Arc<Told>,
        taking: Taking,
        answer: oneshot::Receiver<Bytes>,
    }

    fn backup() -> Backup {
        let status = crate::status::tests::status();
        let (reply, answer) = oneshot::channel();
        let told = Arc::new(Told::default());
        let turn = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let taking = Taking {
            reply: Some(reply),
            to: crate::store::tests::to_backup("unused".as_ref(), "a"),
            adopts: false,
            done: None,
            newest: None,
            tight: false,
            since: Instant::now(),
            tries: 0,
            step: Step::Pause(Instant::now()),
            turn: Arc::new((turn, oneshot::channel().0)),
            told: told.clone(),
            status: status.clone(),
        };
        Backup {
            fixture: Fixture::new(),
            status,
            told,
            taking,
            answer,
        }
    }

    /// what the writer does with the finished file
    fn name(fixture: &Fixture, status: &Status, told: &Told) -> (Result<(), Refusal>, Vec<String>) {
        let dir = fixture.root.path().join("backups");
        std::fs::create_dir(&dir).unwrap();
        let (ready, points) = (fixture.ready(4, "data"), Failpoints::new(false));
        let (part, to) = (dir.join("part"), dir.join("a.vrbackup"));
        let answer = Bytes::from_static(b"the name");
        let room = |_| Ok(());
        let named = told.name(status, &points, &ready, &part, &to, room, answer, (4, 1));
        let files = std::fs::read_dir(&dir).unwrap().flatten();
        let files = files.map(|file| file.file_name().into_string().unwrap());
        (named, files.collect())
    }

    #[test]
    fn a_take_that_is_dropped_before_the_name_gets_none_and_says_given_up() {
        let mut backup = backup();
        drop(backup.taking);
        assert_eq!(backup.answer.try_recv().unwrap(), error_reply(GIVEN_UP));
        assert!(backup.status.takes.last_backup().unwrap().file.is_none());
        let (named, files) = name(&backup.fixture, &backup.status, &backup.told);
        assert!(named.is_err() && files.is_empty(), "{named:?}, {files:?}");
    }

    #[test]
    fn a_take_that_is_dropped_behind_the_name_answers_with_it() {
        let mut backup = backup();
        let (named, files) = name(&backup.fixture, &backup.status, &backup.told);
        named.unwrap();
        assert_eq!(files, ["a.vrbackup"]);
        drop(backup.taking);
        assert_eq!(backup.answer.try_recv().unwrap(), "the name");
    }
}
