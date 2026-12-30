//! a node that is behind the logs of all others, or cannot have a base file of its own, takes one of another node
//! (docs/decisions.md C11, C12). one attempt at a time runs beside the actor, from the question to the store up to
//! the end of the install. the actor chooses the peer, judges the file, and writes the `Install` record before the
//! file gets its name

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::sync::{mpsc, oneshot};
use tokio::task::spawn_blocking;
use tokio::time::Instant;
use valkeyraft_core::config::ConfigBase;
use valkeyraft_proto::{Kind, Lineage, NodeId, Slot};

use super::Node;
use crate::api::{Fit, Stand, StoreRequest, Used};
use crate::basefile::{BaseDir, BaseFile, BaseMeta, Expected, Ready, Refusal, Sha256Value};
use crate::failpoints::{Failpoint, Failpoints};
use crate::status::{FetchStep, Status};
use crate::store::expected;
use crate::transfer::{Attempts, BaseNone, Need, Outcome, Peer, Reason, Requester};
use crate::transport::Transfer;

/// takes in a row that failed before a file of a peer has to do
const FAILED_TAKES: u32 = 3;
/// between two attempts, or two requests of one, that found the store or the log not ready
const REST: Duration = Duration::from_secs(1);

/// what a running attempt tells the actor
pub(super) enum Event {
    /// a good file is here. may it be used, and how?
    Judge {
        reason: Reason,
        meta: Box<BaseMeta>,
        sha256: Sha256Value,
        reply: oneshot::Sender<Result<Fit, No>>,
    },
    Ended(Result<End>),
}

/// why the core does not take a file
#[derive(Debug, PartialEq, Eq)]
pub(super) enum No {
    /// the log has come to its slot or past it, and this node does not need it any more
    Passed,
    /// the log or the backend comes to its slot by itself
    NotYet,
    /// it is of another history, or damaged behind its checks
    Other(String),
    /// this log has ended
    Ended,
}

pub(super) enum End {
    Installed,
    /// the store opens its backend, or the log went on by itself
    NotNow,
}

pub(super) struct Fetch {
    attempts: Attempts,
    /// the choice for the next attempt, and when it begins
    next: Option<(NodeId, Instant)>,
    /// the end of the last attempt, and whether it came too early
    ended: Option<Instant>,
    early: bool,
    /// when the last file was taken into use
    took: Option<Instant>,
    runs: bool,
    /// what the present series of attempts is for
    need: Option<Need>,
    /// the cursor at the last `NeedBase`, and whether a peer had such a file then
    asked: Option<(Slot, bool)>,
    /// the cursor of each peer, by its last heartbeat
    cursors: BTreeMap<NodeId, Slot>,
    to_actor: mpsc::UnboundedSender<Event>,
    events: mpsc::UnboundedReceiver<Event>,
}

impl Default for Fetch {
    fn default() -> Self {
        let (to_actor, events) = mpsc::unbounded_channel();
        Self {
            attempts: Attempts::default(),
            next: None,
            ended: None,
            early: false,
            took: None,
            runs: false,
            need: None,
            asked: None,
            cursors: BTreeMap::new(),
            to_actor,
            events,
        }
    }
}

impl Fetch {
    pub(super) async fn event(&mut self) -> Event {
        // this side has a sender too
        self.events.recv().await.expect("the sender of the actor")
    }

    pub(super) fn heard(&mut self, peer: NodeId, cursor: Slot) {
        self.cursors.insert(peer, cursor);
    }

    /// no table names it any more. an attempt with it ends by the end of its connection
    pub(super) fn forget(&mut self, peer: NodeId) {
        self.cursors.remove(&peer);
        self.next.take_if(|(next, _)| *next == peer);
    }
}

impl Node {
    /// the core needs a file, and nobody in the view has one
    pub(super) fn lacks_a_donor(&self) -> bool {
        // the cursor has moved since: the core goes on, or asks again
        self.fetch.asked == Some((self.core.cursor(), false))
    }

    /// `Output::NeedBase`, which the core repeats
    pub(super) fn needs_a_base(&mut self, lowest: Slot, donors: &[(NodeId, Slot)]) {
        self.fetch.asked = Some((self.core.cursor(), !donors.is_empty()));
        let reason = Reason::Behind;
        self.looks_for_a_base(Need { lowest, reason }, donors);
    }

    /// the log stands where the core asked for a file. it stands elsewhere once a peer has its slots after all
    fn is_behind(&self) -> bool {
        let asked = self.fetch.asked.map(|(cursor, _)| cursor);
        asked == Some(self.core.cursor())
    }

    /// in each tick: a file for a node that is not behind
    pub(super) fn lacks_a_file(&mut self) {
        // a restored log begins above slot 0 before its birth, and no file is of a history without a lineage. a node
        // without a table can be no member, so it goes by the word of the core alone
        if self.config.arbiter
            || self.fetch.runs
            || self.is_behind()
            || self.journal.header.lineage.is_none()
            || self.core.table_wait().is_some()
        {
            return;
        }
        if let Some(need) = self.cannot_take_one() {
            let donors = self.core.donors(need.lowest);
            // the newest one of its own is as good as one that no peer has
            if need.reason == Reason::NoFile || !donors.is_empty() {
                self.looks_for_a_base(need, &donors);
            }
        }
    }

    /// C11: the reasons *No file* and *Cannot take*. a node whose takes succeed has neither, at any write rate
    fn cannot_take_one(&self) -> Option<Need> {
        let bases = &self.status.bases;
        let known = bases.read();
        let waits = self.status.held().backend.kept();
        let base = self.core.base();
        if waits && known.newest.is_none() && base > 0 {
            let reason = Reason::NoFile;
            return Some(Need {
                lowest: base,
                reason,
            });
        }
        if !waits && known.failed < FAILED_TAKES {
            return None;
        }
        let pause = bases.pause_after(Duration::ZERO);
        if self.fetch.took.is_some_and(|took| took.elapsed() < pause) {
            return None;
        }
        let written = self.status.wal_written.get();
        let mut above = known;
        // nobody counted what an earlier life wrote. all of the log that is on the disk is no less than that
        let least = written as i64 - self.wal.bytes() as i64;
        above.written.get_or_insert(least);
        let (slots, bytes) = above.above(self.core.cursor(), written);
        let (most_slots, most_bytes) = bases.thresholds(known.newest.map_or(0, |file| file.bytes));
        (slots >= most_slots || bytes >= most_bytes).then(|| Need {
            lowest: known.newest.map_or(0, |file| file.next) + 1,
            reason: Reason::CannotTake,
        })
    }

    fn looks_for_a_base(&mut self, need: Need, donors: &[(NodeId, Slot)]) {
        let fetch = &mut self.fetch;
        // each member names the begin of its own log to a node without a table. that is one series, or a donor that
        // fails would come first again and again
        let same = self.core.table_wait().is_some()
            && fetch.need.is_some_and(|last| last.reason == need.reason);
        if fetch.need != Some(need) && !same {
            fetch.attempts = Attempts::default();
            fetch.next = None;
        }
        fetch.need = Some(need);
        if fetch.runs {
            return;
        }
        let have = |id| donors.iter().find(|(peer, _)| *peer == id).map(|d| d.1);
        let others = self.core.view().iter().copied();
        let peers = others
            // an arbiter has no file, and a node without a table knows it from an answer. a peer that an answer names is in
            // the view for a while before it is heard. an attempt at one of them costs the first master a pause
            .filter(|id| self.core.known_kind(*id) != Some(Kind::Arbiter))
            .filter_map(|id| {
                Some(Peer {
                    id,
                    have: have(id),
                    cursor: *fetch.cursors.get(&id)?,
                })
            });
        let now = Instant::now();
        let (peer, at) = match fetch.next {
            Some(next) => next,
            None => match fetch.attempts.next(&peers.collect::<Vec<_>>(), need) {
                Some((peer, pause)) => {
                    let least = if fetch.early { REST } else { Duration::ZERO };
                    (peer, fetch.ended.unwrap_or(now) + pause.max(least))
                }
                None => return,
            },
        };
        if now < at {
            fetch.next = Some((peer, at));
            self.status.fetches.step(FetchStep::Pause, Some(peer));
            return;
        }
        fetch.next = None;
        let Some(lineage) = self.journal.header.lineage else {
            return;
        };
        let attempt = self.attempt(need, lineage);
        self.fetch.runs = true;
        self.status.fetches.step(FetchStep::Ask, Some(peer));
        let dial = self.transport.dial_transfer(peer);
        tokio::spawn(async move {
            let to_actor = attempt.to_actor.clone();
            let ended = attempt.run(peer, dial).await;
            // an actor that has left needs no answer
            let _ = to_actor.send(Event::Ended(ended));
        });
    }

    fn attempt(&self, need: Need, lineage: Lineage) -> Attempt {
        Attempt {
            need,
            recorded: self.journal.header.install,
            cursor: self.core.cursor(),
            dir: self.journal.bases.clone().expect("open since the start"),
            expected: expected(&self.config, lineage),
            keep: Duration::from_secs(self.config.lifecycle.transfer_part_keep_s),
            status: self.status.clone(),
            points: self.failpoints.clone(),
            to_store: self.to_store.clone(),
            to_actor: self.fetch.to_actor.clone(),
        }
    }

    pub(super) fn fetched(&mut self, event: Event) -> Result<()> {
        match event {
            Event::Judge {
                reason,
                meta,
                sha256,
                reply,
            } => {
                let judged = self.fits(reason, &meta, sha256);
                if judged == Ok(Fit::Above) {
                    self.journal.installs(&mut self.wal, meta.next, sha256)?;
                    self.failpoints.hit(Failpoint::AfterInstallRecord);
                }
                // an attempt that has ended leaves a record that does nothing
                let _ = reply.send(judged);
            }
            Event::Ended(ended) => {
                self.fetch.runs = false;
                self.fetch.ended = Some(Instant::now());
                self.status.fetches.step(FetchStep::Idle, None);
                self.fetch.early = matches!(ended, Ok(End::NotNow));
                match ended {
                    Ok(end) => {
                        self.fetch.attempts = Attempts::default();
                        if matches!(end, End::Installed) {
                            self.fetch.took = self.fetch.ended;
                        }
                    }
                    Err(error) => {
                        if is_refusal(&error) {
                            self.status.fetches.refused.add(1);
                        }
                        let error = format!("{error:#}");
                        tracing::warn!(event = "fetch_failed", error, "no base file came");
                    }
                }
            }
        }
        Ok(())
    }

    /// C12, how a good file is used. nothing here rests on the word of the peer: its slot, its table and its t_eff are
    /// judged by the own log. a download can take hours, so its reason is judged again too
    fn fits(&self, reason: Reason, meta: &BaseMeta, sha256: Sha256Value) -> Result<Fit, No> {
        let (core, next) = (&self.core, meta.next);
        if next > core.cursor() {
            self.takes(&meta.config, meta.t_eff)?;
            let recorded = self.journal.header.install == Some((next, sha256));
            // the peers have those slots, and an install drops what this node knows of its own writes
            return match reason == Reason::Behind && self.is_behind() || recorded {
                true => Ok(Fit::Above),
                false => Err(No::NotYet),
            };
        }
        if self.status.ended.get().is_some() {
            return Err(No::Ended);
        }
        let (runs, known) = (self.gives_files(), self.status.bases.read());
        let cannot_take = reason == Reason::CannotTake && known.failed >= FAILED_TAKES;
        let has_newer = known.newest.is_some_and(|newest| next <= newest.next);
        if next < core.base() || runs && !cannot_take || has_newer {
            return Err(No::Passed);
        }
        let ours = match next == core.base() {
            true => core.base_t_eff(),
            false => next.checked_sub(1).and_then(|last| core.t_eff_at(last)),
        };
        if core.config_at(next) != meta.config || ours.is_some_and(|ours| ours != meta.t_eff) {
            let why = format!("the log of this node gives another table or t_eff at slot {next}");
            return Err(No::Other(why));
        }
        // LL5: a file of the log above its backend is no proof of that backend
        match runs && self.applied.is_none_or(|applied| applied + 1 < next) {
            true => Err(No::NotYet),
            false => Ok(Fit::Within),
        }
    }

    /// what only the core knows of a file: `Core::install` panics on each of the first three
    pub(super) fn takes(&self, config: &ConfigBase, t_eff: u64) -> Result<(), No> {
        let core = &self.core;
        if self.status.ended.get().is_some() {
            return Err(No::Ended);
        }
        if config.at <= core.cursor() {
            return Err(No::Passed);
        }
        core.takes_base(config).map_err(No::Other)?;
        let last = core.cursor().checked_sub(1);
        let ours = last.and_then(|last| core.t_eff_at(last));
        match ours.or(core.base_t_eff()).filter(|ours| *ours > t_eff) {
            Some(ours) => Err(No::Other(format!(
                "its t_eff is {t_eff}, and that of a slot below it is {ours}"
            ))),
            None => Ok(()),
        }
    }
}

/// the file is the reason, and no connection, disk or answer
fn is_refusal(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(Refusal::Damaged(_) | Refusal::BadRdb { .. } | Refusal::Unusable(_))
    )
}

struct Attempt {
    need: Need,
    /// the file that the last `Install` record names
    recorded: Option<(Slot, Sha256Value)>,
    cursor: Slot,
    dir: Arc<BaseDir>,
    expected: Expected,
    keep: Duration,
    status: Arc<Status>,
    points: Arc<Failpoints>,
    to_store: mpsc::UnboundedSender<StoreRequest>,
    to_actor: mpsc::UnboundedSender<Event>,
}

/// a file that helps, with all its bytes
enum Here {
    /// under its name: a stop came after the rename
    Named(BaseFile),
    Unnamed(Ready),
}

impl Attempt {
    async fn run(
        &self,
        peer: NodeId,
        dial: Option<impl Future<Output = Result<Transfer>>>,
    ) -> Result<End> {
        // a store that opens its backend, replays or loads answers after it
        let (reply, answer) = oneshot::channel();
        let _ = self.to_store.send(StoreRequest::Stands(reply));
        match answer.await? {
            Stand::Opens => return Ok(End::NotNow),
            // it takes one by itself
            Stand::Runs if self.need.reason == Reason::NoFile => return Ok(End::NotNow),
            // C11: this one can work
            Stand::Takes if self.need.reason != Reason::Behind => return Ok(End::NotNow),
            Stand::Runs | Stand::Takes | Stand::Waits => {}
        }
        let here = match self.here().await? {
            Some(here) => here,
            None => {
                let dial = dial.with_context(|| {
                    format!(
                        "node {peer} is cut off, or no address of it is known here (peer_addrs)"
                    )
                })?;
                let fetched = dial.await?.with(|stream| self.fetch(peer, stream)).await;
                Here::Unnamed(fetched.with_context(|| format!("from node {peer}"))?)
            }
        };
        let file = match &here {
            Here::Named(file) => file,
            Here::Unnamed(ready) => ready.file(),
        };
        let (reply, answer) = oneshot::channel();
        let _ = self.to_actor.send(Event::Judge {
            reason: self.need.reason,
            meta: Box::new(file.meta().clone()),
            sha256: file.sha256(),
            reply,
        });
        self.status.fetches.step(FetchStep::Name, Some(peer));
        let (fit, file) = match (answer.await?, here) {
            (Ok(fit), Here::Named(file)) => (fit, file),
            (Ok(fit), Here::Unnamed(ready)) => (fit, self.name(ready).await?),
            // it stays as it is, and the next attempt finds it here
            (Err(No::NotYet), _) => return Ok(End::NotNow),
            (Err(No::Passed), Here::Unnamed(ready)) => {
                self.dir.discard(ready)?;
                return Ok(End::NotNow);
            }
            (Err(No::Passed), Here::Named(_)) => return Ok(End::NotNow),
            (Err(No::Other(why)), here) => {
                // the next request names it, and the donor offers another one
                match &here {
                    Here::Named(file) => self.dir.reject(file)?,
                    Here::Unnamed(ready) => self.dir.reject(ready.file())?,
                }
                return Err(Refusal::Unusable(why).into());
            }
            (Err(No::Ended), _) => bail!("the log of this node has ended"),
        };
        self.points.hit(Failpoint::AfterFetchRename);
        self.status.fetches.step(FetchStep::Install, Some(peer));
        self.use_file(Box::new(file), fit).await
    }

    /// the store judges the file by its own state each time, and by nothing that was judged before
    async fn use_file(&self, mut file: Box<BaseFile>, fit: Fit) -> Result<End> {
        loop {
            let (reply, answer) = oneshot::channel();
            let request = StoreRequest::Install { file, fit, reply };
            let _ = self.to_store.send(request);
            file = match answer.await? {
                Used::Yes => {
                    self.status.fetches.took(self.need.reason);
                    return Ok(End::Installed);
                }
                Used::Passed => return Ok(End::NotNow),
                Used::Later(file) => file,
                Used::No => bail!("the store did not take the base file"),
            };
            if self.status.ended.get().is_some() {
                bail!("the log of this node has ended");
            }
            tokio::time::sleep(REST).await;
        }
    }

    /// what an earlier attempt or an earlier life left
    async fn here(&self) -> Result<Option<Here>> {
        let (dir, expected, keep) = (self.dir.clone(), self.expected.clone(), self.keep);
        let (lowest, cursor, recorded) = (self.need.lowest, self.cursor, self.recorded);
        spawn_blocking(move || {
            // C4: any other one waits until the log reaches it, whatever it is
            let listed = dir.list(&expected, 0, cursor)?;
            let mut waiting = listed.waiting.into_iter();
            if let Some(file) =
                waiting.find(|file| recorded == Some((file.meta().next, file.sha256())))
            {
                return Ok(Some(Here::Named(file)));
            }
            let mut found = None;
            // while a complete one waits no other download begins
            for ready in dir.resume_downloads(&expected, keep)? {
                if ready.file().meta().next >= lowest && found.is_none() {
                    found = Some(Here::Unnamed(ready));
                } else {
                    dir.discard(ready)?;
                }
            }
            Ok(found)
        })
        .await?
    }

    async fn fetch(&self, peer: NodeId, stream: impl crate::tls::Duplex) -> Result<Ready> {
        self.status.fetches.step(FetchStep::Download, Some(peer));
        let mut requester = Requester::new(
            self.dir.clone(),
            Some(self.expected.clone()),
            self.status.fetches.progress.clone(),
            self.points.clone(),
        );
        let (status, dir) = (self.status.clone(), self.dir.clone());
        requester.free = Arc::new(move || status.bases.free_in(dir.path()));
        match requester
            .fetch(stream, self.need, self.cursor, None)
            .await?
        {
            Outcome::Ready(ready) => {
                self.points.hit(Failpoint::AfterFetchComplete);
                let next = ready.file().meta().next;
                let bytes = ready.file().file_len();
                tracing::info!(
                    event = "base_fetched",
                    peer,
                    next,
                    bytes,
                    "a base file came"
                );
                Ok(*ready)
            }
            Outcome::None(BaseNone::None) => bail!("it has no file"),
            Outcome::None(BaseNone::Later) => bail!("it takes a file now"),
            Outcome::None(BaseNone::Busy) => bail!("it serves another node"),
            Outcome::NoRoom(why) => bail!(why),
        }
    }

    /// reads the file once more, so not on a thread of the runtime. as for a take, a log that is given up and
    /// the name of a file exclude each other
    async fn name(&self, ready: Ready) -> Result<BaseFile> {
        let (dir, expected) = (self.dir.clone(), self.expected.clone());
        let status = self.status.clone();
        spawn_blocking(move || {
            let decide = || {
                let naming = status.naming();
                match status.ended.get() {
                    None => Ok(naming),
                    Some(_) => Err(Refusal::Busy("the log of this node has ended".into())),
                }
            };
            Ok(dir.publish_if(ready, &expected, decide)?)
        })
        .await?
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::atomic::Ordering::Release;

    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use valkeyraft_core::config::ConfigState;
    use valkeyraft_core::peers::{PeerRecord, Why};
    use valkeyraft_core::{Core, CoreConfig, Heartbeat, Msg, Output};

    use super::super::cut::tests::{cut, entry, node_with};
    use super::super::tests::{open, peer_test_config, serving_node};
    use super::*;
    use crate::basefile::{Origin, TouchTable};
    use crate::status::File;
    use crate::testing::WAIT;

    fn meta(node: &Node, next: Slot) -> Box<BaseMeta> {
        let config = node.core.config_at(node.core.base());
        Box::new(BaseMeta {
            version: BaseMeta::VERSION,
            cluster_name: "test".into(),
            lineage: node.journal.header.lineage.expect("a lineage"),
            level: 1,
            profile: valkeyraft_backend::PROFILE.into(),
            backend_version: "9.2.2".into(),
            rdb_version: crate::basefile::RDB_VERSION,
            next,
            marker: None,
            t_eff: 7,
            needed_from: None,
            config: ConfigBase { at: next, ..config },
            taken_by: 1,
            taken_ms: 0,
            origin: Origin::Take,
            source: None,
        })
    }

    fn step(node: &Node) -> (String, serde_json::Value) {
        let shown = node.status.base_files(0);
        let of = |wanted| {
            shown
                .iter()
                .find(|(name, _)| *name == wanted)
                .unwrap()
                .1
                .clone()
        };
        (
            of("base_fetch").as_str().unwrap().into(),
            of("base_fetch_from"),
        )
    }

    /// a small kept file of this node
    pub(in crate::node) fn publish(node: &Node, next: Slot) -> BaseFile {
        let bases = node.journal.bases.clone().unwrap();
        let mut bytes = b"VALKEY081\xff".to_vec();
        let crc = valkeyraft_backend::rdb_crc64(0, &bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        let mut take = bases.take().unwrap();
        take.write(&bytes).unwrap();
        let meta = BaseMeta {
            rdb_version: 81,
            t_eff: 0,
            ..*meta(node, next)
        };
        let ready = take
            .finish(&TouchTable::default(), &meta, |_| Ok(()))
            .unwrap();
        let lineage = node.journal.header.lineage.unwrap();
        bases
            .publish(ready, &expected(&node.config, lineage))
            .unwrap()
    }

    /// the end of the attempt under way, in a turn of the actor
    async fn ends(node: &mut Node) {
        let event = timeout(WAIT, node.fetch.event()).await.expect("an end");
        assert!(matches!(event, Event::Ended(_)));
        node.fetched(event).unwrap();
    }

    /// one attempt at a time, by the present choice and not before its pause is over. the core repeats its word, and
    /// a store that cannot install costs no peer a byte
    #[tokio::test]
    async fn the_word_of_the_core_begins_one_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, mut store) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let lowest = node.core.cursor() + 1;
        assert!(!node.lacks_a_donor());
        let mut asks = async |stand| match store.recv().await {
            Some(StoreRequest::Stands(reply)) => reply.send(stand).unwrap(),
            _ => panic!("no question"),
        };

        node.needs_a_base(lowest, &[]);
        node.needs_a_base(lowest, &[]);
        assert!(node.lacks_a_donor(), "no peer has a file");
        // by the cursor, and the lower id on a tie
        assert_eq!(step(&node).1, 1);
        asks(Stand::Opens).await;
        ends(&mut node).await;
        assert_eq!(step(&node), ("idle".into(), serde_json::Value::Null));

        // the store was not ready, and it is not asked in each turn
        node.needs_a_base(lowest, &[(2, lowest)]);
        assert!(!node.lacks_a_donor() && !node.fetch.runs);
        assert_eq!(step(&node), ("pause".into(), 2.into()));
        tokio::time::sleep_until(node.fetch.next.unwrap().1).await;
        // node 2 is down. the next one of the ranking gets its turn after the pause
        node.needs_a_base(lowest, &[(2, lowest)]);
        assert_eq!(step(&node), ("ask".into(), 2.into()));
        asks(Stand::Runs).await;
        ends(&mut node).await;
        node.needs_a_base(lowest, &[(2, lowest)]);
        assert_eq!(step(&node), ("pause".into(), 1.into()));
        assert!(!node.fetch.runs);
        let (_, at) = node.fetch.next.expect("a choice");
        tokio::time::sleep_until(at).await;
        node.needs_a_base(lowest, &[(2, lowest)]);
        assert!(node.fetch.runs);

        asks(Stand::Opens).await;
        ends(&mut node).await;

        // the store takes one itself, which can work
        let need = Need {
            lowest: 1,
            reason: Reason::CannotTake,
        };
        node.looks_for_a_base(need, &[(2, lowest)]);
        tokio::time::sleep_until(node.fetch.next.unwrap().1).await;
        node.looks_for_a_base(need, &[(2, lowest)]);
        asks(Stand::Takes).await;
        ends(&mut node).await;
        assert!(std::mem::take(&mut node.fetch.early));

        // the log went on, so this is another file
        node.fetch.runs = false;
        node.needs_a_base(lowest + 5, &[(2, lowest + 5)]);
        assert_eq!((node.fetch.runs, step(&node).1), (true, 2.into()));
        assert!(!node.lacks_a_donor());
    }

    /// C11: a node that serves and whose takes succeed asks nobody, however long its log is. one that waits, or whose
    /// takes fail, asks at a threshold of C8 and not before the shortest time between two files has passed
    #[tokio::test]
    async fn a_node_asks_for_a_file_that_it_cannot_take() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
        let bases = |node: &Node, failed, newest: Option<Slot>| {
            node.status.bases.change(|known| {
                known.failed = failed;
                known.newest = newest.map(|next| File {
                    next,
                    bytes: 1,
                    local_only: false,
                });
                known.written = Some(node.status.wal_written.get() as i64);
            });
        };
        let asks = |node: &Node| {
            node.cannot_take_one()
                .map(|need| (need.reason, need.lowest))
        };
        let enough = node.status.bases.thresholds(0).1;
        let waits = |node: &Node| {
            node.status
                .backend_kept(3, crate::status::Backend::KeptAhead)
        };
        for (failed, kept, newest, bytes, want) in [
            (0, false, None, 0, None),
            (0, false, None, enough, None),
            (2, false, Some(4), enough, None),
            (3, false, Some(4), enough - 1, None),
            (3, false, Some(4), enough, Some((Reason::CannotTake, 5))),
            (0, true, Some(4), 0, None),
            (0, true, Some(4), enough, Some((Reason::CannotTake, 5))),
            // the log begins at slot 0, so it has all that a file would give
            (0, true, None, 0, None),
            (0, true, None, enough, Some((Reason::CannotTake, 1))),
        ] {
            node.status.backend_open();
            if kept {
                waits(&node);
            }
            bases(&node, failed, newest);
            node.status.wal_written.add(bytes);
            assert_eq!(asks(&node), want, "{failed} {kept} {newest:?} {bytes}");
        }
        // nobody counted what an earlier life wrote above the file, so the segments on the disk count
        let elsewhere = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = peer_test_config(&elsewhere, &peer).await;
        config.lifecycle.base_every_bytes = 1;
        let after_start = open(config).await;
        waits(&after_start);
        for (written, want) in [
            (Some(after_start.status.wal_written.get() as i64), None),
            (None, Some((Reason::CannotTake, 1))),
        ] {
            let bases = &after_start.status.bases;
            bases.change(|known| known.written = written);
            assert_eq!(asks(&after_start), want);
        }

        bases(&node, 0, None);
        node.status.wal_written.add(enough);
        node.fetch.took = Some(Instant::now());
        assert_eq!(asks(&node), None, "too soon after the last file");
        node.fetch.took = None;
        // no peer has a file. an attempt would only count its failures
        node.lacks_a_file();
        assert!(node.fetch.next.is_none() && !node.fetch.runs);

        assert_eq!(cut(&mut node, 6, 105), Ok(()));
        assert_eq!(asks(&node), Some((Reason::NoFile, 6)));
        // the word of the core goes first
        node.fetch.asked = Some((node.core.cursor(), false));
        node.lacks_a_file();
        assert!(!node.fetch.runs);
        node.fetch.asked = None;
        // a restored log before its birth
        let lineage = node.journal.header.lineage.take();
        node.lacks_a_file();
        assert_eq!(node.fetch.need, None);
        node.journal.header.lineage = lineage;
        // any peer can take one when it is asked
        node.lacks_a_file();
        assert!(node.fetch.runs);
        assert_eq!(node.fetch.need.map(|need| need.lowest), Some(6));
        // the file of a kept backend is no lack
        bases(&node, 0, Some(6));
        assert_eq!(asks(&node), None);
    }

    /// a node without a table asks from the slot that the core names, which is above its cursor + 1 when the
    /// logs of the others are cut or the history begins after a recovery. a reason of its own store changes nothing
    #[tokio::test]
    async fn a_node_without_a_table_asks_from_the_slot_of_the_core() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, Vec::new(), 0).await;
        node.core = Core::new(CoreConfig::candidate(0, 7));
        node.needs_a_base(100, &[]);
        assert!(
            node.lacks_a_donor() && !node.fetch.runs,
            "nobody is in the view"
        );
        node.status.bases.change(|known| {
            (known.failed, known.written) = (3, Some(0));
        });
        node.status.wal_written.add(1 << 40);
        assert!(node.cannot_take_one().is_some());
        node.lacks_a_file();
        let behind = Need {
            lowest: 100,
            reason: Reason::Behind,
        };
        assert_eq!(node.fetch.need, Some(behind));
    }

    /// a new node hears the arbiter first, and that answer says who it is. it is not asked, so the first master with a
    /// file does not wait for the pause after a failed attempt. an attempt that fails at the master has that pause
    #[tokio::test]
    async fn a_new_node_beside_an_arbiter_asks_a_master_at_once() {
        const MASTER: NodeId = 1;
        const ARBITER: NodeId = 2;
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        drop(peer);
        let (to_store, mut store) = mpsc::unbounded_channel();
        node.to_store = to_store;

        node.core.drain();
        let now = node.now_ms();
        node.core.on_message(now, ARBITER, Msg::BaseReq);
        let answer = node.core.drain().into_iter().find_map(|out| match out {
            Output::Send {
                msg: Msg::Base(base),
                ..
            } => Some(base),
            _ => None,
        });
        let mut answer = answer.expect("a member answers");
        (answer.log.at, answer.now.at) = (100, 150);
        // a history without this node, and then its addition
        let me = node.config.node_id;
        let birth = answer.birth.as_mut().expect("a birth list");
        birth.uids.retain(|(id, _)| *id != me);
        answer.lineage = Some(birth.lineage(&node.config.cluster_name));
        answer.now.current.epoch += 1;
        for member in &mut answer.now.current.members {
            if member.id == ARBITER {
                member.kind = Kind::Arbiter;
            }
            member.voting = member.id != me;
        }

        node.core = Core::new(CoreConfig {
            cluster: node.config.cluster_name.clone(),
            ..CoreConfig::candidate(me, 7)
        });
        node.fetch = Fetch::default();
        let hears = |node: &mut Node, now, peer: NodeId, have| {
            let beat = Heartbeat {
                uid: peer.into(),
                cursor: 150,
                joined: true,
                born: true,
                have,
                ..Heartbeat::default()
            };
            node.core.on_link_up(now, peer);
            node.core.on_message(now, peer, Msg::Heartbeat(beat));
            node.fetch.heard(peer, 150);
        };
        let word = |node: &mut Node| {
            let needs = node.core.drain().into_iter().filter_map(|out| match out {
                Output::NeedBase { lowest, donors } => Some((lowest, donors)),
                _ => None,
            });
            for (lowest, donors) in needs {
                node.needs_a_base(lowest, &donors);
            }
        };
        hears(&mut node, 0, ARBITER, None);
        node.core.tick(50);
        node.core.on_message(60, ARBITER, Msg::Base(answer));
        word(&mut node);
        assert!(node.lacks_a_donor() && !node.fetch.runs, "nobody to ask");

        hears(&mut node, 70, MASTER, Some(150));
        node.core.tick(100);
        word(&mut node);
        assert_eq!(step(&node), ("ask".into(), MASTER.into()));

        match store.recv().await {
            Some(StoreRequest::Stands(reply)) => reply.send(Stand::Waits).unwrap(),
            _ => panic!("no question"),
        }
        ends(&mut node).await;
        node.needs_a_base(100, &[(MASTER, 150)]);
        assert_eq!(step(&node), ("pause".into(), MASTER.into()));
        let (_, at) = node.fetch.next.expect("a choice");
        assert_eq!(at - node.fetch.ended.unwrap(), Duration::from_secs(1));
    }

    /// LL4, C12: a file at or below the cursor is judged by the own log, and by what the own store runs
    #[tokio::test]
    async fn a_file_of_the_own_log_is_judged_by_that_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = node_with(&dir, (0..10).map(entry).collect(), 8).await;
        let file = |node: &Node, next, t_eff| {
            Box::new(BaseMeta {
                t_eff,
                ..*meta(node, next)
            })
        };
        let judge = |node: &Node, reason, meta: &BaseMeta| node.fits(reason, meta, [9; 32]);
        let good = file(&node, 8, 107);
        let mut other_table = good.clone();
        other_table.config.current.epoch += 1;
        node.status
            .bases
            .change(|known| known.failed = FAILED_TAKES);
        node.fetch.asked = Some((10, true));
        for (confirmed, reason, file, want) in [
            (true, Reason::CannotTake, &good, Ok(Fit::Within)),
            (true, Reason::NoFile, &good, Err(No::Passed)),
            (true, Reason::Behind, &good, Err(No::Passed)),
            (false, Reason::Behind, &good, Ok(Fit::Within)),
            // the store has applied 8 slots
            (
                true,
                Reason::CannotTake,
                &file(&node, 9, 108),
                Err(No::NotYet),
            ),
            (
                false,
                Reason::CannotTake,
                &file(&node, 10, 109),
                Ok(Fit::Within),
            ),
            // the peers have the slots between
            (
                false,
                Reason::CannotTake,
                &file(&node, 12, 200),
                Err(No::NotYet),
            ),
            (false, Reason::Behind, &file(&node, 12, 200), Ok(Fit::Above)),
        ] {
            node.backend_online = confirmed;
            node.status.backend_confirmed.store(confirmed, Release);
            let judged = judge(&node, reason, file);
            assert_eq!(judged, want, "{confirmed} {reason:?} {}", file.next);
        }
        for bad in [&file(&node, 8, 108), &other_table] {
            let judged = judge(&node, Reason::CannotTake, bad);
            assert!(matches!(judged, Err(No::Other(_))), "{judged:?}");
        }
        // a download takes its time. a peer had the slots after all, the own takes work again, or one has a newer file
        node.fetch.asked = Some((9, true));
        let above = file(&node, 12, 200);
        assert_eq!(judge(&node, Reason::Behind, &above), Err(No::NotYet));
        for (runs, failed, newest, want) in [
            (true, FAILED_TAKES - 1, 4, Err(No::Passed)),
            (false, FAILED_TAKES - 1, 4, Ok(Fit::Within)),
            (true, FAILED_TAKES, 7, Ok(Fit::Within)),
            (true, FAILED_TAKES, 8, Err(No::Passed)),
            (false, FAILED_TAKES, 9, Err(No::Passed)),
        ] {
            node.backend_online = runs;
            node.status.backend_confirmed.store(runs, Release);
            node.status.bases.change(|known| {
                known.failed = failed;
                known.newest = Some(File {
                    next: newest,
                    bytes: 1,
                    local_only: false,
                });
            });
            let judged = judge(&node, Reason::CannotTake, &good);
            assert_eq!(judged, want, "{runs} {failed} {newest}");
        }
        node.status.bases.change(|known| known.newest = None);
        node.backend_online = false;
        // LL5: the record names it, so the slots up to it are lost here
        node.journal.header.install = Some((12, [9; 32]));
        let recorded = judge(&node, Reason::NoFile, &file(&node, 12, 200));
        assert_eq!(recorded, Ok(Fit::Above));
        node.backend_online = true;
        assert_eq!(cut(&mut node, 8, 107), Ok(()));
        for (file, want) in [
            (file(&node, 8, 107), Ok(Fit::Within)),
            (file(&node, 7, 106), Err(No::Passed)),
        ] {
            assert_eq!(judge(&node, Reason::CannotTake, &file), want);
        }
    }

    /// LL5: the record is on the disk before the file can get its name, and there is none for a file that the log does
    /// not take
    #[tokio::test]
    async fn the_record_of_an_install_comes_before_the_name() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let judge = |node: &mut Node, meta: Box<BaseMeta>| {
            let (reply, mut answer) = oneshot::channel();
            let sha256 = [9; 32];
            let judge = Event::Judge {
                reason: Reason::Behind,
                meta,
                sha256,
                reply,
            };
            node.fetched(judge).unwrap();
            answer.try_recv().unwrap()
        };
        node.fetch.asked = Some((node.core.cursor(), true));
        // one that runs its backend is not behind any more and takes its own files
        node.store_started = true;
        let confirmed = |node: &Node, is| node.status.backend_confirmed.store(is, Release);
        confirmed(&node, true);
        let at_cursor = meta(&node, node.core.cursor());
        assert_eq!(judge(&mut node, at_cursor), Err(No::Passed));
        confirmed(&node, false);
        let mut later = meta(&node, node.core.cursor());
        later.t_eff = node.core.base_t_eff().unwrap();
        assert_eq!(judge(&mut node, later.clone()), Ok(Fit::Within));
        later.t_eff += 1;
        assert!(matches!(judge(&mut node, later), Err(No::Other(_))));
        assert_eq!(node.journal.header.install, None);
        let good = meta(&node, 20);
        let mut elsewhere = good.config.clone();
        elsewhere.current.members[1].addr = "elsewhere:1".into();
        // the reader of the log refuses these two, so they may not come into it
        let (mut nobody, mut nobody_later) = (good.config.clone(), good.config.clone());
        nobody.current.members.clear();
        nobody_later.pending = Some(ConfigState {
            epoch: 1,
            start: 200,
            members: Vec::new(),
            ..good.config.current.clone()
        });
        let no_owner = "gives its slots no owner";
        for (config, want) in [
            (elsewhere, "is not the one"),
            (nobody, no_owner),
            (nobody_later, no_owner),
        ] {
            let other = Box::new(BaseMeta {
                config,
                ..*good.clone()
            });
            let judged = judge(&mut node, other);
            assert!(
                matches!(&judged, Err(No::Other(why)) if why.contains(want)),
                "{judged:?}"
            );
            assert_eq!(node.journal.header.install, None);
        }

        let syncs = node.wal.syncs();
        assert_eq!(judge(&mut node, good), Ok(Fit::Above));
        assert!(node.wal.syncs() > syncs);
        assert_eq!(node.journal.header.install, Some((20, [9; 32])));
    }

    /// the store answers by its state of now, so the attempt asks until it can say yes or no
    #[tokio::test]
    async fn a_file_that_comes_too_early_is_offered_again() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, mut store) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let need = Need {
            lowest: 1,
            reason: Reason::CannotTake,
        };
        let attempt = node.attempt(need, node.journal.header.lineage.unwrap());
        for (last, installed) in [(Used::Yes, true), (Used::Passed, false)] {
            let used = attempt.use_file(Box::new(publish(&node, 4)), Fit::Within);
            let answers = async {
                let mut asked = 0;
                let mut last = Some(last);
                while let Some(StoreRequest::Install { file, reply, .. }) = store.recv().await {
                    asked += 1;
                    let _ = match asked {
                        1 => reply.send(Used::Later(file)),
                        _ => reply.send(last.take().expect("asked once more")),
                    };
                    if asked == 2 {
                        break;
                    }
                }
            };
            let both = timeout(WAIT, async { tokio::join!(used, answers).0 });
            let end = both.await.expect("it asks once more");
            assert_eq!(matches!(end.unwrap(), End::Installed), installed);
        }
        let taken: u64 = node
            .status
            .fetches
            .by_reason()
            .map(|(_, taken)| taken)
            .sum();
        assert_eq!(taken, 1);

        let ended = PeerRecord::RolledBack {
            peer: 1,
            why: Why::Votes { had: 4, seen: 8 },
        };
        node.stop_voting(ended);
        let used = attempt.use_file(Box::new(publish(&node, 4)), Fit::Within);
        let answer = async {
            let Some(StoreRequest::Install { file, reply, .. }) = store.recv().await else {
                panic!("no request")
            };
            let _ = reply.send(Used::Later(file));
        };
        let ended = timeout(WAIT, async { tokio::join!(used, answer).0 });
        assert!(ended.await.expect("an end").is_err());
    }

    /// C4: a file above the log waits until the log reaches it. only the one that the own `Install` record names, by
    /// slot and by bytes, is taken from the directory
    #[tokio::test]
    async fn only_the_recorded_file_is_taken_from_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let lineage = node.journal.header.lineage.unwrap();
        let bases = node.journal.bases.clone().unwrap();
        let of = expected(&node.config, lineage);
        let [low, high] = [20, 30].map(|next| publish(&node, next));
        let need = Need {
            lowest: node.core.cursor() + 1,
            reason: Reason::Behind,
        };
        let files = || bases.list(&of, 0, node.core.cursor()).unwrap().waiting;
        for (recorded, taken) in [
            (None, None),
            (Some((30, low.sha256())), None),
            (Some((20, [9; 32])), None),
            (Some((20, low.sha256())), Some(20)),
            (Some((30, high.sha256())), Some(30)),
        ] {
            node.journal.header.install = recorded;
            let here = node.attempt(need, lineage).here().await.unwrap();
            let here = here.map(|here| match here {
                Here::Named(file) => file.meta().next,
                Here::Unnamed(_) => panic!("a download"),
            });
            assert_eq!(here, taken, "{recorded:?}");
            assert_eq!(files().len(), 2);
        }
    }

    /// C12: the actor says no to a download that has no name yet
    #[tokio::test]
    async fn a_rejected_download_of_an_attempt_becomes_the_bad_file() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        let (to_store, mut store) = mpsc::unbounded_channel();
        node.to_store = to_store;
        let lineage = node.journal.header.lineage.unwrap();
        let bases = node.journal.bases.clone().unwrap();
        // an earlier attempt left a complete download
        let file = publish(&node, 20);
        let bytes = std::fs::read(file.path()).unwrap();
        std::fs::remove_file(file.path()).unwrap();
        let mut download = bases
            .download(20, bytes.len() as u64, file.sha256())
            .unwrap();
        download.write(&bytes).unwrap();
        let of = expected(&node.config, lineage);
        drop(bases.complete(download, &of).unwrap());

        let need = Need {
            lowest: node.core.cursor() + 1,
            reason: Reason::Behind,
        };
        let attempt = node.attempt(need, lineage);
        let run = attempt.run(2, None::<std::future::Ready<Result<Transfer>>>);
        let answers = async {
            let Some(StoreRequest::Stands(reply)) = store.recv().await else {
                panic!("no question")
            };
            let _ = reply.send(Stand::Waits);
            let Event::Judge { reply, .. } = node.fetch.event().await else {
                panic!("nothing to judge")
            };
            let _ = reply.send(Err(No::Other("another table".into())));
        };
        let both = timeout(WAIT, async { tokio::join!(run, answers).0 });
        assert!(both.await.expect("an end").is_err());
        let mut names: Vec<_> = std::fs::read_dir(bases.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["00000000000000000020.bad", "refused"]);
    }

    /// C12, C14: the log of a restored node moves to a file of a peer, and its next start still knows the restore: the
    /// first state, and the file of the restore as one of its own
    #[tokio::test]
    async fn a_restored_node_goes_on_from_the_file_of_a_peer() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::restore::tests::restored(dir.path(), "test");
        config.peer_addr = "127.0.0.1:0".into();
        let start = async || {
            let status = Arc::new(Status::new(&config));
            let opened = super::super::wal::open(&config, &status).unwrap();
            let points = Arc::new(Failpoints::new(false));
            let acl = Arc::new(crate::auth::Acl::open());
            let to_store = mpsc::unbounded_channel().0;
            Node::from_wal(config.clone(), to_store, points, acl, status, opened, None)
                .await
                .unwrap()
        };
        let mut node = start().await;
        let first = node.core.life().first;
        assert_eq!((node.core.base(), node.core.cursor()), (9, 9));
        let bases = node.journal.bases.clone().unwrap();
        let of = expected(&node.config, node.journal.header.lineage.unwrap());
        let own = bases.candidates(&of).unwrap();
        let [restored] = own.as_slice() else {
            panic!("one file");
        };
        assert_eq!(restored.meta().origin, Origin::Restore);
        assert!(of.check(restored.meta()).is_err(), "no peer gives it");

        // the segment that the restore wrote is closed, so it goes with the cut
        node.journal.is_full();
        node.flush().unwrap();
        let file = publish(&node, 20);
        let meta = Box::new(BaseMeta {
            t_eff: 6000,
            ..file.meta().clone()
        });
        node.fetch.asked = Some((9, true));
        let (reply, mut judged) = oneshot::channel();
        node.fetched(Event::Judge {
            reason: Reason::Behind,
            meta: meta.clone(),
            sha256: file.sha256(),
            reply,
        })
        .unwrap();
        assert_eq!(judged.try_recv().unwrap(), Ok(Fit::Above));
        let (reply, mut installed) = oneshot::channel();
        node.store(crate::api::StoreEvent::Install {
            config: Box::new(meta.config.clone()),
            t_eff: meta.t_eff,
            reply,
        })
        .unwrap();
        node.flush().unwrap();
        assert!(installed.try_recv().unwrap());
        drop(node);

        let node = start().await;
        assert!(
            !node
                .config
                .wal_dir
                .join("log/0000000000000000.seg")
                .exists()
        );
        assert_eq!((node.core.base(), node.core.cursor()), (20, 20));
        assert_eq!(node.core.life().first, first);
        let listed = node.journal.bases.clone().unwrap();
        let listed = listed.list(&of, 20, 20).unwrap();
        let slots = |files: &[BaseFile]| files.iter().map(|f| f.meta().next).collect::<Vec<_>>();
        assert_eq!(
            (slots(&listed.below), slots(&listed.kept)),
            (vec![9], vec![20])
        );
    }

    /// the choice can wait for half a minute, and the peer can leave the cluster meanwhile. a cut waits for it no more
    #[tokio::test]
    async fn a_peer_that_leaves_is_no_choice_and_holds_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut node = serving_node(&dir, &peer).await;
        tokio::time::pause();
        for (chosen, left) in [(2, Some(2)), (1, None)] {
            node.fetch.heard(1, 5);
            node.fetch.next = Some((chosen, Instant::now()));
            node.status.donor.sent(1, 4, 5);
            node.status.donor.sent(2, 6, 7);
            node.follow(&[(2, String::new())]);
            let limits = node.status.donor.limits(Instant::now(), 0, 0);
            assert_eq!(limits.keep, [6]);
            assert_eq!(node.fetch.next.map(|(peer, _)| peer), left);
            assert!(node.transport.dial_transfer(1).is_none());
            // its last words end before it comes back
            node.say_last_words();
            tokio::time::advance(super::super::lives::LAST_WORDS).await;
            node.say_last_words();
            assert!(node.transport.dial_transfer(1).is_none());
            node.follow(&[(1, String::new()), (2, String::new())]);
        }
        node.follow(&[(2, String::new())]);
        assert!(!node.fetch.cursors.contains_key(&1));
    }

    #[test]
    fn a_refused_file_is_counted_and_a_broken_connection_is_not() {
        for (error, refused) in [
            (Refusal::Damaged(String::new()).into(), true),
            (Refusal::Unusable(String::new()).into(), true),
            (Refusal::Busy(String::new()).into(), false),
            (anyhow::anyhow!("base transfer ended early"), false),
        ] {
            let error: anyhow::Error = error;
            assert_eq!(is_refusal(&error.context("from node 1")), refused);
        }
    }
}
