//! background reap (decisions B8): finds keys past their deadline and proposes Reap entries for
//! them. what a scan reports is only a hint: the node actor admits a proposal (node/reap.rs) and
//! every node's apply deletes a key only if its deadline is still at or before t_eff.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio::time::{Instant, sleep, timeout};
use valkeyraft_backend::FlaggedReader;
use valkeyraft_cmd::Command;
use valkeyraft_proto::{EntryKind, Mode};

use crate::api::{Clients, Request, StoreRequest};
use crate::config::Config;
use crate::failpoints::WallClock;

/// COUNT of one SCAN step, and the pause after each step and each proposal. the pause bounds the rate
/// of SCAN requests, at most 200 a second whatever the keyspace holds; how many keys one of them
/// looks at is up to the server, because COUNT is a hint
const STEP_KEYS: u32 = 256;
const STEP_PAUSE: Duration = Duration::from_millis(5);
/// a step that takes longer is given up with its connection
pub(crate) const STEP_TIMEOUT: Duration = Duration::from_secs(5);
/// a long pass asks this often whether the node still reaps
const TURN_AGE: Duration = Duration::from_secs(1);
/// key bytes of one Reap entry; a single larger key still gets an entry of its own
const ENTRY_BYTES: usize = 64 * 1024;
/// failed passes in a row before the operator is warned, and failures in a row of one SCAN step before
/// the scan starts over
const FAILED_PASSES: u32 = 5;

/// the scan connection: the store hands it out for a verified backend and revokes it before it
/// reopens or rebuilds one, so no scan reads a backend that is not verified
pub(crate) struct Lease {
    reader: Mutex<Option<FlaggedReader>>,
    revoked: Notify,
}

/// why a read of a revoked lease ended: the store took the connection, the read itself did not fail
#[derive(Debug)]
struct Revoked;

impl fmt::Display for Revoked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the backend is being reopened")
    }
}

impl Lease {
    pub(crate) fn new(reader: FlaggedReader) -> Arc<Self> {
        Arc::new(Self {
            reader: Mutex::new(Some(reader)),
            revoked: Notify::new(),
        })
    }

    /// closes the connection. a step under way is abandoned, so this never waits for the backend
    pub(crate) async fn revoke(&self) {
        self.revoked.notify_one();
        self.reader.lock().await.take();
    }

    /// one read. a failed, overdue or revoked one drops the connection
    pub(crate) async fn read<T>(
        &self,
        read: impl AsyncFnOnce(&mut FlaggedReader) -> valkeyraft_backend::Result<T>,
    ) -> Result<T> {
        let mut slot = self.reader.lock().await;
        let mut reader = slot.take().context(Revoked)?;
        let out = tokio::select! {
            out = timeout(STEP_TIMEOUT, read(&mut reader)) => {
                out.context("the backend did not answer a scan step")??
            }
            () = self.revoked.notified() => bail!(Revoked),
        };
        *slot = Some(reader);
        Ok(out)
    }
}

/// goes on until it is dropped (`crate::beside`): a pass that fails is no error of the node
pub(crate) async fn run(
    config: Config,
    node: Clients,
    store: mpsc::UnboundedSender<StoreRequest>,
    wall: Arc<WallClock>,
) -> Result<()> {
    let interval = Duration::from_millis(config.reap_interval_ms);
    let mut reaper = Reaper {
        batch: Batch::new(config.reap_batch),
        config,
        node,
        store,
        wall,
        lease: None,
        asked: None,
        position: Position::default(),
        failures: Failures::default(),
    };
    loop {
        let started = Instant::now();
        match reaper.pass().await {
            Ok(true) => {
                if reaper.failures.completed() {
                    tracing::warn!("background reap works again");
                }
            }
            Ok(false) => {}
            Err(error) => {
                if reaper.failures.failed() {
                    tracing::warn!(passes = FAILED_PASSES, %error, "background reap keeps failing");
                } else {
                    tracing::debug!(%error, "background reap pass ended early");
                }
            }
        }
        // a pass longer than the interval is followed by the next one
        sleep(interval.saturating_sub(started.elapsed()).max(STEP_PAUSE)).await;
    }
}

struct Reaper {
    config: Config,
    node: Clients,
    store: mpsc::UnboundedSender<StoreRequest>,
    wall: Arc<WallClock>,
    lease: Option<Arc<Lease>>,
    /// when the node last said that it reaps
    asked: Option<Instant>,
    /// an interrupted pass goes on here, also on another connection or a rebuilt backend: the server
    /// takes any cursor, and keys it makes this pass miss are found by the next one, because the scan
    /// is only a hint
    position: Position,
    /// keys found and not yet applied; an interrupted pass leaves them to the next one
    batch: Batch,
    failures: Failures,
}

impl Reaper {
    /// one scan of every client database that holds deadlines, or the rest of an interrupted one.
    /// false: it is not, or no longer, this node's turn
    async fn pass(&mut self) -> Result<bool> {
        self.asked = None;
        if !self.turn().await? {
            return Ok(false);
        }
        self.propose().await?;
        for db in self.read(FlaggedReader::expiring_dbs).await? {
            if db < self.position.db {
                continue;
            }
            if db > self.position.db {
                self.position = Position::at(db, 0);
            }
            self.batch.db = db;
            loop {
                let (next, keys) = self.step().await?;
                let now = self.wall.read();
                for (key, deadline) in keys {
                    if !due(deadline, now) {
                        continue;
                    }
                    if !self.batch.fits(&key) {
                        self.propose().await?;
                    }
                    self.batch.push(&key);
                }
                if next != 0 {
                    self.position = Position::at(db, next);
                }
                if next == 0 || self.batch.age() >= self.interval() {
                    self.propose().await?;
                }
                sleep(STEP_PAUSE).await;
                if !self.turn().await? {
                    return Ok(false);
                }
                if next == 0 {
                    break;
                }
            }
        }
        self.position = Position::default();
        Ok(true)
    }

    /// the SCAN step at the position. the pass has read INFO on this connection, so a failure here is
    /// the step's own, unless the store took the connection back
    async fn step(&mut self) -> Result<(u64, Vec<(Bytes, i64)>)> {
        let Position { db, cursor, .. } = self.position;
        let out = self
            .read(async |reader| reader.scan(db, cursor, STEP_KEYS).await)
            .await;
        match &out {
            Ok(_) => self.position.failed = 0,
            Err(error) if error.is::<Revoked>() => {}
            Err(_) => self.position.failed(),
        }
        out
    }

    fn interval(&self) -> Duration {
        Duration::from_millis(self.config.reap_interval_ms)
    }

    /// whether this node reaps now: ready, and the lowest id of its view
    async fn turn(&mut self) -> Result<bool> {
        if self.asked.is_some_and(|at| at.elapsed() < TURN_AGE) {
            return Ok(true);
        }
        let (reply, answer) = oneshot::channel();
        let failed_passes = self.failures.0;
        self.node
            .send(Request::ReapTurn {
                failed_passes,
                reply,
            })
            .await?;
        let turn = answer.await?;
        self.asked = turn.then(Instant::now);
        Ok(turn)
    }

    /// proposes the batch, if it holds a key, and waits until the entry is applied here, so this
    /// node never has a second one under way. a refused batch is kept
    async fn propose(&mut self) -> Result<()> {
        if self.batch.keys.is_empty() {
            return Ok(());
        }
        let db = self.batch.db;
        let (reply, response) = oneshot::channel();
        let (applied, _applied) = oneshot::channel();
        self.node
            .send(Request::Submit {
                db,
                resp3: false,
                mode: Mode::Quorum,
                kind: EntryKind::Reap,
                commands: vec![Command::Plain(self.batch.keys.clone())],
                watch: Vec::new(),
                reply,
                applied,
                registration: None,
                read_admission: None,
                early: Arc::default(),
                retry_eval: None,
                boundary: None,
                candidates: Default::default(),
            })
            .await?;
        let response = response.await?;
        ensure!(
            &response[..] == b"+OK\r\n",
            "reap of db {db}: {}",
            String::from_utf8_lossy(&response).trim_end()
        );
        self.batch.clear();
        sleep(STEP_PAUSE).await;
        Ok(())
    }

    /// one read on the leased connection. after a failed one the next read asks the store for a new
    /// connection
    async fn read<T>(
        &mut self,
        read: impl AsyncFnOnce(&mut FlaggedReader) -> valkeyraft_backend::Result<T>,
    ) -> Result<T> {
        let lease = match self.lease.take() {
            Some(lease) => lease,
            None => self.open().await?,
        };
        let out = lease.read(read).await?;
        self.lease = Some(lease);
        Ok(out)
    }

    /// connects first and lets the store verify the backend afterwards (Applier::verify)
    async fn open(&self) -> Result<Arc<Lease>> {
        let connect = FlaggedReader::connect(&self.config.backend_addr);
        let Ok(reader) = timeout(STEP_TIMEOUT, connect).await else {
            bail!("the backend did not accept a scan connection");
        };
        let (reply, lease) = oneshot::channel();
        let reader = reader?;
        self.store.send(StoreRequest::Scanner { reader, reply })?;
        lease.await.context("the backend is not verified")
    }
}

/// whether a PEXPIRETIME answer lies at or before `now`; -1 is no deadline, -2 no key
fn due(deadline: i64, now: u64) -> bool {
    u64::try_from(deadline).is_ok_and(|deadline| deadline <= now)
}

/// the next SCAN step, and how often in a row it failed
#[derive(Default)]
struct Position {
    db: u8,
    cursor: u64,
    failed: u32,
}

impl Position {
    fn at(db: u8, cursor: u64) -> Self {
        Self {
            db,
            cursor,
            failed: 0,
        }
    }

    /// a step that fails every time must not hold back the databases before it: after FAILED_PASSES
    /// failures the scan starts over. nothing else moves the position back
    fn failed(&mut self) {
        self.failed += 1;
        if self.failed == FAILED_PASSES {
            *self = Self::default();
        }
    }
}

/// failed passes in a row, for the operator only. a pass that ended because the turn went to another
/// node is not counted and clears nothing
#[derive(Default)]
struct Failures(u32);

impl Failures {
    /// whether this failure is the one to warn about
    fn failed(&mut self) -> bool {
        self.0 = self.0.saturating_add(1);
        self.0 == FAILED_PASSES
    }

    /// whether the failures it ends were warned about
    fn completed(&mut self) -> bool {
        std::mem::take(&mut self.0) >= FAILED_PASSES
    }
}

/// the keys of the next Reap entry, bounded in number and in bytes
struct Batch {
    db: u8,
    max_keys: usize,
    keys: Vec<Bytes>,
    bytes: usize,
    since: Instant,
}

impl Batch {
    fn new(max_keys: usize) -> Self {
        Self {
            db: 0,
            max_keys,
            keys: Vec::new(),
            bytes: 0,
            since: Instant::now(),
        }
    }

    fn fits(&self, key: &Bytes) -> bool {
        self.keys.is_empty()
            || self.keys.len() < self.max_keys && self.bytes + key.len() <= ENTRY_BYTES
    }

    /// keeps a copy: the key is a view into the connection's read buffer, and the entry made from
    /// the batch stays in the log
    fn push(&mut self, key: &Bytes) {
        if self.keys.is_empty() {
            self.since = Instant::now();
        }
        self.bytes += key.len();
        self.keys.push(Bytes::copy_from_slice(key));
    }

    /// how long its first key has waited
    fn age(&self) -> Duration {
        self.since.elapsed()
    }

    fn clear(&mut self) {
        self.bytes = 0;
        self.keys.clear();
    }
}

#[cfg(test)]
mod tests;
