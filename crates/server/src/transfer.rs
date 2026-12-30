//! base files between peers (C11). The caller supplies an independent stream after the transfer
//! hello and peer authentication. Nothing here uses the consensus link, its queues, its byte budget or
//! its connection register.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep, timeout};
use valkeyraft_proto::{NodeId, Slot};

use crate::basefile::{
    BaseDir, BaseFile, BaseMeta, Expected, MAX_REFUSED, Ready, Refusal, Sha256Value,
};
use crate::config::Lifecycle;
use crate::failpoints::{Failpoint, Failpoints};
use crate::metrics::free_bytes;

const MAX_FRAME: usize = 1 << 20;
const IDLE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reason {
    Behind,
    NoFile,
    CannotTake,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BaseNone {
    None,
    Later,
    Busy,
}

#[derive(Serialize, Deserialize)]
struct BaseGet {
    lowest: Slot,
    reason: Reason,
    refused: Vec<Sha256Value>,
}

#[derive(Serialize, Deserialize)]
struct BaseOffer {
    meta: BaseMeta,
    len: u64,
    sha256: Sha256Value,
}

#[derive(Serialize, Deserialize)]
enum Answer {
    Offer(Box<BaseOffer>),
    None(BaseNone),
}

#[derive(Serialize, Deserialize)]
struct BaseAccept {
    offset: u64,
}

#[derive(Serialize, Deserialize)]
enum End {
    BaseEnd,
}

// one big-endian u32 length per frame, postcard for the controls and raw bytes for the
// known remainder of the file. The deadline restarts only when a byte moves.
async fn read(stream: &mut (impl AsyncRead + Unpin), mut bytes: &mut [u8]) -> Result<()> {
    while !bytes.is_empty() {
        let n = timeout(IDLE, stream.read(bytes)).await??;
        ensure!(n != 0, "base transfer ended early");
        bytes = &mut bytes[n..];
    }
    Ok(())
}

async fn receive(
    stream: &mut (impl AsyncRead + Unpin),
    limit: u64,
    mut buf: Vec<u8>,
) -> Result<Vec<u8>> {
    let mut header = [0; 4];
    read(stream, &mut header).await?;
    let len = u32::from_be_bytes(header) as usize;
    ensure!(
        (1..=MAX_FRAME).contains(&len) && len as u64 <= limit,
        "base frame of {len} bytes, limit {}",
        limit.min(MAX_FRAME as u64)
    );
    buf.resize(len, 0);
    read(stream, &mut buf).await?;
    Ok(buf)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (item, rest) = postcard::take_from_bytes(bytes)?;
    ensure!(rest.is_empty(), "extra bytes in a transfer control");
    Ok(item)
}

async fn send(stream: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> Result<()> {
    ensure!(
        (1..=MAX_FRAME).contains(&bytes.len()),
        "base frame of {} bytes",
        bytes.len()
    );
    for mut rest in [&(bytes.len() as u32).to_be_bytes()[..], bytes] {
        while !rest.is_empty() {
            let n = timeout(IDLE, stream.write(rest)).await??;
            ensure!(n != 0, "base transfer stopped writing");
            rest = &rest[n..];
        }
    }
    Ok(())
}

async fn control(stream: &mut (impl AsyncWrite + Unpin), value: &impl Serialize) -> Result<()> {
    send(stream, &postcard::to_allocvec(value)?).await?;
    // a TLS stream takes bytes that it has not sent yet, and a drop loses them
    Ok(timeout(IDLE, stream.flush()).await??)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Need {
    pub lowest: Slot,
    pub reason: Reason,
}

/// facts of the local store. The caller evaluates the S and W thresholds together with C8.
#[derive(Default)]
pub struct Demand {
    pub cursor: Slot,
    pub base: Slot,
    pub newest: Option<Slot>,
    pub behind: bool,
    pub replaying_or_loading: bool,
    pub awaiting_marker: bool,
    pub cannot_make_missing_file: bool,
    pub operator_needed: bool,
    pub failed_takes: u32,
    pub taking: bool,
    pub due: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct Peer {
    pub id: NodeId,
    pub have: Option<Slot>,
    pub cursor: Slot,
}

impl Demand {
    /// only peers of the present view enter the choice
    pub fn need(&self, peers: &[Peer]) -> Option<Need> {
        if self.replaying_or_loading {
            return None;
        }
        if self.behind {
            return Some(Need {
                lowest: self.cursor.checked_add(1)?,
                reason: Reason::Behind,
            });
        }
        if self.awaiting_marker {
            return None;
        }
        if self.base > 0 && self.newest.is_none() && self.cannot_make_missing_file {
            return Some(Need {
                lowest: self.base,
                reason: Reason::NoFile,
            });
        }
        let lowest = self.newest.unwrap_or_default().checked_add(1)?;
        let cannot_take = self.operator_needed || (self.failed_takes >= 3 && !self.taking);
        (cannot_take && self.due && peers.iter().any(|p| p.have >= Some(lowest))).then_some(Need {
            lowest,
            reason: Reason::CannotTake,
        })
    }
}

/// one series of attempts for a file. The next series begins with a fresh choice.
#[derive(Default)]
pub struct Attempts {
    failed: u32,
    /// who had a turn in this round, and whether it had a file that helps then
    asked: BTreeMap<NodeId, bool>,
}

impl Attempts {
    /// the best peer that had no turn in this round. The ranking can change between two calls, so it alone would
    /// pass over a peer for ever. One that has got a file since its turn has another. A refusal never bars a peer.
    pub fn next(&mut self, peers: &[Peer], need: Need) -> Option<(NodeId, Duration)> {
        let mut order = peers.to_vec();
        order.sort_unstable_by_key(|p| {
            let file = p.have.filter(|n| *n >= need.lowest);
            (
                Reverse(file.is_some()),
                Reverse(file.unwrap_or(p.cursor)),
                p.id,
            )
        });
        let pause = match self.failed {
            0 => Duration::ZERO,
            n => Duration::from_secs((1 << (n - 1).min(5)).min(30)),
        };
        let first = order.first()?;
        let has = |p: &Peer| p.have >= Some(need.lowest);
        let waits = |p: &&Peer| self.asked.get(&p.id).is_none_or(|had| !had && has(p));
        let peer = order.iter().find(waits).unwrap_or_else(|| {
            self.asked.clear();
            first
        });
        self.asked.insert(peer.id, has(peer));
        self.failed = self.failed.saturating_add(1);
        Some((peer.id, pause))
    }
}

/// the positions of the node when the connection came. applied_next is zero before the first apply.
pub struct Supply {
    pub dir: Arc<BaseDir>,
    pub expected: Expected,
    pub base: Slot,
    pub cursor: Slot,
    pub applied_next: Slot,
}

impl Supply {
    fn select(&self, request: BaseGet) -> Result<Option<(BaseFile, Slot)>> {
        let mut files = self.dir.list(&self.expected, self.base, self.cursor)?.kept;
        files.retain(|file| file.meta().lineage == self.expected.lineage);
        let distance = match files.as_slice() {
            [.., a, b] => b.meta().next - a.meta().next,
            [a] => a.meta().next.saturating_sub(self.base),
            [] => 0,
        };
        for file in files.into_iter().rev() {
            if file.meta().next < request.lowest || request.refused.contains(&file.sha256()) {
                continue;
            }
            return Ok(Some((file, distance)));
        }
        Ok(None)
    }
}

struct Hold {
    active: bool,
    sent: bool,
    heard: Instant,
    cursor: Slot,
}

#[derive(Default)]
struct Holds {
    files: BTreeMap<(NodeId, Slot), Hold>,
    /// of each file that was offered: how many slots above it end its holds. it stays as it was at the first offer
    /// until the log is cut past the file, so a peer that takes one, drops it and comes back does not move it
    slots: BTreeMap<Slot, Slot>,
    /// the highest slot to which a cut was permitted: no file below it is offered any more
    cut: Slot,
    /// this node has no file for anybody now
    closed: bool,
}

/// pass keep to the pruner. C8 still chooses and verifies a file at or below limit.
pub struct Limits {
    pub limit: Slot,
    pub keep: Vec<Slot>,
}

pub struct Donor {
    serving: Arc<Semaphore>,
    #[cfg(test)]
    check_gate: Option<Arc<tokio::sync::Notify>>,
    holds: Mutex<Holds>,
    rate: u64,
    hold_time: Duration,
    hold_slots: Slot,
    first_interval: Slot,
}

// cancellation, broken connections and a normal end all leave a hold
struct Sending<'a> {
    donor: &'a Donor,
    key: (NodeId, Slot),
    sent: bool,
}

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        if let Some(hold) = self.donor.held().files.get_mut(&self.key) {
            hold.active = false;
            hold.sent = self.sent;
        }
    }
}

impl Donor {
    pub fn new(settings: &Lifecycle) -> Self {
        Self {
            serving: Arc::new(Semaphore::new(1)),
            #[cfg(test)]
            check_gate: None,
            holds: Mutex::default(),
            rate: settings.transfer_rate_mb_s.saturating_mul(1 << 20),
            hold_time: Duration::from_secs(settings.transfer_hold_s),
            hold_slots: settings.transfer_hold_slots,
            first_interval: settings.base_every_slots,
        }
    }

    /// a file that this peer has in full, and its cursor
    #[cfg(test)]
    pub(crate) fn sent(&self, peer: NodeId, next: Slot, cursor: Slot) {
        let hold = Hold {
            active: false,
            sent: true,
            heard: Instant::now(),
            cursor,
        };
        let mut holds = self.held();
        holds.files.insert((peer, next), hold);
        holds.slots.insert(next, self.slots(0));
    }

    /// for the change of some numbers: the actor waits for it
    fn held(&self) -> MutexGuard<'_, Holds> {
        self.holds.lock().expect("holds")
    }

    /// the hold of a file begins, under the lock of `permits`: whichever of the two comes first, the other one sees
    /// it. so a connection that has no offer yet holds nothing. an error: since the connection came this node has
    /// stopped to give files, or has cut its log past this one
    fn offers(&self, peer: NodeId, next: Slot, distance: Slot) -> Result<Sending<'_>, BaseNone> {
        let mut holds = self.held();
        if holds.closed {
            return Err(BaseNone::None);
        }
        if next < holds.cut {
            return Err(BaseNone::Later);
        }
        let hold = Hold {
            active: true,
            sent: false,
            heard: Instant::now(),
            cursor: 0,
        };
        holds.files.insert((peer, next), hold);
        let slots = self.slots(distance);
        holds.slots.entry(next).or_insert(slots);
        Ok(Sending {
            donor: self,
            key: (peer, next),
            sent: false,
        })
    }

    /// whether this node offers files from here on. an offer that is out goes on
    pub fn gives(&self, gives: bool) {
        self.held().closed = !gives;
    }

    /// the slots above a file at which its hold ends. `distance`: that of the two newest files
    fn slots(&self, distance: Slot) -> Slot {
        match (self.hold_slots, distance) {
            (0, 0) => self.first_interval.saturating_mul(2),
            (0, n) => n.saturating_mul(2),
            (n, _) => n,
        }
    }

    pub fn heard(&self, peer: NodeId, cursor: Slot, when: Instant) {
        let mut holds = self.held();
        for (_, hold) in holds.files.range_mut((peer, 0)..=(peer, Slot::MAX)) {
            hold.heard = hold.heard.max(when);
            hold.cursor = hold.cursor.max(cursor);
        }
    }

    /// a peer that is no member any more needs nothing. its connection ends by itself
    pub fn forget(&self, peer: NodeId) {
        self.held().files.retain(|(of, _), _| *of != peer);
    }

    pub fn limits(&self, now: Instant, cursor: Slot, wanted: Slot) -> Limits {
        let mut limits = Limits {
            limit: wanted,
            keep: Vec::new(),
        };
        let mut holds = self.held();
        let Holds { files, slots, .. } = &mut *holds;
        files.retain(|&(_, next), hold| {
            if cursor.saturating_sub(next) > slots[&next]
                || (wanted != 0 && hold.cursor >= wanted)
                || (!hold.active && now.saturating_duration_since(hold.heard) >= self.hold_time)
            {
                return false;
            }
            limits.keep.push(next);
            let to = if hold.sent {
                next.max(hold.cursor)
            } else {
                next
            };
            limits.limit = limits.limit.min(to);
            true
        });
        limits
    }

    /// whether the log can be cut there now, by every hold that there is. a hold whose peer has come so far keeps
    /// nothing below. the caller cuts when this says yes, because no file below is offered from here on
    pub fn permits(&self, now: Instant, cursor: Slot, to: Slot) -> bool {
        // ends what is over, but not by a cursor: only the store knows the slot that C8 wants
        self.limits(now, cursor, 0);
        let mut holds = self.held();
        let mut files = holds.files.iter();
        let may = files.all(|((_, next), hold)| to <= *next || hold.cursor >= to);
        if may {
            holds.cut = holds.cut.max(to);
            // a peer of one below has the slots up to there. its file stays while it is sent
            let Holds { files, slots, .. } = &mut *holds;
            files.retain(|(_, next), hold| *next >= to || hold.active);
            slots.retain(|next, _| *next >= to || files.keys().any(|(_, held)| held == next));
        }
        may
    }

    /// supply: none when this node has no file for anybody now. start_take schedules a take only when C8
    /// permits. it must not wait for the take.
    pub async fn serve<F: Future<Output = bool>>(
        &self,
        mut stream: impl AsyncRead + AsyncWrite + Unpin,
        peer: NodeId,
        supply: Option<Supply>,
        start_take: impl FnOnce(Slot) -> F,
    ) -> Result<()> {
        let bytes = receive(&mut stream, (MAX_REFUSED * 32 + 16) as u64, Vec::new()).await?;
        let ((_, _, count), _) = postcard::take_from_bytes::<(Slot, Reason, usize)>(&bytes)?;
        ensure!(count <= MAX_REFUSED, "too many refused values");
        let request: BaseGet = decode(&bytes)?;
        let Some(supply) = supply else {
            return control(&mut stream, &Answer::None(BaseNone::None)).await;
        };
        let Ok(permit) = self.serving.clone().try_acquire_owned() else {
            return control(&mut stream, &Answer::None(BaseNone::Busy)).await;
        };
        let lowest = request.lowest;
        let can_take = supply.applied_next >= lowest;
        let (supply, selected) = spawn_blocking(move || -> Result<_> {
            let selected = supply.select(request)?;
            Ok((supply, selected))
        })
        .await??;
        let Some((file, distance)) = selected else {
            let answer = if can_take && start_take(lowest).await {
                BaseNone::Later
            } else {
                BaseNone::None
            };
            return control(&mut stream, &Answer::None(answer)).await;
        };
        let meta = file.meta().clone();
        let len = file.file_len();
        let sha256 = file.sha256();
        let next = meta.next;
        let mut sending = match self.offers(peer, next, distance) {
            Ok(sending) => sending,
            // the next request sees the files that there are then
            Err(none) => return control(&mut stream, &Answer::None(none)).await,
        };
        control(
            &mut stream,
            &Answer::Offer(Box::new(BaseOffer { meta, len, sha256 })),
        )
        .await?;
        let accept: BaseAccept = decode(&receive(&mut stream, 10, Vec::new()).await?)?;
        ensure!(
            accept.offset <= len,
            "offset {} above file length {len}",
            accept.offset
        );
        // Check the same open file while sending. A large file can take longer than IDLE
        // to check. A cancelled send must not let a second check start beside this one.
        let source = file.unchecked_transfer_source()?;
        let permit = Arc::new(permit);
        let checking = permit.clone();
        let check = async move {
            #[cfg(test)]
            if let Some(gate) = &self.check_gate {
                gate.notified().await;
            }
            spawn_blocking(move || {
                let _permit = checking;
                supply.dir.verify(file, &supply.expected).map(drop)
            })
            .await??;
            Ok::<_, anyhow::Error>(())
        };
        let transfer = async move {
            let _permit = permit;
            self.send_file(&mut stream, source, accept.offset, len)
                .await?;
            sending.sent = true;
            drop(sending); // the hold changes at BaseEnd even if the local check is still running
            let bytes = len - accept.offset;
            tracing::info!(
                event = "base_sent",
                peer,
                next,
                bytes,
                "a base file went to a peer"
            );
            // the file has left as a whole, whatever becomes of the last word of TLS
            let _ = timeout(IDLE, stream.shutdown()).await;
            Ok(())
        };
        tokio::try_join!(biased; check, transfer)?;
        Ok(())
    }

    async fn send_file(
        &self,
        stream: &mut (impl AsyncWrite + Unpin),
        mut file: std::fs::File,
        mut offset: u64,
        len: u64,
    ) -> Result<()> {
        let mut buf = Vec::new();
        while offset < len {
            let n = (len - offset).min(MAX_FRAME as u64) as usize;
            (file, buf) = spawn_blocking(move || -> io::Result<_> {
                buf.resize(n, 0);
                file.read_exact_at(&mut buf, offset)?;
                Ok((file, buf))
            })
            .await??;
            if self.rate != 0 {
                sleep(Duration::from_secs_f64(n as f64 / self.rate as f64)).await;
            }
            send(stream, &buf).await?;
            offset += n as u64;
        }
        control(stream, &End::BaseEnd).await
    }
}

/// how far a download is, for /status
#[derive(Default)]
pub struct Progress {
    pub bytes: AtomicU64,
    pub size: AtomicU64,
}

/// one requester per base directory. an absent WAL lineage prevents even a request.
pub struct Requester {
    pub progress: Arc<Progress>,
    points: Arc<Failpoints>,
    dir: Arc<BaseDir>,
    expected: Option<Expected>,
    downloading: Arc<Semaphore>,
    /// how many bytes are free in the directory
    pub(crate) free: Arc<dyn Fn() -> io::Result<u64> + Send + Sync>,
}

pub enum Outcome {
    /// still a .part file. the caller gives it its final name under C12.
    Ready(Box<Ready>),
    None(BaseNone),
    NoRoom(String),
}

impl Requester {
    pub fn new(
        dir: Arc<BaseDir>,
        expected: Option<Expected>,
        progress: Arc<Progress>,
        points: Arc<Failpoints>,
    ) -> Self {
        let at = dir.path().to_owned();
        Self {
            free: Arc::new(move || Ok(free_bytes(&at)?)),
            progress,
            points,
            dir,
            expected,
            downloading: Arc::new(Semaphore::new(1)),
        }
    }

    pub async fn fetch(
        &self,
        stream: impl AsyncRead + AsyncWrite + Unpin,
        need: Need,
        cursor: Slot,
        active_level: Option<u16>,
    ) -> Result<Outcome> {
        let result = self.download(stream, need, cursor, active_level).await;
        if let Err(error) = &result {
            let io = match error.downcast_ref::<Refusal>() {
                Some(Refusal::Io(io)) => Some(io),
                _ => error.downcast_ref::<io::Error>(),
            };
            if io.is_some_and(|e| e.kind() == io::ErrorKind::StorageFull) {
                return Ok(Outcome::NoRoom(format!("no room in base_dir: {error}")));
            }
        }
        result
    }

    async fn download(
        &self,
        mut stream: impl AsyncRead + AsyncWrite + Unpin,
        need: Need,
        cursor: Slot,
        active_level: Option<u16>,
    ) -> Result<Outcome> {
        let Some(expected) = self.expected.clone() else {
            bail!("cannot fetch a base without a WAL lineage");
        };
        // a cancelled task must not let another writer in while a blocking write still runs
        let permit = self.downloading.clone().try_acquire_owned()?;
        let dir = self.dir.clone();
        let refused = spawn_blocking(move || dir.refused()).await??;
        control(
            &mut stream,
            &BaseGet {
                lowest: need.lowest,
                reason: need.reason,
                refused,
            },
        )
        .await?;
        let offer = match decode(&receive(&mut stream, MAX_FRAME as u64, Vec::new()).await?)? {
            Answer::None(reason) => return Ok(Outcome::None(reason)),
            Answer::Offer(offer) => *offer,
        };
        expected.check(&offer.meta).map_err(Refusal::Unusable)?;
        let next = offer.meta.next;
        let len = offer.len;
        ensure!(next >= need.lowest, "offer at {next} below {}", need.lowest);
        ensure!(
            next > cursor || active_level.is_none_or(|level| offer.meta.level <= level),
            "offer above the active level"
        );
        ensure!(
            (crate::basefile::MIN_FILE_LEN..=i64::MAX as u64).contains(&len),
            "invalid base file length {len}"
        );
        let (dir, free) = (self.dir.clone(), self.free.clone());
        let (mut download, mut permit) = spawn_blocking(move || -> Result<_> {
            let download = dir.download(next, len, offer.sha256)?;
            download.check_space(free()?)?;
            Ok((download, permit))
        })
        .await??;
        let offset = download.offset();
        self.progress.size.store(len, Relaxed);
        self.progress.bytes.store(offset, Relaxed);
        control(&mut stream, &BaseAccept { offset }).await?;
        let mut buf = Vec::new();
        while download.offset() < len {
            buf = receive(&mut stream, len - download.offset(), buf).await?;
            (download, permit, buf) = spawn_blocking(move || -> io::Result<_> {
                download.write(&buf)?;
                Ok((download, permit, buf))
            })
            .await??;
            self.progress.bytes.store(download.offset(), Relaxed);
            self.points.hit(Failpoint::AfterFetchPart);
        }
        // BaseEnd marks the donor's hold. Only the checks of the complete file decide here.
        if let Err(error) = receive(&mut stream, 1, Vec::new()).await {
            tracing::debug!(%error, "base file complete without BaseEnd");
        }
        drop(stream);
        let dir = self.dir.clone();
        spawn_blocking(move || {
            let _permit = permit;
            let ready = dir.complete(download, &expected)?;
            if ready.file().meta() != &offer.meta {
                if offset < len {
                    dir.discard(ready)?;
                }
                bail!("base metadata differs from the offer");
            }
            Ok(Outcome::Ready(Box::new(ready)))
        })
        .await?
    }
}

#[cfg(test)]
mod tests;
