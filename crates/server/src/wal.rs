use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustix::fs::{FlockOperation, OFlags, flock};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::task::block_in_place;

use crate::basefile::{BaseDir, WalState};
use crate::config::Fsync;
use crate::failpoints::{Failpoint, Failpoints};
use crate::metrics::Histogram;

pub const MAX_RECORD_LEN: usize = 16 * 1024 * 1024;
pub(crate) const HEADER_LEN: usize = 12;
/// smaller records are put together for one write, up to about so many bytes
const GROUP_LEN: usize = 256 * 1024;
#[cfg(test)]
pub(crate) const WAL_NAME: &str = "log/0000000000000000.seg";
const LOCK: &str = "lock";
const TEMP: &str = "segment.tmp";

pub struct Wal {
    log: PathBuf,
    _lock: File,
    first: u64,
    next: u64,
    /// of all segments
    bytes: u64,
    file: Option<File>,
    fsync: Fsync,
    failed: bool,
    /// when the oldest record written since the last sync was written
    unsynced_since: Option<Instant>,
    sync: Syncs,
    /// in the writes to the segments, which a busy disk holds up too
    write_time: Duration,
    pub(crate) written: u64,
}

#[derive(Default)]
struct Syncs {
    count: u64,
    time: Duration,
    histogram: Arc<Histogram>,
}

impl Syncs {
    fn record(&mut self, time: Duration) {
        self.count += 1;
        self.time += time;
        self.histogram.observe(time);
    }
}

impl Wal {
    /// raw frame reader and writer for tools and fixtures
    pub fn open(
        dir: &Path,
        fsync: Fsync,
        mut visit: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<Self> {
        let mut wal = Self::open_segments(
            dir,
            &dir.join("bases"),
            fsync,
            |_| {},
            |_, frame, _| frame.map_or(Ok(()), &mut visit),
        )?;
        if wal.file.is_none() {
            wal.rotate(&[], &Failpoints::new(false))?;
            wal.sync = Syncs::default();
        }
        Ok(wal)
    }

    /// the caller publishes its recovered state only after every frame and segment was accepted
    pub(crate) fn open_segments(
        dir: &Path,
        base_dir: &Path,
        fsync: Fsync,
        before: impl FnOnce(u64),
        mut visit: impl FnMut(u64, Option<&[u8]>, bool) -> io::Result<()>,
    ) -> io::Result<Self> {
        let log = dir.join("log");
        refuse_obsolete(dir)?;
        create_directory(&log, Fsync::Always)?;
        let lock = private_file()
            .append(true)
            .create(true)
            .open(log.join(LOCK))?;
        flock(&lock, FlockOperation::NonBlockingLockExclusive)?;
        let (segments, next) = list_segments(&log)?;
        if segments.is_empty() && crate::restore::pending(dir)? {
            return Err(io::Error::other(crate::restore::UNFINISHED));
        }
        match fs::remove_file(log.join(TEMP)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        if segments.is_empty() {
            BaseDir::open(base_dir, WalState::New)?;
            match fs::remove_file(dir.join("backend.run_id")) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            sync_dir(parent_dir(dir))?;
        }
        for path in [dir, &log, base_dir] {
            sync_dir(path).map_err(|e| at(path, e))?;
        }
        let bytes = segments.iter().map(|(_, len)| len).sum();
        before(bytes);
        let mut wal = Self {
            log,
            _lock: lock,
            first: segments.first().map_or(0, |(seq, _)| *seq),
            next,
            bytes,
            file: None,
            fsync,
            failed: false,
            unsynced_since: None,
            sync: Syncs::default(),
            write_time: Duration::ZERO,
            written: 0,
        };
        let last = segments.last().map(|(seq, _)| *seq);
        for (seq, _) in segments {
            let active = Some(seq) == last;
            let path = wal.path(seq);
            let file = (|| {
                let file = OpenOptions::new().read(true).append(active).open(&path)?;
                let tail = read_segment(&file, seq, active, fsync, &mut visit)?;
                if let Some(offset) = tail {
                    tracing::warn!(
                        event = "wal_tail_cut",
                        offset,
                        "discarding a torn WAL tail written after the last sync"
                    );
                    wal.bytes -= file.metadata()?.len() - offset;
                    file.set_len(offset)?;
                }
                if active && fsync == Fsync::Always {
                    sync_file(&file)?;
                }
                Ok(file)
            })()
            .map_err(|e| at(&path, e))?;
            if active {
                wal.file = Some(file);
            }
        }
        Ok(wal)
    }

    fn path(&self, seq: u64) -> PathBuf {
        segment_path(&self.log, seq)
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.next
    }

    pub(crate) fn rotate(&mut self, group: &[Vec<u8>], points: &Failpoints) -> io::Result<()> {
        self.ready()?;
        let next = after(self.next)?;
        validate_frames(group)?;
        self.failed = true;
        if let Some(file) = &self.file {
            self.sync.record(sync_file(file)?);
            points.hit(Failpoint::AfterActiveSync);
        }
        let segment = publish_segment(&self.log, self.next, group, points)?;
        self.bytes += segment.bytes;
        self.written += segment.bytes;
        self.write_time += segment.write_time;
        self.sync.record(segment.sync_time);
        self.next = next;
        self.file = Some(segment.file);
        self.unsynced_since = None;
        self.failed = false;
        Ok(())
    }

    pub(crate) fn remove_oldest(&mut self, count: usize, points: &Failpoints) -> io::Result<()> {
        self.ready()?;
        if count as u64 > self.next.saturating_sub(self.first + 1) {
            return Err(io::Error::other("cannot remove the active WAL segment"));
        }
        self.failed = true;
        for _ in 0..count {
            let path = self.path(self.first);
            let len = path.metadata()?.len();
            fs::remove_file(path)?;
            self.bytes -= len;
            points.hit(Failpoint::AfterSegmentRemove);
            sync_dir(&self.log)?;
            points.hit(Failpoint::AfterRemovalDirSync);
            self.first += 1;
        }
        self.failed = false;
        Ok(())
    }

    fn ready(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("WAL failed on a prior append"));
        }
        Ok(())
    }

    fn active(&self) -> io::Result<&File> {
        self.file
            .as_ref()
            .ok_or_else(|| io::Error::other("WAL has no active segment"))
    }

    pub(crate) fn make_durable(&mut self) -> io::Result<()> {
        self.ready()?;
        self.failed = true;
        let time = sync_file(self.active()?)?;
        self.sync.record(time);
        self.unsynced_since = None;
        self.failed = false;
        Ok(())
    }

    /// what the segments take on the disk
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// segment file syncs issued by this writer since open
    pub fn syncs(&self) -> u64 {
        self.sync.count
    }

    pub(crate) fn sync_time(&self) -> Duration {
        self.sync.time
    }

    pub(crate) fn write_time(&self) -> Duration {
        self.write_time
    }

    pub(crate) fn sync_histogram(&self) -> Arc<Histogram> {
        Arc::clone(&self.sync.histogram)
    }

    /// append an opaque batch, with one sync when fsync is enabled. the sync also makes every
    /// earlier unsynced record durable.
    ///
    /// an i/o failure makes the writer unusable. a crash or i/o error may leave
    /// a replayable prefix of the batch, so no caller may act on a failed batch.
    pub fn append_group(&mut self, records: &[impl AsRef<[u8]>]) -> io::Result<()> {
        self.append(records, true)
    }

    /// append records that need not be durable before the caller acts on them. a later synced
    /// append or `sync_older_than` makes them durable; a crash before that keeps a prefix.
    pub fn append_unsynced(&mut self, records: &[impl AsRef<[u8]>]) -> io::Result<()> {
        self.append(records, false)
    }

    /// whether every record is as safe as the mode of this log makes it: synced, or written under `never`
    pub fn is_durable(&self) -> bool {
        self.unsynced_since.is_none()
    }

    /// sync the unsynced records once the oldest of them is at least `age` old.
    pub fn sync_older_than(&mut self, age: Duration) -> io::Result<()> {
        self.ready()?;
        if self
            .unsynced_since
            .is_some_and(|since| since.elapsed() >= age)
        {
            self.make_durable()?;
        }
        Ok(())
    }

    fn append(&mut self, records: &[impl AsRef<[u8]>], sync: bool) -> io::Result<()> {
        self.ready()?;
        validate_frames(records)?;
        if records.is_empty() {
            return Ok(());
        }
        // a disk that is busy holds up the writes as well as the sync
        let result = if self.fsync == Fsync::Always {
            beside_the_runtime(|| self.write_group(records, sync))
        } else {
            self.write_group(records, sync)
        };
        self.failed = result.is_err();
        result
    }

    fn write_group(&mut self, records: &[impl AsRef<[u8]>], sync: bool) -> io::Result<()> {
        let start = Instant::now();
        let written = write_frames(self.active()?, records)?;
        self.bytes += written;
        self.written += written;
        self.write_time += start.elapsed();
        if self.fsync == Fsync::Always {
            self.unsynced_since.get_or_insert_with(Instant::now);
            if sync {
                self.make_durable()?;
            }
        }
        Ok(())
    }
}

fn refuse_obsolete(dir: &Path) -> io::Result<()> {
    match dir.join("node.wal").symlink_metadata() {
        Ok(_) => Err(io::Error::other(
            "node.wal is obsolete; upgrade the whole cluster with fresh WAL directories and empty backends",
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// gives every record of one segment to `visit`, then its end. the offset of a torn tail, which only the
/// last segment may have. it changes nothing: `visit` can still refuse the log at its end
fn read_segment(
    file: &File,
    seq: u64,
    active: bool,
    fsync: Fsync,
    visit: &mut impl FnMut(u64, Option<&[u8]>, bool) -> io::Result<()>,
) -> io::Result<Option<u64>> {
    let tail = replay(file, fsync, |payload| visit(seq, Some(payload), false))?;
    if let Some(offset) = tail
        && !active
    {
        return Err(corrupt(offset, "torn closed segment"));
    }
    visit(seq, None, active)?;
    Ok(tail)
}

/// a torn end of a log that nobody has cut yet
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Torn {
    pub(crate) offset: u64,
    pub(crate) bytes: u64,
    /// a whole record comes after the damage. an open with `fsync = "never"` refuses this log, and the
    /// other one cuts that record too
    pub(crate) hides_record: bool,
}

/// the segments of the log in `dir`, each with its length. see `read_log`
pub(crate) fn segments_of(dir: &Path) -> io::Result<Vec<(u64, u64)>> {
    refuse_obsolete(dir)?;
    let log = dir.join("log");
    let (segments, _) = list_segments(&log).map_err(|e| at(&log, e))?;
    Ok(segments)
}

/// reads the log as an open does, and changes nothing: no file is created, locked, cut or removed
pub(crate) fn read_log(
    dir: &Path,
    segments: &[(u64, u64)],
    mut visit: impl FnMut(u64, Option<&[u8]>, bool) -> io::Result<()>,
) -> io::Result<Option<Torn>> {
    let mut torn = None;
    for (place, &(seq, _)) in segments.iter().enumerate() {
        let path = segment_path(&dir.join("log"), seq);
        let active = place + 1 == segments.len();
        torn = (|| {
            let file = File::open(&path)?;
            let tail = read_segment(&file, seq, active, Fsync::Always, &mut visit)?;
            let Some(offset) = tail else { return Ok(None) };
            // from the start of the file again
            let hidden = replay(&File::open(&path)?, Fsync::Never, |_| Ok(()));
            Ok(Some(Torn {
                offset,
                bytes: file.metadata()?.len().saturating_sub(offset),
                hides_record: hidden.is_err(),
            }))
        })()
        .map_err(|e| at(&path, e))?;
    }
    Ok(torn)
}

/// keep a node from starting while an offline command reads this log
pub(crate) fn lock_stopped(dir: &Path) -> io::Result<File> {
    let file = File::open(dir.join("log").join(LOCK))?;
    flock(&file, FlockOperation::NonBlockingLockExclusive)?;
    Ok(file)
}

/// A restore holds the same lock as a start, then refuses all published segments and other files.
pub(crate) fn lock_restore(dir: &Path) -> io::Result<File> {
    let log = dir.join("log");
    create_directory(&log, Fsync::Always)?;
    let lock = private_file()
        .create(true)
        .truncate(false)
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
        .open(log.join(LOCK))?;
    if !lock.metadata()?.is_file() {
        return Err(io::Error::other("wal_dir log lock is not a regular file"));
    }
    flock(&lock, FlockOperation::NonBlockingLockExclusive)?;
    for entry in fs::read_dir(&log)? {
        let entry = entry?;
        let name = entry.file_name();
        if (name != LOCK && name != TEMP) || !entry.file_type()?.is_file() {
            return Err(io::Error::other("wal_dir is in use: its log is not empty"));
        }
    }
    sync_dir(&log)?;
    sync_dir(dir)?;
    Ok(lock)
}

/// whether a node holds the log in `dir`, none when the log has no lock file. a running node does not notice
/// the question. the answer gives the lock back at once, and a node that starts in that instant ends
pub(crate) fn held(dir: &Path) -> io::Result<Option<bool>> {
    let lock = match File::open(dir.join("log").join(LOCK)) {
        Ok(lock) => lock,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    match flock(&lock, FlockOperation::NonBlockingLockShared) {
        Ok(()) => flock(&lock, FlockOperation::Unlock)?,
        Err(rustix::io::Errno::WOULDBLOCK) => return Ok(Some(true)),
        Err(e) => return Err(e.into()),
    }
    Ok(Some(false))
}

pub(crate) struct PublishedSegment {
    file: File,
    bytes: u64,
    write_time: Duration,
    sync_time: Duration,
}

/// the caller holds the directory lock from before reading its contents through this return.
pub(crate) fn publish_segment(
    log: &Path,
    seq: u64,
    frames: &[Vec<u8>],
    points: &Failpoints,
) -> io::Result<PublishedSegment> {
    validate_frames(frames)?;
    let path = segment_path(log, seq);
    if path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "segment exists",
        ));
    }
    let temp = log.join(TEMP);
    // a process can have stopped before rename. only the lock owner uses this name.
    match fs::remove_file(&temp) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let file = private_file()
        .read(true)
        .append(true)
        .create_new(true)
        .open(&temp)?;
    points.hit(Failpoint::AfterSegmentCreate);
    let start = Instant::now();
    let bytes = beside_the_runtime(|| write_frames(&file, frames))?;
    let write_time = start.elapsed();
    points.hit(Failpoint::AfterSegmentWrite);
    let sync_time = sync_file(&file)?;
    points.hit(Failpoint::AfterSegmentSync);
    fs::rename(temp, path)?;
    points.hit(Failpoint::AfterSegmentRename);
    sync_dir(log)?;
    points.hit(Failpoint::AfterSegmentDirSync);
    Ok(PublishedSegment {
        file,
        bytes,
        write_time,
        sync_time,
    })
}

fn segment_path(log: &Path, seq: u64) -> PathBuf {
    log.join(format!("{seq:016x}.seg"))
}

pub(crate) fn sync_predecessor(log: &Path, seq: u64) -> io::Result<()> {
    sync_file(&File::open(segment_path(log, seq))?)?;
    Ok(())
}

/// the number of the segment after `seq`
fn after(seq: u64) -> io::Result<u64> {
    seq.checked_add(1)
        .ok_or_else(|| io::Error::other("WAL segment numbers exhausted"))
}

/// each with its length, in order, and the number of the next one. an open and `wal-info` both ask here, so
/// what the names in the directory forbid is refused by both
fn list_segments(log: &Path) -> io::Result<(Vec<(u64, u64)>, u64)> {
    let mut segments = Vec::new();
    for entry in fs::read_dir(log)? {
        let entry = entry?;
        let name = entry.file_name();
        // an open can neither lock nor remove a directory
        if (name == LOCK || name == TEMP) && !entry.file_type()?.is_dir() {
            continue;
        }
        let seq = name
            .to_str()
            .and_then(|s| s.strip_suffix(".seg"))
            .filter(|s| {
                s.len() == 16
                    && s.bytes()
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            })
            .and_then(|s| u64::from_str_radix(s, 16).ok());
        let regular = entry.file_type()?.is_file();
        let Some(seq) = seq.filter(|_| regular) else {
            return Err(io::Error::other(format!(
                "unexpected WAL segment {}",
                entry.path().display()
            )));
        };
        segments.push((seq, entry.metadata()?.len()));
    }
    segments.sort_unstable();
    let gap = segments
        .windows(2)
        .find(|p| p[0].0.checked_add(1) != Some(p[1].0));
    if let Some(pair) = gap {
        return Err(io::Error::other(format!(
            "nonconsecutive WAL segments {:016x}.seg and {:016x}.seg",
            pair[0].0, pair[1].0
        )));
    }
    let next = segments.last().map_or(Ok(0), |(seq, _)| after(*seq))?;
    Ok((segments, next))
}

fn validate_frames(records: &[impl AsRef<[u8]>]) -> io::Result<()> {
    if records.iter().any(|r| r.as_ref().len() > MAX_RECORD_LEN) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "WAL record too large",
        ));
    }
    Ok(())
}

/// returns the length of the frames
fn write_frames(mut file: impl Write, records: &[impl AsRef<[u8]>]) -> io::Result<u64> {
    let mut written = 0;
    // a call for each record holds the node up when a change of the voters brings thousands of them
    let mut group = Vec::new();
    for record in records {
        let payload = record.as_ref();
        let len = payload.len() as u32;
        let mut header = [0; HEADER_LEN];
        header[..4].copy_from_slice(&len.to_be_bytes());
        header[4..8].copy_from_slice(&(!len).to_be_bytes());
        header[8..].copy_from_slice(&crc32fast::hash(payload).to_be_bytes());
        group.extend_from_slice(&header);
        let large = payload.len() >= GROUP_LEN;
        if !large {
            group.extend_from_slice(payload);
        }
        if large || group.len() >= GROUP_LEN {
            file.write_all(&group)?;
            group.clear();
        }
        if large {
            file.write_all(payload)?;
        }
        written += (HEADER_LEN + payload.len()) as u64;
    }
    file.write_all(&group)?;
    Ok(written)
}

fn at(path: &Path, e: io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{}: {e}", path.display()))
}

pub(crate) fn sync_dir(path: &Path) -> io::Result<()> {
    let dir = File::from(rustix::fs::open(
        path,
        rustix::fs::OFlags::DIRECTORY | rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )?);
    beside_the_runtime(|| dir.sync_all())?;
    #[cfg(test)]
    power::synced_dir(path);
    Ok(())
}

pub(crate) fn sync_file(file: &File) -> io::Result<Duration> {
    let time = beside_the_runtime(|| {
        let start = Instant::now();
        #[cfg(test)]
        if let Some(delay) = tests::NEXT_SYNC_DELAY.take() {
            std::thread::sleep(delay);
        }
        file.sync_all()?;
        Ok::<_, io::Error>(start.elapsed())
    })?;
    #[cfg(test)]
    power::synced_file(file);
    Ok(time)
}

#[cfg(test)]
pub(crate) mod power;

/// waits for the disk in the task of the caller, and gives the worker of the runtime to the other tasks.
/// else those that gave way on this worker (`yield_now`, a spent budget) wait until the caller gives way
/// itself. the node actor does so after 128 rounds at the latest, each with a sync: seconds on a busy disk
pub(crate) fn beside_the_runtime<T>(wait: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => block_in_place(wait),
        // tokio refuses it on a runtime of one thread, which only tests have
        _ => wait(),
    }
}

pub(crate) fn private_file() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true).mode(0o600);
    options
}

pub(crate) fn create_directory(dir: &Path, fsync: Fsync) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    if fsync == Fsync::Never {
        return builder.recursive(true).create(dir);
    }
    if dir.is_dir() {
        return Ok(());
    }
    let parent = parent_dir(dir);
    if parent.is_dir() {
        // the previous attempt may have stopped just after making this parent
        sync_dir(parent_dir(parent))?;
    } else {
        create_directory(parent, fsync)?;
    }
    match builder.create(dir) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists && dir.is_dir() => {}
        Err(err) => return Err(err),
    }
    sync_dir(parent)
}

pub(crate) fn parent_dir(dir: &Path) -> &Path {
    dir.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| if dir.has_root() { dir } else { Path::new(".") })
}

/// the payload length and checksum of a record header, when its length is consistent.
fn decode_header(header: &[u8]) -> Option<(usize, u32)> {
    let len = u32::from_be_bytes(header[..4].try_into().unwrap());
    let inverse = u32::from_be_bytes(header[4..8].try_into().unwrap());
    let crc = u32::from_be_bytes(header[8..HEADER_LEN].try_into().unwrap());
    (inverse == !len && len as usize <= MAX_RECORD_LEN).then_some((len as usize, crc))
}

fn replay(
    file: &File,
    fsync: Fsync,
    mut visit: impl FnMut(&[u8]) -> io::Result<()>,
) -> io::Result<Option<u64>> {
    let end = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut offset = 0;
    let mut payload = Vec::new();
    // a header that does not fit is a torn tail: no record can follow it
    while end - offset >= HEADER_LEN as u64 {
        let mut header = [0; HEADER_LEN];
        reader.read_exact(&mut header)?;
        let (detail, scan_from) = match decode_header(&header) {
            // no trusted extent: any later offset may start a record
            None => ("invalid length", offset + 1),
            Some((len, crc)) => {
                let next = offset + (HEADER_LEN + len) as u64;
                if next > end {
                    break;
                }
                payload.resize(len, 0);
                reader.read_exact(&mut payload)?;
                if crc32fast::hash(&payload) == crc {
                    visit(&payload)?;
                    offset = next;
                    continue;
                }
                ("checksum mismatch", next)
            }
        };
        if fsync == Fsync::Never && valid_record_after(file, scan_from, end)? {
            return Err(corrupt(offset, detail));
        }
        break;
    }
    Ok((offset != end).then_some(offset))
}

/// whether a complete record with a consistent header and checksum starts at any offset in
/// [from, end)
fn valid_record_after(file: &File, from: u64, end: u64) -> io::Result<bool> {
    const CHUNK: usize = 64 * 1024;
    let mut start = from;
    let mut window = Vec::new();
    let mut payload = Vec::new();
    while end.saturating_sub(start) >= HEADER_LEN as u64 {
        window.resize(CHUNK.min((end - start) as usize), 0);
        file.read_exact_at(&mut window, start)?;
        for (at, header) in (start..).zip(window.windows(HEADER_LEN)) {
            let Some((len, crc)) = decode_header(header) else {
                continue;
            };
            if at + ((HEADER_LEN + len) as u64) <= end {
                payload.resize(len, 0);
                file.read_exact_at(&mut payload, at + HEADER_LEN as u64)?;
                if crc32fast::hash(&payload) == crc {
                    return Ok(true);
                }
            }
        }
        // the next window starts at the first header this one could not hold whole
        start += (window.len() - HEADER_LEN + 1) as u64;
    }
    Ok(false)
}

fn corrupt(offset: u64, detail: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("corrupt WAL at byte {offset}: {detail}"),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::testing::WAIT;
    use rustix::io::Errno;
    use std::os::fd::OwnedFd;

    thread_local! {
        pub(crate) static NEXT_SYNC_DELAY: std::cell::Cell<Option<Duration>> =
            const { std::cell::Cell::new(None) };
    }

    /// after a writer is dropped or an open has failed: a process that another test of this binary
    /// starts holds the lock too, from its fork to its exec
    pub(crate) fn until_free(dir: &Path) {
        let file = File::open(dir.join("log").join(LOCK)).unwrap();
        let started = Instant::now();
        while let Err(error) = flock(&file, FlockOperation::NonBlockingLockExclusive) {
            assert!(
                error == Errno::WOULDBLOCK && started.elapsed() < WAIT,
                "the log in {} stays locked: {error}",
                dir.display()
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        // by name: to close is not enough while such a process has a copy of this descriptor
        flock(&file, FlockOperation::Unlock).unwrap();
    }

    /// a log on a disk that takes no more than a pipe holds, until somebody reads it
    pub(crate) fn piped_wal(fsync: Fsync) -> (io::PipeReader, Wal) {
        let (disk, file) = io::pipe().unwrap();
        let file = File::from(OwnedFd::from(file));
        let wal = Wal {
            log: PathBuf::new(),
            _lock: file.try_clone().unwrap(),
            first: 0,
            next: 1,
            bytes: 0,
            file: Some(file),
            fsync,
            failed: false,
            unsynced_since: None,
            sync: Syncs::default(),
            write_time: Duration::ZERO,
            written: 0,
        };
        (disk, wal)
    }

    fn open_replaying(dir: &Path, fsync: Fsync) -> io::Result<(Wal, Vec<Vec<u8>>)> {
        let mut records = Vec::new();
        let wal = Wal::open(dir, fsync, |payload| {
            records.push(payload.to_vec());
            Ok(())
        })?;
        Ok((wal, records))
    }

    #[test]
    fn replays_groups_in_order_and_prevents_a_second_writer() {
        let base = tempfile::tempdir().unwrap();
        let dir = base.path().join("nested").join("log");
        let (mut wal, records) = open_replaying(&dir, Fsync::Always).unwrap();
        assert!(records.is_empty());
        assert!(open_replaying(&dir, Fsync::Always).is_err());
        wal.append_group(&[b"first".as_slice(), b"", b"second"])
            .unwrap();
        wal.append_group(&[b"third"]).unwrap();
        assert_eq!(wal.written, 4 * HEADER_LEN as u64 + 16);
        drop(wal);
        until_free(&dir);
        let (wal, records) = open_replaying(&dir, Fsync::Always).unwrap();
        assert_eq!(wal.written, 0);
        assert_eq!(records, [b"first".as_slice(), b"", b"second", b"third"]);
    }

    #[test]
    fn discards_a_torn_final_header_or_payload_before_resuming() {
        for missing in [1, 5] {
            let dir = tempfile::tempdir().unwrap();
            let (mut wal, _) = open_replaying(dir.path(), Fsync::Always).unwrap();
            wal.append_group(&[b"one", b"two"]).unwrap();
            let len = wal.active().unwrap().metadata().unwrap().len();
            wal.active().unwrap().set_len(len - missing).unwrap();
            drop(wal);
            until_free(dir.path());
            let (mut wal, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
            assert_eq!(records, [b"one"]);
            wal.append_group(&[b"new"]).unwrap();
            drop(wal);
            until_free(dir.path());
            let (_, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
            assert_eq!(records, [b"one".as_slice(), b"new"]);
        }
    }

    #[test]
    fn damaged_closed_segment_and_missing_middle_segment_refuse_open() {
        let dir = tempfile::tempdir().unwrap();
        let points = Failpoints::new(false);
        for mode in [Fsync::Never, Fsync::Always] {
            let root = tempfile::tempdir_in(dir.path()).unwrap();
            let (mut wal, _) = open_replaying(root.path(), mode).unwrap();
            wal.append_group(&[b"closed"]).unwrap();
            wal.rotate(&[b"middle".to_vec()], &points).unwrap();
            wal.rotate(&[b"last".to_vec()], &points).unwrap();
            let first = wal.path(0);
            let middle = wal.path(1);
            drop(wal);
            until_free(root.path());
            let good = fs::read(&first).unwrap();
            let torn = &good[..good.len() - 1];
            fs::write(&first, torn).unwrap();
            let err = open_replaying(root.path(), mode).err().unwrap();
            assert!(err.to_string().contains("0000000000000000.seg"));
            assert_eq!(fs::read(&first).unwrap(), torn);
            fs::write(first, good).unwrap();
            fs::remove_file(middle).unwrap();
            until_free(root.path());
            let err = open_replaying(root.path(), mode).err().unwrap();
            assert!(err.to_string().contains("nonconsecutive"));
        }
    }

    #[test]
    fn legacy_wal_and_foreign_base_are_refused_before_creating_a_segment() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        fs::write(dir.join("node.wal"), b"old").unwrap();
        let err = open_replaying(dir, Fsync::Never).err().unwrap();
        assert!(err.to_string().contains("node.wal"));
        assert!(!dir.join("log").exists());
        fs::remove_file(dir.join("node.wal")).unwrap();
        let base = dir.join("bases");
        fs::create_dir(&base).unwrap();
        fs::write(base.join("foreign"), b"old").unwrap();
        fs::write(dir.join("backend.run_id"), b"old").unwrap();
        let err = open_replaying(dir, Fsync::Never).err().unwrap();
        assert!(err.to_string().contains(base.to_str().unwrap()));
        assert!(!dir.join(WAL_NAME).exists());
        assert!(dir.join("backend.run_id").exists());
        fs::remove_file(base.join("foreign")).unwrap();
        until_free(dir);
        let (wal, _) = open_replaying(dir, Fsync::Never).unwrap();
        assert!(!dir.join("backend.run_id").exists());
        drop(wal);
        fs::remove_dir(&base).unwrap();
        until_free(dir);
        let err = open_replaying(dir, Fsync::Never).err().unwrap();
        assert!(err.to_string().contains(base.to_str().unwrap()));
        assert!(!base.exists());
    }

    #[test]
    fn removal_refuses_the_active_segment_and_an_unlink_error_stops_the_writer() {
        let root = tempfile::tempdir().unwrap();
        let (mut wal, _) = open_replaying(root.path(), Fsync::Never).unwrap();
        let points = Failpoints::new(false);
        assert!(wal.remove_oldest(1, &points).is_err());
        assert_eq!(wal.next_seq(), 1);
        wal.rotate(&[b"group".to_vec()], &points).unwrap();
        fs::remove_file(wal.path(0)).unwrap();
        assert!(wal.remove_oldest(1, &points).is_err());
        assert!(wal.append_group(&[b"vote"]).is_err());
        assert!(wal.make_durable().is_err());
        assert!(wal.rotate(&[], &points).is_err());
    }

    fn frame(payload: &[u8]) -> Vec<u8> {
        let len = payload.len() as u32;
        let mut record = Vec::new();
        record.extend_from_slice(&len.to_be_bytes());
        record.extend_from_slice(&(!len).to_be_bytes());
        record.extend_from_slice(&crc32fast::hash(payload).to_be_bytes());
        record.extend_from_slice(payload);
        record
    }

    /// a client in the middle of its EXEC gives way to others and then waits in a list of its worker, which
    /// no other worker can take it from. the node actor goes from one sync to the next in one step as
    /// long as there is work, and such a client must not wait for the end of that
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn the_worker_serves_other_tasks_while_the_log_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, _) = open_replaying(dir.path(), Fsync::Always).unwrap();
        let (served, mut client) = tokio::sync::oneshot::channel();
        let actor = tokio::spawn(async move {
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                let _ = served.send(());
            });
            let started = Instant::now();
            while client.try_recv().is_err() {
                assert!(started.elapsed() < WAIT, "it waits for the end of the step");
                wal.append_group(&[b"record"]).unwrap();
            }
        });
        actor.await.unwrap();
    }

    /// a busy disk holds up a write before any sync. here it is a pipe that takes no more until the other task
    /// of the only worker has run
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn the_worker_serves_other_tasks_while_a_write_waits() {
        let (mut disk, mut wal) = piped_wal(Fsync::Always);
        let (served, client) = std::sync::mpsc::channel();
        let disk = std::thread::spawn(move || {
            let served = client.recv_timeout(WAIT);
            io::copy(&mut disk, &mut io::sink()).unwrap();
            served
        });
        let actor = tokio::spawn(async move {
            tokio::spawn(async move { served.send(()) });
            wal.append_unsynced(&[vec![0; 1 << 20]]).unwrap();
        });
        actor.await.unwrap();
        disk.join()
            .unwrap()
            .expect("it waits for the end of the write");
    }

    /// the disk takes nothing for 100 ms, and there is no sync to blame
    #[test]
    fn a_write_that_waits_for_the_disk_has_its_own_time() {
        let (mut disk, mut wal) = piped_wal(Fsync::Never);
        let disk = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            io::copy(&mut disk, &mut io::sink()).unwrap();
        });
        wal.append_unsynced(&[vec![0; 1 << 20]]).unwrap();
        assert!(wal.write_time() >= Duration::from_millis(90));
        assert_eq!(wal.sync_time(), Duration::ZERO);
        drop(wal);
        disk.join().unwrap();
    }

    /// each call asks the system once, and thousands of small records come in one turn when the voters change
    #[test]
    fn the_small_records_of_a_group_go_to_the_file_together() {
        struct Calls(Vec<Vec<u8>>);
        impl Write for Calls {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.push(bytes.to_vec());
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut records = vec![vec![7; 40]; 10_000];
        records.insert(5_000, vec![8; 2 * GROUP_LEN]);
        let mut calls = Calls(Vec::new());
        let written = write_frames(&mut calls, &records).unwrap();
        assert!(calls.0.len() < 10, "{}", calls.0.len());
        let bytes = calls.0.concat();
        assert_eq!(bytes.len() as u64, written);
        let frames: Vec<u8> = records.iter().flat_map(|record| frame(record)).collect();
        assert!(bytes == frames);
    }

    fn append_raw(dir: &Path, bytes: &[u8]) {
        let mut file = OpenOptions::new()
            .append(true)
            .open(dir.join(WAL_NAME))
            .unwrap();
        file.write_all(bytes).unwrap();
    }

    /// learned records are written without a sync, so a power loss can leave the bytes
    /// after the last sync torn: a short header, a zero-filled header (here with zero-filled
    /// space after it) or a full-length payload whose checksum does not match. each is discarded
    /// and the durable prefix is kept
    #[test]
    fn discards_a_damaged_final_record_with_nothing_valid_after_it() {
        let mut torn_payload = frame(b"eabcd");
        torn_payload[HEADER_LEN + 3..].fill(0);
        let suffixes = [
            frame(b"two")[..7].to_vec(),
            vec![0; HEADER_LEN],
            vec![0; 4096],
            torn_payload,
        ];
        for suffix in suffixes {
            let dir = tempfile::tempdir().unwrap();
            let (mut wal, _) = open_replaying(dir.path(), Fsync::Always).unwrap();
            wal.append_group(&[b"one"]).unwrap();
            let durable = wal.active().unwrap().metadata().unwrap().len();
            drop(wal);
            until_free(dir.path());
            append_raw(dir.path(), &suffix);
            let (mut wal, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
            assert_eq!(records, [b"one"]);
            assert_eq!(wal.active().unwrap().metadata().unwrap().len(), durable);
            wal.append_group(&[b"new"]).unwrap();
            drop(wal);
            until_free(dir.path());
            let (_, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
            assert_eq!(records, [b"one".as_slice(), b"new"]);
        }
    }

    /// damage followed by a valid record is not a torn tail: replay refuses and keeps the file
    #[test]
    fn refuses_damage_followed_by_a_valid_record_without_truncating() {
        let one = frame(b"one");
        // a flipped length, inverse, checksum or payload byte of record two, or its header zeroed
        let damage = [Some(0), Some(4), Some(8), Some(HEADER_LEN), None];
        for damage in damage {
            let dir = tempfile::tempdir().unwrap();
            let (mut wal, _) = open_replaying(dir.path(), Fsync::Never).unwrap();
            wal.append_group(&[b"one", b"two", b"three".as_slice()])
                .unwrap();
            drop(wal);
            until_free(dir.path());
            let path = dir.path().join(WAL_NAME);
            let mut log = fs::read(&path).unwrap();
            match damage {
                Some(at) => log[one.len() + at] ^= 0x80,
                None => log[one.len()..one.len() + HEADER_LEN].fill(0),
            }
            fs::write(&path, &log).unwrap();
            let error = open_replaying(dir.path(), Fsync::Never).err().unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(error.to_string().contains(&format!("byte {}", one.len())));
            assert_eq!(fs::read(path).unwrap(), log);
        }
    }

    #[test]
    fn recovers_the_contiguous_prefix_when_unsynced_records_tear() {
        let with_later = [b"damaged".as_slice(), b"later", b"last"];
        let long_frame = frame(&[0; 64]);
        let record_like_payload = frame(b"opaque bytes");
        let final_record = [record_like_payload.as_slice()];
        for (case, suffix, at, damage) in [
            ("invalid header", &with_later[..], 0, &[0; HEADER_LEN][..]),
            ("checksum mismatch", &with_later[..], HEADER_LEN, &[0]),
            (
                "payload past EOF",
                &with_later[..],
                0,
                &long_frame[..HEADER_LEN],
            ),
            (
                "record-like payload",
                &final_record[..],
                0,
                &[0; HEADER_LEN],
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (mut wal, _) = open_replaying(dir.path(), Fsync::Always).unwrap();
            wal.append_group(&[b"durable"]).unwrap();
            wal.append_unsynced(&[b"before"]).unwrap();
            let prefix_len = wal.active().unwrap().metadata().unwrap().len();
            wal.append_unsynced(suffix).unwrap();
            assert_eq!(wal.syncs(), 1, "{case}");
            drop(wal);
            until_free(dir.path());

            OpenOptions::new()
                .write(true)
                .open(dir.path().join(WAL_NAME))
                .unwrap()
                .write_all_at(damage, prefix_len + at as u64)
                .unwrap();

            let (mut wal, records) = open_replaying(dir.path(), Fsync::Always)
                .unwrap_or_else(|err| panic!("{case}: {err}"));
            assert_eq!(records, [b"durable".as_slice(), b"before"], "{case}");
            assert_eq!(
                wal.active().unwrap().metadata().unwrap().len(),
                prefix_len,
                "{case}"
            );
            wal.append_group(&[b"new"]).unwrap();
            drop(wal);
            until_free(dir.path());
            let (_, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
            assert_eq!(
                records,
                [b"durable".as_slice(), b"before", b"new"],
                "{case}"
            );
        }
    }

    #[test]
    fn replay_error_leaves_even_a_torn_tail_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, _) = open_replaying(dir.path(), Fsync::Always).unwrap();
        wal.append_group(&[b"one", b"two", b"three".as_slice()])
            .unwrap();
        let len = wal.active().unwrap().metadata().unwrap().len();
        wal.active().unwrap().set_len(len - 1).unwrap();
        drop(wal);
        until_free(dir.path());
        let path = dir.path().join(WAL_NAME);
        let before = fs::read(&path).unwrap();
        let mut visited = Vec::new();
        let error = Wal::open(dir.path(), Fsync::Always, |payload| {
            if payload == b"two" {
                return Err(io::Error::other("decoder error"));
            }
            visited.push(payload.to_vec());
            Ok(())
        })
        .err()
        .unwrap();
        assert!(error.to_string().ends_with(".seg: decoder error"));
        assert_eq!(visited, [b"one"]);
        assert_eq!(fs::read(&path).unwrap(), before);
        // the failed open had the lock too
        until_free(dir.path());
        let (_, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
        assert_eq!(records, [b"one", b"two"]);
    }

    #[test]
    fn unsynced_records_replay_and_sync_with_the_next_group() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, _) = open_replaying(dir.path(), Fsync::Always).unwrap();
        wal.append_unsynced(&[b"learned"]).unwrap();
        assert_eq!(wal.syncs(), 0);
        wal.sync_older_than(Duration::from_secs(3600)).unwrap();
        assert_eq!(wal.syncs(), 0);
        wal.append_group(&[b"vote"]).unwrap();
        assert_eq!(wal.syncs(), 1);
        wal.sync_older_than(Duration::ZERO).unwrap();
        assert_eq!(wal.syncs(), 1, "nothing left to sync");
        wal.append_unsynced(&[b"late"]).unwrap();
        wal.sync_older_than(Duration::ZERO).unwrap();
        assert_eq!(wal.syncs(), 2);
        drop(wal);
        until_free(dir.path());
        let (_, records) = open_replaying(dir.path(), Fsync::Always).unwrap();
        assert_eq!(records, [b"learned".as_slice(), b"vote", b"late"]);
    }

    #[test]
    fn oversized_record_rejects_the_entire_batch_before_writing() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), Fsync::Never, |_| Ok(())).unwrap();
        let large = vec![0; MAX_RECORD_LEN + 1];
        let error = wal
            .append_group(&[b"valid".as_slice(), &large])
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(wal.active().unwrap().metadata().unwrap().len(), 0);
        wal.append_group(&[b"valid"]).unwrap();
    }

    #[test]
    fn write_failure_poisoning_prevents_further_appends() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), Fsync::Never, |_| Ok(())).unwrap();
        wal.file = Some(File::open(dir.path().join(WAL_NAME)).unwrap());
        assert!(wal.append_group(&[b"fails"]).is_err());
        assert_eq!(
            wal.append_group(&[b"later"]).unwrap_err().to_string(),
            "WAL failed on a prior append",
        );
        assert_eq!(wal.active().unwrap().metadata().unwrap().len(), 0);
    }
}
