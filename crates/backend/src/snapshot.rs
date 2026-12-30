//! one snapshot of the own backend that holds exactly one marker (docs/decisions.md C8, steps 1 to 8).
//!
//! `Take::prepare` asks the applier's backend, and `Take::connect` makes the second connection while the
//! applier goes on. the caller holds the batches for `Ready::begin` only, so the fork of the backend lies
//! between two batches: the counters before and after it, read on the applier's connection, prove that
//! one fork ran, and that it is the one of this stream. then `Snapshot` reads the RDB in a task of its own
//! while the applier goes on.

use std::{io, str::FromStr, time::Duration};

use bytes::{Buf, Bytes, BytesMut};
use tokio::time::timeout;

use crate::{
    Applier, Error,
    conn::{Conn, MAX_CONTROL_REPLY, describe, info_field, run_id_of},
    rdb,
};

/// how long a backend may be silent on the connection of the snapshot
const SILENCE: Duration = Duration::from_secs(30);
/// the shortest deadline of a fork
const FORK: Duration = Duration::from_secs(1);
/// a fork is given up when it takes this many times as long as expected,
const FORK_FACTOR: u64 = 4;
/// and expected is at least this for each GiB of the dataset
const FORK_US_PER_GIB: u64 = 20_000;

/// room for one read of the stream
const CHUNK: usize = 256 * 1024;
/// the longest line in front of the RDB
const MAX_LINE: usize = 1024;
/// of the text that ends the RDB
const MARK_LEN: usize = 40;
/// the end of the stream that is held back until more of it came: a mark but for its last byte, and
/// before it the end code and the checksum, which are judged together
const HELD: usize = (MARK_LEN - 1) + (1 + rdb::SUM_LEN);

/// the time limits of a take
#[derive(Clone, Copy, Debug)]
pub struct Deadlines {
    /// of the `+FULLRESYNC` line, `take_hold_ms`
    pub line: Duration,
    /// of the fork, at least; the last fork and the size of the dataset can make it longer
    pub fork: Duration,
    /// without a byte on the connection of the snapshot
    pub silence: Duration,
}

impl Deadlines {
    /// those of the contract
    pub fn new(take_hold: Duration) -> Self {
        Self {
            line: take_hold,
            fork: FORK,
            silence: SILENCE,
        }
    }

    fn fork_of(&self, latest_fork_us: u64, used_memory: u64) -> Duration {
        let by_size = (u128::from(used_memory) * u128::from(FORK_US_PER_GIB)) >> 30;
        let expected = latest_fork_us.max(u64::try_from(by_size).unwrap_or(u64::MAX));
        self.fork
            .max(Duration::from_micros(expected.saturating_mul(FORK_FACTOR)))
    }
}

/// why there is no snapshot. the connection of the snapshot is closed, and the applier goes on, unless
/// it is `Applier`
#[derive(Debug, thiserror::Error)]
pub enum TakeError {
    /// the applier's own connection failed and it is poisoned, as by a failed batch
    #[error("the applier's connection failed in a take: {0}")]
    Applier(Error),
    #[error("INFO of the backend has no usable {0}")]
    Info(&'static str),
    #[error("the connection of the snapshot failed: {0}")]
    Connection(Error),
    #[error("no byte on the connection of the snapshot for {0:?}")]
    Silence(Duration),
    #[error("the applier's backend is process {applier}, the snapshot reached process {snapshot}")]
    OtherProcess { applier: String, snapshot: String },
    #[error("the backend has a child process")]
    ChildRuns,
    #[error("the backend has {0} replicas")]
    HasReplicas(u64),
    #[error("no +FULLRESYNC within {0:?}")]
    NoLine(Duration),
    #[error("the backend answered PSYNC with {0:?}, not with +FULLRESYNC")]
    NotFullResync(String),
    #[error("the backend did not answer INFO within {0:?}, the time for its fork")]
    ForkDeadline(Duration),
    #[error(
        "total_forks went from {before} to {after}, not up by one: the marker of the RDB is not known"
    )]
    ForkCount { before: u64, after: u64 },
    #[error("the RDB begins at offset {line}, the backend is at {backend}: something wrote to it")]
    Offset { line: u64, backend: u64 },
    #[error("{0:?} in front of the RDB, not $EOF: with {MARK_LEN} bytes")]
    NoMark(String),
    #[error("the RDB does not begin with VALKEY081")]
    Start,
    #[error("the stream ended without the mark behind the RDB")]
    Ended,
    #[error("bytes behind the mark that ends the RDB")]
    Behind,
    #[error("an RDB of {0} bytes is none")]
    Short(u64),
    #[error("the RDB has no end code in front of its checksum")]
    NoEndCode,
    #[error("the checksum of the RDB is zero: the backend runs with rdbchecksum no")]
    NoChecksum,
    #[error("the checksum of the RDB is {stored:016x}, its bytes give {computed:016x}")]
    Checksum { stored: u64, computed: u64 },
    #[error("cannot keep the RDB: {0}")]
    Sink(io::Error),
}

/// a take that can go on: the backend had neither a child process nor a replica
pub struct Take {
    address: String,
    deadlines: Deadlines,
    /// of the backend in bytes: with no base file yet, the caller judges the room for one by it
    pub used_memory: u64,
}

/// a take with a connection of its own that is ready to ask for the RDB
pub struct Ready {
    conn: Conn,
    run_id: String,
    deadlines: Deadlines,
    /// `valkey_version` of the process that writes the RDB
    pub backend_version: String,
}

/// the RDB of a backend on its way. dropped, it closes the connection, which ends the child process of
/// the backend; the applier does not notice
pub struct Snapshot {
    conn: Conn,
    silence: Duration,
}

/// an RDB that came whole
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RdbEnd {
    pub len: u64,
    pub crc64: u64,
}

impl Take {
    /// step 1. the applier is free again when this returns
    pub async fn prepare(applier: &mut Applier, deadlines: Deadlines) -> Result<Take, TakeError> {
        let facts = Facts::ask(applier, &deadlines).await?;
        Ok(Take {
            address: applier.address().to_owned(),
            deadlines,
            used_memory: facts.used_memory,
        })
    }

    /// step 2, beside the batches
    pub async fn connect(self) -> Result<Ready, TakeError> {
        let silence = self.deadlines.silence;
        let mut conn = timeout(silence, Conn::connect(&self.address))
            .await
            .map_err(|_| TakeError::Silence(silence))?
            .map_err(TakeError::Connection)?;
        let info = call(&mut conn, &["INFO", "server"], silence).await?;
        let run_id = run_id_of(&info).map_err(TakeError::Connection)?;
        let backend_version: String = field(&info, "valkey_version")?;
        // each alone: valkey refuses a PSYNC that comes in one write with them
        for option in [
            ["capa", "eof"],
            ["version", &backend_version],
            ["rdb-only", "1"],
        ] {
            let reply = call(&mut conn, &["REPLCONF", option[0], option[1]], silence).await?;
            if &reply[..] != b"+OK\r\n" {
                return Err(TakeError::Connection(Error::Backend(describe(&reply))));
            }
        }
        Ok(Ready {
            conn,
            run_id,
            deadlines: self.deadlines,
            backend_version,
        })
    }
}

impl Ready {
    /// steps 4 to 6: the RDB of what the applier has published. the borrow is the hold, so no batch runs
    /// before the fork is over
    pub async fn begin(mut self, applier: &mut Applier) -> Result<Snapshot, TakeError> {
        // batches ran since `prepare`, and the applier can have a new connection: nothing that was asked
        // there still counts
        let facts = Facts::ask(applier, &self.deadlines).await?;
        // two processes can be alive behind one address (A9)
        if facts.run_id != self.run_id {
            return Err(TakeError::OtherProcess {
                applier: facts.run_id,
                snapshot: self.run_id,
            });
        }

        let silence = self.deadlines.silence;
        let answer = async {
            let sent = self.conn.send(&["PSYNC", "?", "-1"]).await;
            sent.map_err(TakeError::Connection)?;
            line(&mut self.conn, silence).await
        };
        let answer = timeout(self.deadlines.line, answer)
            .await
            .map_err(|_| TakeError::NoLine(self.deadlines.line))??;
        let offset = offset(&answer).ok_or_else(|| TakeError::NotFullResync(describe(&answer)))?;

        // the line leaves before the fork and this answer comes after it, so the wait has the deadline of
        // the fork
        let info = ask(applier, &["stats", "replication"], facts.fork).await?;
        let (before, after) = (facts.forks, field(&info, "total_forks")?);
        if before.checked_add(1) != Some(after) {
            return Err(TakeError::ForkCount { before, after });
        }
        let backend = field(&info, "master_repl_offset")?;
        if offset != backend {
            return Err(TakeError::Offset {
                line: offset,
                backend,
            });
        }
        Ok(Snapshot {
            conn: self.conn,
            silence,
        })
    }
}

/// what the applier's backend says of itself before a fork
struct Facts {
    run_id: String,
    forks: u64,
    used_memory: u64,
    /// the deadline of the next fork
    fork: Duration,
}

impl Facts {
    /// an error too when the backend has a child process or a replica
    async fn ask(applier: &mut Applier, deadlines: &Deadlines) -> Result<Facts, TakeError> {
        const SECTIONS: [&str; 5] = ["server", "persistence", "replication", "stats", "memory"];
        let info = ask(applier, &SECTIONS, deadlines.fork).await?;
        for child in [
            "rdb_bgsave_in_progress",
            "aof_rewrite_in_progress",
            "module_fork_in_progress",
        ] {
            if field::<u8>(&info, child)? != 0 {
                return Err(TakeError::ChildRuns);
            }
        }
        let replicas = field(&info, "connected_slaves")?;
        if replicas != 0 {
            return Err(TakeError::HasReplicas(replicas));
        }
        let used_memory = field(&info, "used_memory")?;
        Ok(Facts {
            run_id: field(&info, "run_id")?,
            forks: field(&info, "total_forks")?,
            used_memory,
            fork: deadlines.fork_of(field(&info, "latest_fork_usec")?, used_memory),
        })
    }
}

impl Snapshot {
    /// step 8: gives the RDB to `sink`, in pieces of about one read. only an `Ok` says that what `sink`
    /// got is an RDB: some faults show at its end. the time that `sink` takes is no silence, and it may
    /// block where the task of the caller may
    pub async fn read(
        mut self,
        mut sink: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> Result<RdbEnd, TakeError> {
        let silence = self.silence;
        let header = line(&mut self.conn, silence).await.map_err(ended)?;
        let mark = header
            .strip_prefix(b"$EOF:")
            .and_then(|mark| mark.try_into().ok())
            .ok_or_else(|| TakeError::NoMark(describe(&header)))?;
        let mut cutter = Cutter::new(mark);
        let end = loop {
            if let Some(end) = cutter.cut(self.conn.unread(), &mut sink)? {
                break end;
            }
            self.conn.unread().reserve(CHUNK);
            more(&mut self.conn, silence).await.map_err(ended)?;
        };
        // the backend answers the end of this side with the end of its own, so a byte that is still to
        // come shows
        self.conn.stop_writing().await;
        match more(&mut self.conn, silence).await {
            Err(TakeError::Connection(Error::Closed)) => Ok(end),
            Err(error) => Err(error),
            Ok(()) => Err(TakeError::Behind),
        }
    }
}

/// the RDB between its header and the mark behind it
struct Cutter {
    mark: [u8; MARK_LEN],
    /// how far a search moves on when a window ends with this byte
    step: [u8; 256],
    len: u64,
    crc64: u64,
}

impl Cutter {
    fn new(mark: [u8; MARK_LEN]) -> Self {
        let mut step = [MARK_LEN as u8; 256];
        for (at, &byte) in mark[..MARK_LEN - 1].iter().enumerate() {
            step[usize::from(byte)] = (MARK_LEN - 1 - at) as u8;
        }
        Self {
            mark,
            step,
            len: 0,
            crc64: 0,
        }
    }

    /// takes what is surely RDB out of `unread`, and the rest too when the mark is there
    fn cut(
        &mut self,
        unread: &mut BytesMut,
        mut sink: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> Result<Option<RdbEnd>, TakeError> {
        let mark = self.find(unread);
        let rdb = &unread[..mark.unwrap_or(unread.len())];
        if self.len == 0 && rdb.len() >= rdb::START.len() && !rdb.starts_with(rdb::START) {
            return Err(TakeError::Start);
        }
        let Some(mark) = mark else {
            let sure = unread.len().saturating_sub(HELD);
            self.crc64 = rdb::crc64(self.crc64, &unread[..sure]);
            self.len += sure as u64;
            sink(&unread[..sure]).map_err(TakeError::Sink)?;
            unread.advance(sure);
            return Ok(None);
        };
        if unread.len() > mark + MARK_LEN {
            return Err(TakeError::Behind);
        }
        let len = self.len + mark as u64;
        let (body, sum) = rdb
            .split_last_chunk::<{ rdb::SUM_LEN }>()
            .filter(|_| len > (rdb::START.len() + rdb::SUM_LEN) as u64)
            .ok_or(TakeError::Short(len))?;
        if body.last() != Some(&rdb::END) {
            return Err(TakeError::NoEndCode);
        }
        let stored = u64::from_le_bytes(*sum);
        if stored == 0 {
            return Err(TakeError::NoChecksum);
        }
        let computed = rdb::crc64(self.crc64, body);
        if stored != computed {
            return Err(TakeError::Checksum { stored, computed });
        }
        sink(rdb).map_err(TakeError::Sink)?;
        Ok(Some(RdbEnd { len, crc64: stored }))
    }

    /// Horspool's search: the RDB is GBs, and a random mark lets it look at one byte in up to 40
    fn find(&self, bytes: &[u8]) -> Option<usize> {
        let mut at = 0;
        while let Some(window) = bytes.get(at..at + MARK_LEN) {
            if window == self.mark {
                return Some(at);
            }
            at += usize::from(self.step[usize::from(window[MARK_LEN - 1])]);
        }
        None
    }
}

/// waits for the next bytes on the connection of the snapshot, however many they are
async fn more(conn: &mut Conn, silence: Duration) -> Result<(), TakeError> {
    timeout(silence, conn.read_more())
        .await
        .map_err(|_| TakeError::Silence(silence))?
        .map_err(TakeError::Connection)
}

/// one command and its reply, on the connection of the snapshot
async fn call(conn: &mut Conn, args: &[&str], silence: Duration) -> Result<Bytes, TakeError> {
    conn.send(args).await.map_err(TakeError::Connection)?;
    loop {
        let reply = conn.take_frame(MAX_CONTROL_REPLY);
        if let Some(reply) = reply.map_err(TakeError::Connection)? {
            return Ok(reply);
        }
        more(conn, silence).await?;
    }
}

/// the next line that is not empty, without its end: while a backend waits to begin, it sends empty ones
async fn line(conn: &mut Conn, silence: Duration) -> Result<Bytes, TakeError> {
    loop {
        let unread = conn.unread();
        match unread.iter().take(MAX_LINE).position(|&b| b == b'\n') {
            Some(end) => {
                let line = unread.split_to(end + 1).freeze();
                let text = line.trim_ascii_end();
                if !text.is_empty() {
                    return Ok(line.slice_ref(text));
                }
            }
            None if unread.len() >= MAX_LINE => {
                return Err(TakeError::Connection(Error::Backend(format!(
                    "no end of the line {}",
                    describe(unread)
                ))));
            }
            None => more(conn, silence).await?,
        }
    }
}

/// of `+FULLRESYNC <replid> <offset>`
fn offset(line: &[u8]) -> Option<u64> {
    let (replid, offset) = std::str::from_utf8(line)
        .ok()?
        .strip_prefix("+FULLRESYNC ")?
        .split_once(' ')?;
    (replid.len() == 40).then(|| offset.parse().ok())?
}

fn ended(error: TakeError) -> TakeError {
    match error {
        TakeError::Connection(Error::Closed) => TakeError::Ended,
        error => error,
    }
}

async fn ask(
    applier: &mut Applier,
    sections: &[&str],
    deadline: Duration,
) -> Result<Bytes, TakeError> {
    applier
        .info(sections, deadline)
        .await
        .map_err(TakeError::Applier)?
        .ok_or(TakeError::ForkDeadline(deadline))
}

fn field<T: FromStr>(info: &[u8], name: &'static str) -> Result<T, TakeError> {
    info_field(info, name)
        .and_then(|value| value.parse().ok())
        .ok_or(TakeError::Info(name))
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
        task::JoinHandle,
        time::{Instant, sleep},
    };
    use valkeyraft_proto::{Entry, EntryId, EntryKind, Mode, Value};
    use valkeyraft_resp::parse_request;

    use super::*;
    use crate::ApplyItem;

    const MARK: &[u8; MARK_LEN] = b"0123456789abcdef0123456789abcdef01234567";
    /// a guard against a hang only
    const GUARD: Duration = Duration::from_secs(50);

    fn rdb(body: &[u8]) -> Vec<u8> {
        let mut rdb = [rdb::START, body, &[rdb::END]].concat();
        rdb.extend(rdb::crc64(0, &rdb).to_le_bytes());
        rdb
    }

    /// the parts of a stream as one read each, and the end of the stream behind them
    fn cut<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> Result<(RdbEnd, Vec<u8>), TakeError> {
        let mut cutter = Cutter::new(*MARK);
        let (mut unread, mut kept) = (BytesMut::new(), Vec::new());
        for part in parts {
            unread.extend_from_slice(part);
            let end = cutter.cut(&mut unread, |bytes| {
                kept.extend(bytes);
                Ok(())
            })?;
            if let Some(end) = end {
                return Ok((end, kept));
            }
            assert!(unread.len() <= HELD, "{} held back", unread.len());
        }
        Err(TakeError::Ended)
    }

    /// beginnings of the mark inside the RDB, one of them right in front of the end
    fn almost() -> Vec<u8> {
        rdb(&[&MARK[..39], b"x", &MARK[..20], &MARK[..39]].concat())
    }

    #[test]
    fn a_mark_in_two_reads_is_found_wherever_it_is_cut() {
        for rdb in [rdb(b""), rdb(&[7; 500]), almost()] {
            let stream = [&rdb[..], MARK].concat();
            let sum = u64::from_le_bytes(*rdb.last_chunk().unwrap());
            let whole = RdbEnd {
                len: rdb.len() as u64,
                crc64: sum,
            };
            // from one that comes alone behind the RDB to one whose last byte does
            for at in 0..=MARK_LEN {
                let (head, tail) = stream.split_at(rdb.len() + at);
                let (end, kept) = cut([head, tail]).unwrap();
                assert_eq!((end, &kept), (whole, &rdb), "cut at {at}");
            }
            for size in 1..=stream.len() {
                let (end, kept) = cut(stream.chunks(size)).unwrap();
                assert_eq!((end, &kept), (whole, &rdb), "reads of {size}");
            }
        }
    }

    #[test]
    fn a_changed_byte_and_a_missing_end_are_refused() {
        let good = almost();
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 1;
            let stream = [&bad[..], MARK].concat();
            for size in [1, stream.len()] {
                let error = cut(stream.chunks(size)).unwrap_err();
                let named = match at {
                    0..9 => matches!(error, TakeError::Start),
                    _ if at == good.len() - 9 => matches!(error, TakeError::NoEndCode),
                    _ => matches!(error, TakeError::Checksum { .. }),
                };
                assert!(named, "byte {at}: {error:?}");
            }
        }
        let stream = [&good[..], MARK].concat();
        for len in 0..stream.len() {
            let error = cut([&stream[..len]]).unwrap_err();
            assert!(matches!(error, TakeError::Ended), "{len}: {error:?}");
        }
        for short in [&good[..0], &good[..8], &good[..9], &good[..17]] {
            let error = cut([&[short, MARK].concat()[..]]).unwrap_err();
            assert!(matches!(error, TakeError::Short(_)), "{short:?}: {error:?}");
        }
    }

    #[test]
    fn a_zero_checksum_names_the_setting() {
        let mut rdb = rdb(b"data");
        let sum = rdb.len() - 8;
        rdb[sum..].fill(0);
        let error = cut([&[&rdb[..], MARK].concat()[..]]).unwrap_err();
        assert!(matches!(error, TakeError::NoChecksum), "{error:?}");
        assert!(error.to_string().contains("rdbchecksum"), "{error}");
    }

    #[test]
    fn the_fork_has_a_deadline_that_follows_the_dataset() {
        let deadlines = Deadlines::new(Duration::from_millis(250));
        let of = |last, gib: u64| deadlines.fork_of(last, gib << 30).as_millis();
        assert_eq!(of(0, 0), 1000);
        assert_eq!(of(249_000, 12), 1000);
        assert_eq!(of(300_000, 12), 1200);
        assert_eq!(of(300_000, 50), 4000);
        // numbers of the backend, whatever they are
        assert!(deadlines.fork_of(u64::MAX, u64::MAX) > GUARD);
    }

    fn counters(forks: u64, offset: u64) -> String {
        let info = format!(
            "run_id:abc\r\nused_memory:1000\r\nrdb_bgsave_in_progress:0\r\n\
             aof_rewrite_in_progress:0\r\nmodule_fork_in_progress:0\r\nconnected_slaves:0\r\n\
             total_forks:{forks}\r\nlatest_fork_usec:100\r\nmaster_repl_offset:{offset}\r\n"
        );
        format!("${}\r\n{info}\r\n", info.len())
    }

    /// the next request on a connection, None at its end
    async fn request(stream: &mut TcpStream, unread: &mut BytesMut) -> Option<String> {
        loop {
            if let Some((argv, used)) = parse_request(unread).unwrap() {
                unread.advance(used);
                return Some(String::from_utf8(argv.join(&b" "[..])).unwrap());
            }
            if !stream.read_buf(unread).await.is_ok_and(|n| n > 0) {
                return None;
            }
        }
    }

    /// a backend for one take
    struct Script {
        /// the answers to INFO: before the take, in the hold, and behind the line, the last one with a
        /// delay in its middle
        info: [String; 3],
        delay: Duration,
        /// the process behind the connection of the snapshot
        process: &'static str,
        /// tells that the first REPLCONF is there, and waits before it is answered
        held: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
        /// what PSYNC gets, each part with a pause behind it
        stream: Vec<Vec<u8>>,
        pause: Duration,
        /// the backend closes its side when the client has closed the other
        closes: bool,
    }

    fn good() -> Script {
        let line = format!("\n+FULLRESYNC {} 70\r\n", "f".repeat(40));
        let header = [b"$EOF:", &MARK[..], b"\r\n"].concat();
        Script {
            info: [counters(3, 5), counters(3, 70), counters(4, 70)],
            delay: Duration::ZERO,
            process: "abc",
            held: None,
            pause: Duration::from_millis(5),
            stream: vec![
                line.into_bytes(),
                header,
                [&rdb(b"data")[..], MARK].concat(),
            ],
            closes: true,
        }
    }

    /// an applier on that backend. the task ends when the connection of the snapshot is closed
    async fn play(script: Script) -> (Applier, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let applier = Applier::unchecked(listener.local_addr().unwrap().to_string()).await;
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut infos = script.info.into_iter().enumerate();
        tokio::spawn(async move {
            let mut unread = BytesMut::new();
            // the commands of an open transaction
            let mut queued = None;
            while let Some(request) = request(&mut stream, &mut unread).await {
                let reply = match request.split(' ').next().unwrap() {
                    "INFO" => match infos.next() {
                        Some((2, info)) => {
                            let (some, rest) = info.split_at(info.len() / 2);
                            stream.write_all(some.as_bytes()).await.unwrap();
                            sleep(script.delay).await;
                            rest.to_owned()
                        }
                        Some((_, info)) => info,
                        // for `goes_on`
                        None => "$10\r\nrun_id:end\r\n".into(),
                    },
                    "MULTI" => {
                        queued = Some(0);
                        "+OK\r\n".into()
                    }
                    "EXEC" => {
                        let done = queued.take().unwrap();
                        format!("*{done}\r\n{}", "+OK\r\n".repeat(done))
                    }
                    "SET" | "MSET" | "SELECT" => match &mut queued {
                        Some(queued) => {
                            *queued += 1;
                            "+QUEUED\r\n".into()
                        }
                        None => "+OK\r\n".into(),
                    },
                    _ => panic!("{request}"),
                };
                // an applier that got too much has closed it
                let _ = stream.write_all(reply.as_bytes()).await;
            }
        });
        let snapshot = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            let mut unread = BytesMut::new();
            let asked = request(&mut stream, &mut unread).await;
            assert_eq!(asked.unwrap(), "INFO server");
            let info = format!("run_id:{}\r\nvalkey_version:9.2.2\r\n", script.process);
            let info = format!("${}\r\n{info}\r\n", info.len());
            stream.write_all(info.as_bytes()).await.unwrap();
            let mut held = script.held;
            for option in ["capa eof", "version 9.2.2", "rdb-only 1"] {
                let asked = request(&mut stream, &mut unread).await;
                assert_eq!(asked.unwrap(), format!("REPLCONF {option}"));
                if let Some((there, answer)) = held.take() {
                    there.send(()).unwrap();
                    answer.await.unwrap();
                }
                stream.write_all(b"+OK\r\n").await.unwrap();
            }
            let Some(asked) = request(&mut stream, &mut unread).await else {
                return;
            };
            assert_eq!(asked, "PSYNC ? -1");
            for part in &script.stream {
                // the client may have closed it
                let _ = stream.write_all(part).await;
                sleep(script.pause).await;
            }
            assert_eq!(request(&mut stream, &mut unread).await, None);
            if !script.closes {
                std::future::pending().await
            }
        });
        (applier, snapshot)
    }

    /// a host that stands still for a moment is no silence. a test whose backend is late has a shorter one
    fn deadlines() -> Deadlines {
        let long = Duration::from_secs(20);
        Deadlines {
            line: long,
            fork: long,
            silence: long,
        }
    }

    async fn begin(applier: &mut Applier, deadlines: Deadlines) -> Result<Snapshot, TakeError> {
        let take = Take::prepare(applier, deadlines).await?;
        take.connect().await?.begin(applier).await
    }

    /// one entry, applied
    async fn batch(applier: &mut Applier) {
        let entry = Entry {
            id: EntryId {
                origin: 0,
                incarnation: 1,
                seq: 0,
            },
            ts_ms: 1,
            seed: 0,
            db: 0,
            kind: EntryKind::Cmd,
            mode: Mode::Quorum,
            keys: Vec::new(),
            cmds: vec![["SET", "k", "v"].map(Bytes::from).to_vec()],
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        };
        let value = Value::Entry(entry.into());
        let item = ApplyItem {
            slot: 0,
            value: &value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        };
        let applied = timeout(GUARD, applier.apply_batch(&[item])).await;
        applied.unwrap().unwrap();
        assert_eq!(applier.marker(), Some((0, 1)));
    }

    /// the connection of the applier answers what it is asked, and not what it was asked before
    async fn goes_on(applier: &mut Applier) {
        assert_eq!(applier.run_id().await.unwrap(), "end");
    }

    #[tokio::test]
    async fn a_take_gives_the_rdb_and_leaves_the_applier() {
        let (mut applier, closed) = play(good()).await;
        let snapshot = begin(&mut applier, deadlines()).await.unwrap();
        goes_on(&mut applier).await;
        let mut kept = Vec::<u8>::new();
        let end = snapshot.read(|bytes| {
            kept.extend(bytes);
            Ok(())
        });
        let end = timeout(GUARD, end).await.unwrap().unwrap();
        assert_eq!(kept, rdb(b"data"));
        assert_eq!(end.len, kept.len() as u64);
        timeout(GUARD, closed).await.unwrap().unwrap();
    }

    /// the hold is `begin` alone (C8, step 3)
    #[tokio::test]
    async fn a_batch_runs_while_the_backend_answers_no_option() {
        let (there, option) = oneshot::channel();
        let (answer, held) = oneshot::channel();
        let (mut applier, _) = play(Script {
            held: Some((there, held)),
            ..good()
        })
        .await;
        let take = Take::prepare(&mut applier, deadlines()).await.unwrap();
        let ready = tokio::spawn(take.connect());
        timeout(GUARD, option).await.unwrap().unwrap();
        batch(&mut applier).await;
        assert!(!ready.is_finished());
        answer.send(()).unwrap();
        let ready = timeout(GUARD, ready).await.unwrap().unwrap().unwrap();
        ready.begin(&mut applier).await.map(drop).unwrap();
    }

    /// two processes behind one address, each with the counters and the offset that the other should have
    #[tokio::test]
    async fn an_rdb_of_another_process_is_refused() {
        let (mut applier, closed) = play(Script {
            process: "def",
            ..good()
        })
        .await;
        let error = begin(&mut applier, deadlines()).await.map(drop);
        let Err(TakeError::OtherProcess {
            applier: own,
            snapshot,
        }) = error
        else {
            panic!("{error:?}");
        };
        assert_eq!([own, snapshot], ["abc", "def"]);
        timeout(GUARD, closed).await.unwrap().unwrap();
        batch(&mut applier).await;
    }

    /// 30 s without a byte are too long, and not 30 s for a header
    #[tokio::test]
    async fn a_header_in_parts_is_no_silence() {
        let [line, header, rdb] = <[_; 3]>::try_from(good().stream).unwrap();
        let parts = header.chunks(header.len().div_ceil(3)).map(<[u8]>::to_vec);
        let (mut applier, _) = play(Script {
            stream: [vec![line], parts.collect(), vec![rdb]].concat(),
            pause: Duration::from_millis(1200),
            ..good()
        })
        .await;
        let deadlines = Deadlines {
            silence: Duration::from_secs(3),
            ..deadlines()
        };
        let snapshot = begin(&mut applier, deadlines).await.unwrap();
        let end = timeout(GUARD, snapshot.read(|_| Ok(()))).await.unwrap();
        assert_eq!(end.unwrap().len, super::tests::rdb(b"data").len() as u64);
    }

    /// what follows an answer that is too long cannot be told apart, so the applier's connection ends
    #[tokio::test]
    async fn too_long_an_answer_ends_the_applier() {
        let long = format!("$1000000\r\n{}", "x".repeat(2 * MAX_CONTROL_REPLY));
        let (mut applier, closed) = play(Script {
            info: [counters(3, 5), counters(3, 70), long],
            ..good()
        })
        .await;
        let error = timeout(GUARD, begin(&mut applier, deadlines()))
            .await
            .unwrap();
        let error = error.map(drop).unwrap_err();
        assert!(
            matches!(error, TakeError::Applier(Error::Backend(_))),
            "{error:?}"
        );
        assert!(matches!(applier.run_id().await, Err(Error::Poisoned)));
        timeout(GUARD, closed).await.unwrap().unwrap();
    }

    /// the line leaves a backend before its fork: the time for the line is not the time for the fork
    #[tokio::test]
    async fn a_fork_may_take_longer_than_the_line() {
        let (mut applier, _) = play(Script {
            delay: Duration::from_millis(2500),
            ..good()
        })
        .await;
        let deadlines = Deadlines {
            line: Duration::from_secs(2),
            fork: GUARD,
            ..deadlines()
        };
        begin(&mut applier, deadlines).await.map(drop).unwrap();
        goes_on(&mut applier).await;
    }

    /// each cause has its own name, the connection of the snapshot is closed and the applier goes on
    #[tokio::test]
    async fn a_take_that_cannot_be_proved_is_given_up() {
        type Named = fn(&TakeError) -> bool;
        let busy = |field: &str| {
            let idle = format!("{field}:0");
            let info = counters(3, 5).replace(&idle, &format!("{field}:1"));
            assert_ne!(info, counters(3, 5));
            Script {
                info: [info, counters(3, 5), counters(4, 5)],
                ..good()
            }
        };
        let answers = |line: &str| Script {
            stream: vec![line.into()],
            ..good()
        };
        let after = |forks, offset| Script {
            info: [counters(3, 5), counters(3, 70), counters(forks, offset)],
            ..good()
        };
        let [dumps, ..] = busy("rdb_bgsave_in_progress").info;
        let cases: [(&str, Script, Named, usize); 17] = [
            (
                "a dump",
                busy("rdb_bgsave_in_progress"),
                |e| matches!(e, TakeError::ChildRuns),
                1,
            ),
            (
                "an AOF",
                busy("aof_rewrite_in_progress"),
                |e| matches!(e, TakeError::ChildRuns),
                1,
            ),
            (
                "a module",
                busy("module_fork_in_progress"),
                |e| matches!(e, TakeError::ChildRuns),
                1,
            ),
            (
                "a replica",
                busy("connected_slaves"),
                |e| matches!(e, TakeError::HasReplicas(1)),
                1,
            ),
            (
                "a dump since then",
                Script {
                    info: [counters(3, 5), dumps, counters(4, 5)],
                    ..good()
                },
                |e| matches!(e, TakeError::ChildRuns),
                2,
            ),
            (
                "empty lines",
                Script {
                    stream: vec![b"\n".to_vec(); 200],
                    ..good()
                },
                |e| matches!(e, TakeError::NoLine(_)),
                2,
            ),
            (
                "no line",
                answers("\n"),
                |e| matches!(e, TakeError::NoLine(_)),
                2,
            ),
            (
                "an error",
                answers("-NOMASTERLINK no\r\n"),
                |e| matches!(e, TakeError::NotFullResync(_)),
                2,
            ),
            (
                "a partial one",
                answers("+CONTINUE\r\n"),
                |e| matches!(e, TakeError::NotFullResync(_)),
                2,
            ),
            (
                "without a fork",
                answers("+FULLRESYNC ffffffffffffffffffffffffffffffffffffffff -1\r\n"),
                |e| matches!(e, TakeError::NotFullResync(_)),
                2,
            ),
            (
                "no end",
                answers(&"x".repeat(5000)),
                |e| matches!(e, TakeError::Connection(Error::Backend(_))),
                2,
            ),
            (
                "no fork",
                after(3, 70),
                |e| {
                    matches!(
                        e,
                        TakeError::ForkCount {
                            before: 3,
                            after: 3
                        }
                    )
                },
                3,
            ),
            (
                "two forks",
                after(5, 70),
                |e| {
                    matches!(
                        e,
                        TakeError::ForkCount {
                            before: 3,
                            after: 5
                        }
                    )
                },
                3,
            ),
            (
                "a restart",
                after(0, 70),
                |e| {
                    matches!(
                        e,
                        TakeError::ForkCount {
                            before: 3,
                            after: 0
                        }
                    )
                },
                3,
            ),
            (
                "a write",
                after(4, 84),
                |e| {
                    matches!(
                        e,
                        TakeError::Offset {
                            line: 70,
                            backend: 84
                        }
                    )
                },
                3,
            ),
            (
                "a slow fork",
                Script {
                    delay: Duration::from_millis(2500),
                    ..good()
                },
                |e| matches!(e, TakeError::ForkDeadline(_)),
                3,
            ),
            (
                "no counter",
                Script {
                    info: [counters(3, 5), counters(3, 5), "$1\r\n#\r\n".into()],
                    ..good()
                },
                |e| matches!(e, TakeError::Info("total_forks")),
                3,
            ),
        ];
        for (case, script, named, asked) in cases {
            let answers = script.info.len();
            let (mut applier, closed) = play(script).await;
            let started = Instant::now();
            let mut deadlines = deadlines();
            match case {
                "empty lines" | "no line" => deadlines.line = Duration::from_millis(500),
                "a slow fork" => deadlines.fork = Duration::from_secs(2),
                _ => {}
            }
            let error = begin(&mut applier, deadlines).await.map(drop).unwrap_err();
            assert!(named(&error), "{case}: {error:?}");
            assert!(started.elapsed() < Duration::from_secs(10), "{case}");
            if asked > 1 {
                timeout(GUARD, closed).await.expect(case).expect(case);
            }
            // the answers that this take did not ask for
            for _ in asked..answers {
                applier.info(&["stats"], GUARD).await.unwrap();
            }
            goes_on(&mut applier).await;
        }
    }

    /// what `Snapshot::read` makes of a stream behind the line
    async fn read(stream: Vec<Vec<u8>>, closes: bool, silence: Duration) -> TakeError {
        let line = good().stream.remove(0);
        let (mut applier, _) = play(Script {
            stream: [vec![line], stream].concat(),
            closes,
            ..good()
        })
        .await;
        let deadlines = Deadlines {
            silence,
            ..deadlines()
        };
        let snapshot = begin(&mut applier, deadlines).await.unwrap();
        let read = timeout(GUARD, snapshot.read(|_| Ok(()))).await;
        goes_on(&mut applier).await;
        read.unwrap().unwrap_err()
    }

    #[tokio::test]
    async fn a_stream_that_is_not_one_rdb_and_its_mark_is_refused() {
        let [_, header, rdb] = <[_; 3]>::try_from(good().stream).unwrap();
        let long = Duration::from_secs(20);
        for wrong in [
            &b"$22\r\n"[..],
            b"$EOF:short\r\n",
            b"-ERR no\r\n",
            b"$ENDOFF\r\n",
        ] {
            let error = read(vec![wrong.to_vec(), rdb.clone()], true, long).await;
            assert!(matches!(error, TakeError::NoMark(_)), "{error:?}");
        }
        // in one read with the mark, and later
        for behind in [
            vec![[&rdb[..], b"\n"].concat()],
            vec![rdb.clone(), b"*1\r\n$4\r\nPING\r\n".to_vec()],
        ] {
            let error = read([vec![header.clone()], behind].concat(), true, long).await;
            assert!(matches!(error, TakeError::Behind), "{error:?}");
        }
        let short = Duration::from_millis(200);
        for some in [vec![], vec![header.clone(), rdb[..20].to_vec()]] {
            let error = read(some, false, short).await;
            assert!(matches!(error, TakeError::Silence(_)), "{error:?}");
        }
    }

    #[tokio::test]
    async fn a_connection_that_ends_early_is_no_rdb() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let [_, header, rdb] = <[_; 3]>::try_from(good().stream).unwrap();
        let stream = [header, rdb].concat();
        for len in [0, 20, 47, 60, stream.len() - 1] {
            let conn = Conn::connect(&addr).await.unwrap();
            let (mut backend, _) = listener.accept().await.unwrap();
            backend.write_all(&stream[..len]).await.unwrap();
            drop(backend);
            let snapshot = Snapshot {
                conn,
                silence: GUARD,
            };
            let error = snapshot.read(|_| Ok(())).await.unwrap_err();
            assert!(matches!(error, TakeError::Ended), "{len}: {error:?}");
        }
    }

    #[tokio::test]
    async fn an_error_of_the_file_ends_the_read() {
        let (mut applier, closed) = play(good()).await;
        let snapshot = begin(&mut applier, deadlines()).await.unwrap();
        let full = |_: &[u8]| Err(io::ErrorKind::StorageFull.into());
        let error = snapshot.read(full).await.unwrap_err();
        assert!(matches!(error, TakeError::Sink(_)), "{error:?}");
        timeout(GUARD, closed).await.unwrap().unwrap();
    }
}
