//! loads an RDB into the own backend, as its replication primary (docs/decisions.md C10, steps 2 to 8).
//!
//! anybody who reaches the listener can connect to it. a connection gets no byte of the RDB, and no answer
//! but +PONG, before it has sent the token, which only the backend was told. a load counts as one when four
//! things agree: the source is the RDB that the caller described, the backend has acknowledged it, the
//! backend behind the applier's connection names the replication id of this feed as its last one, and it
//! holds the marker that the caller expects. the mark that ends the stream goes out only after the first
//! of them, and without the mark valkey drops what it has loaded.

use std::{
    collections::VecDeque,
    convert::Infallible,
    fs::File,
    future::pending,
    hint::black_box,
    io::{self, Read},
    time::Duration,
};

use bytes::{Buf, Bytes, BytesMut};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{AbortHandle, JoinSet},
    time::{Instant, interval_at, sleep, timeout},
};
use valkeyraft_proto::Slot;
use valkeyraft_resp::{RequestParser, parse_bulk};

use crate::{
    Applier, Contents, Error, RdbEnd,
    applier::{Clear, clear, contents, leave_primary, marker_keys, verified_marker},
    conn::{Conn, configure_tcp, describe, info_field},
    rdb,
};

/// from `REPLICAOF` to the `PSYNC` of the backend. linux repeats a lost SYN after 1, 3 and 7 s
const CONNECT: Duration = Duration::from_secs(10);
/// how long the socket may take no byte of the RDB
const STALL: Duration = Duration::from_secs(60);
/// without a `PING` the backend drops a primary after `repl-timeout`, and loads again
const PING: Duration = Duration::from_millis(500);

/// connections that wait for their sign-in at one time
const WAITING: usize = 8;
/// the longest command of a connection. those of valkey 9.2.2 have less than 200 bytes
const MAX_COMMAND: usize = 1024;
/// a piece of the RDB, a few reads of the backend
const CHUNK: usize = 256 * 1024;
/// a pause before the same question again, and after an accept that failed
const PAUSE: Duration = Duration::from_millis(20);

const OK: &[u8] = b"+OK\r\n";
const PING_COMMAND: &[u8] = b"*1\r\n$4\r\nPING\r\n";

/// the time limits of a load. the load itself has none
#[derive(Clone, Copy, Debug)]
pub struct LoadDeadlines {
    pub connect: Duration,
    pub stall: Duration,
    pub ping: Duration,
}

impl Default for LoadDeadlines {
    /// those of the contract
    fn default() -> Self {
        Self {
            connect: CONNECT,
            stall: STALL,
            ping: PING,
        }
    }
}

/// what the backend has to hold after the load
#[derive(Clone, Copy, Debug)]
pub enum Expected {
    /// the marker of the file, or that it has none
    Marker(Option<(Slot, u64)>),
    /// nothing: the RDB is that of an empty backend
    Empty,
    /// salvage takes the verified marker from the dump itself
    Verified,
}

/// a complete load
#[derive(Clone, Copy, Debug)]
pub struct Loaded {
    /// of the RDB
    pub bytes: u64,
    pub took: Duration,
}

/// why the RDB of the caller did not go out as a whole
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error("cannot read it: {0}")]
    Read(io::Error),
    #[error("it ends before its {0} bytes")]
    Short(u64),
    #[error("it has more than its {0} bytes")]
    Long(u64),
    #[error(
        "its checksum is {stored:016x}, its bytes give {computed:016x}, expected {expected:016x}"
    )]
    Checksum {
        expected: u64,
        stored: u64,
        computed: u64,
    },
}

/// why there is no load. but for `Applier` the backend is a primary again, without the password of the
/// load, and the applier goes on
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error(
        "the backend did not come to the feed within {within:?}: it dials {advertise} port {port} \
         (feed_advertise), the node listens on {listen} (feed_listen)"
    )]
    NotConnected {
        listen: String,
        advertise: String,
        port: u16,
        within: Duration,
    },
    #[error("the backend took no byte of the RDB for {0:?}")]
    Stalled(Duration),
    #[error("the RDB is not the one to load: {0}")]
    Source(SourceError),
    #[error("the backend dropped the load, its log says why")]
    Dropped,
    /// the backend was cleared
    #[error("the backend holds the marker {found:?} after the load, expected {expected:?}")]
    Marker {
        expected: Option<(Slot, u64)>,
        /// the marker and its verifier
        found: [String; 2],
    },
    /// nothing was cleared
    #[error("the backend is not empty after the load of an empty dataset: {0}")]
    NotEmpty(Contents),
    /// the state of the backend is not known, and the applier is poisoned
    #[error("the applier's connection failed in a load: {0}")]
    Applier(Error),
}

impl From<Error> for LoadError {
    fn from(error: Error) -> Self {
        Self::Applier(error)
    }
}

/// the listener for one load. it is closed when the load ends, in whatever way
pub struct Feed {
    listener: TcpListener,
    listen: String,
    advertise: String,
    port: u16,
    /// what the backend signs in with. a secret: no error, no log line and no `Debug` shows it
    token: String,
    /// the replication id of this feed, never one that a backend has sent
    replid: String,
    /// the text that ends the RDB
    mark: String,
    pub deadlines: LoadDeadlines,
}

impl Feed {
    /// step 2: listens on `listen`; the backend will dial the host `advertise` with the port of the listener
    pub async fn bind(listen: &str, advertise: &str) -> io::Result<Feed> {
        let named = |e: io::Error| io::Error::new(e.kind(), format!("feed_listen {listen}: {e}"));
        let listener = TcpListener::bind(listen).await.map_err(named)?;
        Ok(Feed {
            port: listener.local_addr()?.port(),
            listener,
            listen: listen.to_owned(),
            advertise: advertise.to_owned(),
            token: random_hex(32)?,
            replid: random_hex(20)?,
            mark: random_hex(20)?,
            deadlines: LoadDeadlines::default(),
        })
    }

    /// steps 3 to 8, into a backend that is empty or cleared, a primary, and named by the record with
    /// `rebuild` (C9). `rdb` is judged by its `end` while it goes out; the caller has checked the whole file
    /// before it cleared the backend. given up half way, it leaves the applier poisoned
    pub async fn load(
        self,
        applier: &mut Applier,
        rdb: impl AsyncRead + Unpin,
        end: RdbEnd,
        expected: Expected,
    ) -> Result<Loaded, LoadError> {
        let started = Instant::now();
        let conn = applier.lend()?;
        let fed = self.feed(conn, rdb, end).await;
        // step 7 ends here: from now on nobody answers a connection to the port
        drop(self.listener);
        let took = started.elapsed();
        let outcome = match fed {
            Ok(()) => prove(conn, &self.replid, expected).await,
            Err(error) => Err(error),
        };
        if !matches!(&outcome, Err(LoadError::Applier(_))) {
            applier.settle(outcome.as_ref().ok().copied().flatten());
        }
        outcome.map(|_| Loaded {
            bytes: end.len,
            took,
        })
    }

    /// steps 3 to 7. in whatever way the first of them end, the backend is out of the replica role when this
    /// returns, unless the applier's connection failed
    async fn feed(
        &self,
        conn: &mut Conn,
        rdb: impl AsyncRead + Unpin,
        end: RdbEnd,
    ) -> Result<(), LoadError> {
        // an error drops the socket of the backend here: only the end of the feed stops a load, and until
        // then `NO ONE` gets -LOADING
        let (mut peer, failed) = match self.serve(conn, rdb, end).await {
            Ok(peer) => (Some(peer), None),
            Err(error) => (None, Some(error)),
        };
        let release = async {
            loop {
                match leave_primary(conn).await {
                    Err(Error::Loading) => sleep(PAUSE).await,
                    released => return released,
                }
            }
        };
        let stay = async {
            match &mut peer {
                Some(peer) => peer.keep_up(self.deadlines.ping).await,
                None => pending().await,
            }
        };
        // the port is kept until the backend no longer dials it: whoever took it over would get the token
        let released = tokio::select! {
            released = release => released,
            never = self.refuse() => match never {},
            never = stay => match never {},
        };
        match (released, failed) {
            (Ok(()), None) => Ok(()),
            (Ok(()), Some(error)) => Err(error),
            (Err(error), failed) => {
                if let Some(first) = failed {
                    tracing::warn!(%first, "a load failed, and the backend was not released");
                }
                Err(error.into())
            }
        }
    }

    /// steps 3 to 6, up to the first acknowledgement of the backend
    async fn serve(
        &self,
        conn: &mut Conn,
        rdb: impl AsyncRead + Unpin,
        end: RdbEnd,
    ) -> Result<Peer, LoadError> {
        let password = ["CONFIG", "SET", "primaryauth", &self.token];
        conn.expect(&password, OK)
            .await
            .map_err(|error| match error {
                // some errors of valkey repeat the arguments
                Error::Backend(_) => Error::Backend("CONFIG SET primaryauth was refused".into()),
                error => error,
            })?;
        let follow = ["REPLICAOF", &self.advertise, &self.port.to_string()];
        conn.expect(&follow, OK).await?;

        let within = self.deadlines.connect;
        let signed = timeout(within, self.sign_in()).await;
        let mut peer = signed.map_err(|_| LoadError::NotConnected {
            listen: self.listen.clone(),
            advertise: self.advertise.clone(),
            port: self.port,
            within,
        })?;
        let served = async {
            self.stream(&mut peer, rdb, end).await?;
            peer.acknowledged(self.deadlines.ping).await
        };
        tokio::select! {
            served = served => served?,
            never = self.refuse() => match never {},
        }
        Ok(peer)
    }

    /// step 4: the connection that has sent the token and asks for the RDB
    async fn sign_in(&self) -> Peer {
        // the oldest one first. dropped, it closes them all
        let mut waiting = VecDeque::<AbortHandle>::new();
        let mut greeted = JoinSet::new();
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        sleep(PAUSE).await;
                        continue;
                    };
                    if configure_tcp(&stream).is_err() {
                        continue;
                    }
                    // the oldest one gives way: the backend needs a moment only, and one that says
                    // nothing holds up nobody
                    if waiting.len() == WAITING
                        && let Some(oldest) = waiting.pop_front()
                    {
                        oldest.abort();
                    }
                    waiting.push_back(greeted.spawn(greet(Peer::new(stream), self.token.clone())));
                }
                Some(done) = greeted.join_next_with_id() => {
                    let id = match &done {
                        Ok((id, _)) => *id,
                        Err(error) => error.id(),
                    };
                    waiting.retain(|task| task.id() != id);
                    let Ok((_, Some(mut peer))) = done else { continue };
                    // only the backend knows the token, so it needs no rival
                    greeted.abort_all();
                    let asks = tokio::select! {
                        asks = peer.asks_for_the_rdb() => asks,
                        never = self.refuse() => match never {},
                    };
                    if asks {
                        return peer;
                    }
                }
            }
        }
    }

    /// step 5: the RDB and its mark, and nothing behind them, because the backend would lose it
    async fn stream(
        &self,
        peer: &mut Peer,
        mut rdb: impl AsyncRead + Unpin,
        end: RdbEnd,
    ) -> Result<(), LoadError> {
        let stall = self.deadlines.stall;
        let header = format!("+FULLRESYNC {} 0\r\n$EOF:{}\r\n", self.replid, self.mark);
        peer.send(header.as_bytes(), stall).await?;

        let failed = |error: io::Error| {
            LoadError::Source(match error.kind() {
                io::ErrorKind::UnexpectedEof => SourceError::Short(end.len),
                _ => SourceError::Read(error),
            })
        };
        // the last piece has the checksum as a whole
        let mut piece = vec![0; CHUNK + rdb::SUM_LEN];
        let (mut left, mut crc64) = (end.len, 0);
        while left > piece.len() as u64 {
            rdb.read_exact(&mut piece[..CHUNK]).await.map_err(failed)?;
            crc64 = rdb::crc64(crc64, &piece[..CHUNK]);
            peer.send(&piece[..CHUNK], stall).await?;
            left -= CHUNK as u64;
        }
        // none of it goes out before the whole RDB is judged
        let last = &mut piece[..left as usize];
        rdb.read_exact(last).await.map_err(failed)?;
        if rdb.read(&mut [0]).await.map_err(failed)? != 0 {
            return Err(LoadError::Source(SourceError::Long(end.len)));
        }
        let (body, sum) = last
            .split_last_chunk()
            .ok_or(LoadError::Source(SourceError::Short(end.len)))?;
        let (stored, computed) = (u64::from_le_bytes(*sum), rdb::crc64(crc64, body));
        if [stored, computed] != [end.crc64; 2] {
            return Err(LoadError::Source(SourceError::Checksum {
                expected: end.crc64,
                stored,
                computed,
            }));
        }
        peer.send(last, stall).await?;
        peer.send(self.mark.as_bytes(), stall).await
    }

    /// closes each connection at once
    async fn refuse(&self) -> Infallible {
        loop {
            if self.listener.accept().await.is_err() {
                sleep(PAUSE).await;
            }
        }
    }
}

/// step 8, and before it the proof that the process behind this connection took the RDB of the feed with
/// this replication id
async fn prove(
    conn: &mut Conn,
    replid: &str,
    expected: Expected,
) -> Result<Option<(Slot, u64)>, LoadError> {
    let info = conn.ask(&["INFO", "replication"]).await?;
    // the id of the primary that a replica had becomes its second one
    if info_field(&info, "role") != Some("master")
        || info_field(&info, "master_replid2") != Some(replid)
    {
        return Err(LoadError::Dropped);
    }
    let expected = match expected {
        Expected::Marker(marker) => marker,
        Expected::Empty => {
            let found = contents(conn).await?;
            return match found.is_empty() {
                true => Ok(None),
                false => Err(LoadError::NotEmpty(found)),
            };
        }
        Expected::Verified => {
            return verified_marker(conn).await?.map(Some).ok_or_else(|| {
                Error::NeedsRebuild("salvage requires a verified marker in the RDB".into()).into()
            });
        }
    };
    let found = marker_keys(conn).await?;
    let text = expected.map(|(slot, t_eff)| format!("{slot} {t_eff}"));
    let is_expected = |reply: &Bytes| match &text {
        Some(text) => parse_bulk(reply) == Some(text.as_bytes()),
        None => &reply[..] == b"$-1\r\n",
    };
    if found.iter().all(is_expected) {
        return Ok(expected);
    }
    clear(conn, Clear::All).await?;
    Err(LoadError::Marker {
        expected,
        found: found.map(|reply| describe(parse_bulk(&reply).unwrap_or(&reply))),
    })
}

/// a connection to the feed
struct Peer {
    stream: TcpStream,
    unread: BytesMut,
    parser: RequestParser,
    /// it has sent the token
    signed: bool,
    /// what the socket has not taken of the last `PING`
    ping: &'static [u8],
}

impl Peer {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            unread: BytesMut::with_capacity(MAX_COMMAND),
            parser: RequestParser::default(),
            signed: false,
            ping: b"",
        }
    }

    /// the next command, None when the connection is of no use any more. cancelled, it loses nothing
    async fn command(&mut self) -> Option<Vec<Bytes>> {
        loop {
            let mut rest = &self.unread[..];
            let parsed = self.parser.parse(&mut rest, self.signed).ok()?;
            let used = self.unread.len() - rest.len();
            self.unread.advance(used);
            match parsed {
                Some((_, len)) if len > MAX_COMMAND => return None,
                // while it loads, the backend sends empty lines
                Some((argv, _)) if argv.is_empty() => continue,
                Some((argv, _)) => return Some(argv),
                None if self.parser.taken() + self.unread.len() > MAX_COMMAND => return None,
                None => {}
            }
            self.unread.reserve(MAX_COMMAND);
            if self.stream.read_buf(&mut self.unread).await.ok()? == 0 {
                return None;
            }
        }
    }

    /// a short answer, into a socket that has room for it
    async fn answer(&mut self, reply: &[u8]) -> Option<()> {
        self.stream.write_all(reply).await.ok()
    }

    /// of a connection that has signed in: answers each `REPLCONF`, up to the `PSYNC`
    async fn asks_for_the_rdb(&mut self) -> bool {
        while let Some(command) = self.command().await {
            if !command[0].eq_ignore_ascii_case(b"REPLCONF") {
                return command[0].eq_ignore_ascii_case(b"PSYNC");
            }
            if self.answer(OK).await.is_none() {
                return false;
            }
        }
        false
    }

    async fn send(&mut self, mut bytes: &[u8], stall: Duration) -> Result<(), LoadError> {
        while !bytes.is_empty() {
            let sent = timeout(stall, self.stream.write(bytes)).await;
            let sent = sent.map_err(|_| LoadError::Stalled(stall))?;
            bytes.advance(sent.map_err(|_| LoadError::Dropped)?);
        }
        Ok(())
    }

    /// step 6: the first `REPLCONF ACK`, which valkey sends when the load is over
    async fn acknowledged(&mut self, every: Duration) -> Result<(), LoadError> {
        let mut pings = interval_at(Instant::now() + every, every);
        loop {
            tokio::select! {
                command = self.command() => match command.as_deref() {
                    None => return Err(LoadError::Dropped),
                    Some([name, option, ..])
                        if name.eq_ignore_ascii_case(b"REPLCONF")
                            && option.eq_ignore_ascii_case(b"ACK") => return Ok(()),
                    Some(_) => {}
                },
                _ = pings.tick() => self.ping(),
            }
        }
    }

    /// between the end of the load and `NO ONE`
    async fn keep_up(&mut self, every: Duration) -> Infallible {
        let mut pings = interval_at(Instant::now() + every, every);
        loop {
            pings.tick().await;
            self.ping();
        }
    }

    /// a backend that still loads can leave the socket full, which is no fault. the end of a connection
    /// shows where it is read
    fn ping(&mut self) {
        if self.ping.is_empty() {
            self.ping = PING_COMMAND;
        }
        if let Ok(sent) = self.stream.try_write(self.ping) {
            self.ping = &self.ping[sent..];
        }
    }
}

/// a `PING`, which valkey sends before anything else, and the token. a connection with something else is
/// closed without a word
async fn greet(mut peer: Peer, token: String) -> Option<Peer> {
    let mut command = peer.command().await?;
    if let [ping] = &command[..]
        && ping.eq_ignore_ascii_case(b"PING")
    {
        peer.answer(b"+PONG\r\n").await?;
        command = peer.command().await?;
    }
    let [auth, given] = &command[..] else {
        return None;
    };
    if !auth.eq_ignore_ascii_case(b"AUTH") || !same(given, token.as_bytes()) {
        return None;
    }
    peer.signed = true;
    peer.answer(OK).await?;
    Some(peer)
}

/// in a time that does not tell where the two differ
fn same(given: &[u8], token: &[u8]) -> bool {
    let differing = |all, (a, b): (&u8, &u8)| black_box(all | (a ^ b));
    given.len() == token.len() && given.iter().zip(token).fold(0, differing) == 0
}

/// that many random bytes of the system, in hex
fn random_hex(bytes: usize) -> io::Result<String> {
    let mut random = vec![0; bytes];
    File::open("/dev/urandom")?.read_exact(&mut random)?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(test)]
mod tests;
