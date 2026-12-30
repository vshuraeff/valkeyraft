//! minimal pipelining client over one connection, TCP or a unix socket.

use std::{
    io,
    os::fd::{AsFd, BorrowedFd},
    pin::Pin,
    task::{Context, Poll},
};

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpStream, UnixStream},
    time::{Instant, timeout_at},
};
use valkeyraft_resp::{FrameScan, Scan, encode, parse_bulk};

use crate::{Error, Result};

/// the longest reply to a question about the backend itself. the largest is INFO, of a few KiB
pub(crate) const MAX_CONTROL_REPLY: usize = 64 * 1024;

/// what stands before the path in the address of a unix socket
pub const UNIX_PREFIX: &str = "unix:";

/// one connection to the backend
pub(crate) enum Stream {
    Tcp(TcpStream),
    Unix(UnixStream),
}

/// detect a lost host without a deadline on the command running there
pub(crate) fn configure_tcp(stream: &TcpStream) -> io::Result<()> {
    use rustix::net::sockopt;
    stream.set_nodelay(true)?;
    sockopt::set_tcp_keepidle(stream, Duration::from_secs(10))?;
    sockopt::set_tcp_keepintvl(stream, Duration::from_secs(5))?;
    sockopt::set_tcp_keepcnt(stream, 3)?;
    sockopt::set_socket_keepalive(stream, true)?;
    Ok(())
}

impl Stream {
    /// `host:port`, or `unix:` and a path
    async fn connect(addr: &str) -> io::Result<Self> {
        if let Some(path) = addr.strip_prefix(UNIX_PREFIX) {
            return UnixStream::connect(path).await.map(Self::Unix);
        }
        let stream = TcpStream::connect(addr).await?;
        configure_tcp(&stream)?;
        Ok(Self::Tcp(stream))
    }
}

impl AsFd for Stream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Tcp(stream) => stream.as_fd(),
            Self::Unix(stream) => stream.as_fd(),
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Unix(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Unix(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::Unix(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Unix(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

pub(crate) struct Conn {
    stream: Stream,
    rbuf: BytesMut,
    /// how far the first frame in `rbuf` was looked at
    scan: FrameScan,
    /// replies that nobody waits for any more (`call_within`)
    late: usize,
    /// a control reply was cut off or is none, so what follows it cannot be told apart
    broken: bool,
    #[cfg(test)]
    pub(crate) writes: usize,
}

impl Conn {
    pub(crate) async fn connect(addr: &str) -> Result<Conn> {
        Ok(Conn {
            stream: Stream::connect(addr).await?,
            rbuf: BytesMut::with_capacity(16 * 1024),
            scan: FrameScan::default(),
            late: 0,
            broken: false,
            #[cfg(test)]
            writes: 0,
        })
    }

    /// the connection, for a reader with a buffer of its own; nothing may be waiting in this one
    pub(crate) fn into_stream(self) -> Stream {
        debug_assert!(self.rbuf.is_empty(), "unread replies");
        self.stream
    }

    /// what was received and not yet taken, for a reader of something else than replies
    pub(crate) fn unread(&mut self) -> &mut BytesMut {
        &mut self.rbuf
    }

    pub(crate) async fn write(&mut self, buf: &[u8]) -> Result<()> {
        self.aligned().await?;
        #[cfg(test)]
        {
            self.writes += 1;
        }
        Ok(self.stream.write_all(buf).await?)
    }

    /// Stop issuing commands on a connection with an unverified reply mode.
    pub(crate) async fn stop_writing(&mut self) {
        if let Err(error) = self.stream.shutdown().await {
            tracing::debug!(%error, "apply connection was already unusable");
        }
    }

    pub(crate) async fn read_frame(&mut self) -> Result<Bytes> {
        self.read_frame_within(usize::MAX).await
    }

    pub(crate) async fn read_frame_within(&mut self, available: usize) -> Result<Bytes> {
        loop {
            if let Some(frame) = self.take_frame(available)? {
                return Ok(frame);
            }
            self.read_more().await?;
        }
    }

    /// the first reply if all of it was received, an error if it does not end within so many bytes
    pub(crate) fn take_frame(&mut self, available: usize) -> Result<Option<Bytes>> {
        let seen = self.rbuf.len().min(available);
        if let Scan::Complete(n) = self.scan.scan(&self.rbuf[..seen])? {
            self.scan = FrameScan::default();
            return Ok(Some(self.rbuf.split_to(n).freeze()));
        }
        if self.rbuf.len() >= available {
            return Err(Error::Backend(format!(
                "a reply does not end within {available} bytes"
            )));
        }
        Ok(None)
    }

    /// a reply to a question about the backend itself. without one the connection is of no use
    pub(crate) async fn read_control(&mut self) -> Result<Bytes> {
        let reply = self.read_frame_within(MAX_CONTROL_REPLY).await;
        self.broken |= reply.is_err();
        reply
    }

    /// reads the replies that nobody waits for any more, so the next one is that of the next command
    async fn aligned(&mut self) -> Result<()> {
        if self.broken {
            return Err(Error::Closed);
        }
        while self.late > 0 {
            self.read_control().await?;
            self.late -= 1;
        }
        Ok(())
    }

    pub(crate) async fn read_more(&mut self) -> Result<()> {
        if self.stream.read_buf(&mut self.rbuf).await? == 0 {
            return Err(Error::Closed);
        }
        Ok(())
    }

    pub(crate) async fn send<A: AsRef<[u8]>>(&mut self, args: &[A]) -> Result<()> {
        let mut buf = BytesMut::new();
        encode::command(&mut buf, args);
        self.write(&buf).await
    }

    /// one command, one reply; an error reply becomes `Err`
    pub(crate) async fn call<A: AsRef<[u8]>>(&mut self, args: &[A]) -> Result<Bytes> {
        self.send(args).await?;
        let reply = self.read_frame().await?;
        check(&reply)?;
        Ok(reply)
    }

    /// `call`, or None when no reply came in time: the next write reads that reply first and drops it
    pub(crate) async fn call_within<A: AsRef<[u8]>>(
        &mut self,
        args: &[A],
        deadline: Duration,
    ) -> Result<Option<Bytes>> {
        let until = Instant::now() + deadline;
        let Ok(aligned) = timeout_at(until, self.aligned()).await else {
            return Ok(None);
        };
        aligned?;
        self.send(args).await?;
        let Ok(reply) = timeout_at(until, self.read_control()).await else {
            self.late += 1;
            return Ok(None);
        };
        let reply = reply?;
        check(&reply)?;
        Ok(Some(reply))
    }

    /// `call` of a question about the backend itself
    pub(crate) async fn ask<A: AsRef<[u8]>>(&mut self, args: &[A]) -> Result<Bytes> {
        self.send(args).await?;
        let reply = self.read_control().await?;
        check(&reply)?;
        Ok(reply)
    }

    /// the run id of the server process behind this connection (RESP2 only)
    pub(crate) async fn run_id(&mut self) -> Result<String> {
        run_id_of(&self.ask(&["INFO", "server"]).await?)
    }

    pub(crate) async fn expect(&mut self, args: &[&str], expected: &[u8]) -> Result<()> {
        let reply = self.ask(args).await?;
        if &reply[..] == expected {
            Ok(())
        } else {
            Err(Error::Backend(describe(&reply)))
        }
    }
}

pub(crate) fn info_field<'a>(info: &'a [u8], name: &str) -> Option<&'a str> {
    std::str::from_utf8(parse_bulk(info)?)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
}

pub(crate) fn run_id_of(info: &[u8]) -> Result<String> {
    info_field(info, "run_id")
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .ok_or_else(|| Error::Backend("INFO server without a run_id".into()))
}

/// the run id of the process at `addr` while it loads its dataset, else None. one command on one
/// connection, which a loading process answers: it does so only now and then, between two pieces
pub async fn loading_process(addr: &str) -> Result<Option<String>> {
    let mut conn = Conn::connect(addr).await?;
    let info = conn.ask(&["INFO", "persistence", "server"]).await;
    let info = info.map_err(demands_password)?;
    (info_field(&info, "loading") == Some("1"))
        .then(|| run_id_of(&info))
        .transpose()
}

/// the error of the first command on a connection. the node has no password for its backend, because one
/// there protects nothing: the applier creates users without a password on it
pub(crate) fn demands_password(error: Error) -> Error {
    match error {
        Error::Backend(reply) if reply.starts_with("-NOAUTH") => Error::Config(
            "the backend demands a password (requirepass, or its user default has one or is off), and \
             the node sends none. a password does not protect a backend: remove it and use a unix \
             socket with port 0"
                .into(),
        ),
        error => error,
    }
}

pub(crate) fn is_error(frame: &[u8]) -> bool {
    matches!(frame.first(), Some(b'-' | b'!'))
}

/// first word of an error reply (`WRONGTYPE`, `OOM`, ...); None for other frames
pub(crate) fn error_code(frame: &[u8]) -> Option<&[u8]> {
    let msg = match frame.first()? {
        b'-' => &frame[1..],
        b'!' => &frame[frame.iter().position(|&b| b == b'\n')? + 1..],
        _ => return None,
    };
    msg.split(|b| b.is_ascii_whitespace()).next()
}

/// short printable form of a frame for error messages
pub(crate) fn describe(frame: &[u8]) -> String {
    String::from_utf8_lossy(&frame[..frame.len().min(200)])
        .trim_end()
        .to_string()
}

pub(crate) fn check(frame: &[u8]) -> Result<()> {
    if error_code(frame) == Some(b"LOADING") {
        Err(Error::Loading)
    } else if is_error(frame) {
        Err(Error::Backend(describe(frame)))
    } else {
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn check_tcp(stream: &TcpStream) {
    use rustix::net::sockopt;
    assert!(stream.nodelay().unwrap());
    assert!(sockopt::socket_keepalive(stream).unwrap());
    assert_eq!(sockopt::tcp_keepidle(stream).unwrap().as_secs(), 10);
    assert_eq!(sockopt::tcp_keepintvl(stream).unwrap().as_secs(), 5);
    assert_eq!(sockopt::tcp_keepcnt(stream).unwrap(), 3);
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    const OK: &[u8] = b"+OK\r\n";

    /// reads the first `cut` bytes of a reply that is longer
    async fn cancelled(conn: &mut Conn, cut: usize, available: usize) {
        while conn.rbuf.len() < cut {
            let Stream::Tcp(stream) = &conn.stream else {
                panic!("a TCP address");
            };
            stream.readable().await.unwrap();
            // one poll: it takes what is there, and is dropped in the middle of the reply
            tokio::select! {
                biased;
                reply = conn.read_frame_within(available) => panic!("{reply:?} after {cut} bytes"),
                () = std::future::ready(()) => {}
            }
        }
    }

    #[tokio::test]
    async fn a_tcp_connection_probes_the_backend_and_does_not_delay_small_writes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let Stream::Tcp(stream) = Conn::connect(&addr).await.unwrap().into_stream() else {
            panic!("a TCP address");
        };
        check_tcp(&stream);
    }

    /// not the reply of valkey: it does not say what the operator has to change
    #[tokio::test]
    async fn a_backend_that_demands_a_password_is_a_wrong_configuration() {
        for reply in [
            &b"-NOAUTH Authentication required.\r\n"[..],
            b"-ERR other\r\n",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let backend = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                stream.write_all(reply).await.unwrap();
                stream
            });
            let asked = loading_process(&addr).await;
            let demands = matches!(&asked, Err(Error::Config(told)) if told.contains("a password"));
            assert_eq!(demands, reply.starts_with(b"-NOAUTH"), "{asked:?}");
            drop(backend.await.unwrap());
        }
    }

    /// a read within a number of bytes goes on where it was cancelled too, and never takes a reply that
    /// ends behind them, although it is there
    #[tokio::test]
    async fn a_bounded_read_ends_at_its_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let first = &b"*2\r\n$2\r\nab\r\n:1\r\n"[..];
        let within = first.len() + OK.len();
        for cut in 1..first.len() {
            let mut conn = Conn::connect(&addr).await.unwrap();
            let (mut backend, _) = listener.accept().await.unwrap();
            backend.write_all(&first[..cut]).await.unwrap();
            cancelled(&mut conn, cut, within).await;
            let rest = [&first[cut..], OK, OK].concat();
            backend.write_all(&rest).await.unwrap();
            assert_eq!(conn.read_frame_within(within).await.unwrap(), first);
            assert_eq!(conn.read_frame_within(OK.len()).await.unwrap(), OK);
            let missing = conn.read_frame_within(OK.len() - 1).await;
            assert!(matches!(missing, Err(Error::Backend(_))), "{missing:?}");
        }
    }

    /// a reply that is too long ends the connection: nobody can tell where the next one begins
    #[tokio::test]
    async fn a_control_reply_has_a_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // a guard against a hang only
        let guard = Duration::from_secs(50);
        for question in 0..4 {
            let mut conn = Conn::connect(&addr).await.unwrap();
            let (mut backend, _) = listener.accept().await.unwrap();
            let long = [&b"$1000000\r\n"[..], &[b'x'; MAX_CONTROL_REPLY]].concat();
            let (answer, held) = tokio::sync::oneshot::channel();
            let sent = tokio::spawn(async move {
                held.await.unwrap();
                // closed with unread bytes, it can be reset
                let _ = backend.write_all(&long).await;
                backend
            });
            let late = if question == 3 {
                conn.call_within(&["INFO"], Duration::ZERO).await
            } else {
                Ok(None)
            };
            assert!(matches!(late, Ok(None)), "{late:?}");
            answer.send(()).unwrap();
            let asked = async {
                match question {
                    0 => conn.expect(&["PING"], OK).await,
                    1 => conn.run_id().await.map(drop),
                    2 => conn.call_within(&["INFO"], guard).await.map(drop),
                    // the next command reads the reply that came too late
                    _ => conn.write(OK).await,
                }
            };
            let refused = tokio::time::timeout(guard, asked).await.unwrap();
            assert!(matches!(refused, Err(Error::Backend(_))), "{refused:?}");
            assert!(conn.unread().len() <= 2 * MAX_CONTROL_REPLY);
            let next = conn.write(OK).await;
            assert!(matches!(next, Err(Error::Closed)), "{next:?}");
            drop((conn, sent.await.unwrap()));
        }
    }

    /// replies that arrive in parts are cut where they end, and the next part of a reply is looked at
    /// from where the last one ended, also when the reader of that part was cancelled
    #[tokio::test]
    async fn a_reply_in_parts_is_read_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut conn = Conn::connect(&addr).await.unwrap();
        let (mut backend, _) = listener.accept().await.unwrap();
        let replies = [
            &b"*3\r\n$2\r\nab\r\n+c\r\n:1\r\n"[..],
            b"+OK\r\n",
            b"$-1\r\n",
        ];
        let wire = replies.concat();
        for cut in 1..wire.len() {
            backend.write_all(&wire[..cut]).await.unwrap();
            let (first, whole) = (replies[0], cut >= replies[0].len());
            if whole {
                assert_eq!(conn.read_frame().await.unwrap(), first, "{cut}");
            } else {
                cancelled(&mut conn, cut, usize::MAX).await;
                assert_ne!(conn.scan, FrameScan::default(), "its place is kept, {cut}");
            }
            backend.write_all(&wire[cut..]).await.unwrap();
            if !whole {
                assert_eq!(conn.read_frame().await.unwrap(), first, "{cut}");
            }
            for reply in &replies[1..] {
                assert_eq!(conn.read_frame().await.unwrap(), reply, "{cut}");
            }
        }
    }
}
