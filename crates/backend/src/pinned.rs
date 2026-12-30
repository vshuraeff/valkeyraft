//! a pinned connection: one unflagged backend connection that a single client connection owns
//! while it is subscribed (decisions B4; client tracking, B5, can reuse it). frames are read in
//! arrival order, pushes and replies alike. after the commands of a request the connection sends
//! a PING with a private token, and the reply to it marks the end of what the request produced.
//!
//! its memory is the caller's to account for: it holds READ_BUFFER bytes, and a frame that does not
//! fit there gets a buffer of its own only when the caller gives it one (`Step::Full`, `grow`).

use std::hash::{BuildHasher, RandomState};

use bytes::{BufMut, Bytes, BytesMut};
use rustix::{
    io::Errno,
    net::{RecvFlags, recv},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use valkeyraft_resp::{FrameScan, Scan, encode, parse_int};

use crate::{
    Error, Result,
    conn::{Conn, Stream, describe},
};

/// what a pinned connection reads into for as long as it is open
pub const READ_BUFFER: usize = 16 * 1024;

pub struct Pinned {
    stream: Stream,
    /// READ_BUFFER bytes; what is before `start` was cut into frames. empty while `large` is used
    small: Vec<u8>,
    start: usize,
    /// the first frame not yet cut off, when `small` cannot hold it
    large: Option<Vec<u8>>,
    /// how far that frame was looked at
    scan: FrameScan,
    run_id: String,
    client_id: i64,
    guard: Option<fn(&[Bytes]) -> bool>,
    keys: RandomState,
    sent: u64,
    tracking_used: bool,
    /// part of a request may be missing on the wire
    cut_off: bool,
}

/// what reading a pinned connection comes to next
#[derive(Debug)]
pub enum Step {
    /// the next frame, in an allocation of its own and of its size
    Frame(Bytes),
    /// the next frame needs a buffer of at least `least` bytes, and `wanted` would save asking again:
    /// call `grow` with a size to read on
    Full { least: usize, wanted: usize },
}

/// the reply to one barrier PING, in either form valkey gives it: a bulk string, or the array
/// `pong <token>` of a RESP2 connection in the subscribed state
pub struct Barrier {
    bulk: Bytes,
    pong: Bytes,
}

impl Barrier {
    pub fn matches(&self, frame: &[u8]) -> bool {
        frame == self.bulk || frame == self.pong
    }
}

impl Pinned {
    /// opens an unflagged connection
    pub async fn connect(addr: &str) -> Result<Pinned> {
        Self::connect_with_protocol(addr, false).await
    }

    /// opens an unflagged connection, optionally switching to RESP3 before returning it
    pub async fn connect_with_protocol(addr: &str, resp3: bool) -> Result<Pinned> {
        let mut conn = Conn::connect(addr).await?;
        let run_id = conn.run_id().await?;
        let id = conn.call(&["CLIENT", "ID"]).await?;
        let client_id = parse_int(&id)
            .filter(|id| *id > 0)
            .ok_or_else(|| Error::Backend(describe(&id)))?;
        if resp3 {
            conn.call(&["HELLO", "3"]).await?;
        }
        Ok(Pinned {
            stream: conn.into_stream(),
            small: Vec::with_capacity(READ_BUFFER),
            start: 0,
            large: None,
            scan: FrameScan::default(),
            run_id,
            client_id,
            guard: None,
            keys: RandomState::new(),
            sent: 0,
            tracking_used: false,
            cut_off: false,
        })
    }

    /// makes a used connection a new one again, in RESP2, for the next client: nothing of its last
    /// one is left, and what that one still had to get is thrown away. an error when the connection is
    /// in no state for it, or the backend does not confirm it
    pub async fn reset(&mut self) -> Result<()> {
        if self.tracking_used {
            return Err(Error::Backend(
                "a tracking connection cannot be reused".into(),
            ));
        }
        if self.cut_off || self.large.is_some() {
            return Err(Error::Backend("cut off in the middle of a frame".into()));
        }
        let barrier = self.write(&[[Bytes::from_static(b"RESET")]]).await?;
        let mut confirmed = false;
        loop {
            match self.step().await? {
                // a connection that is still subscribed answers PING in the other form
                Step::Frame(frame) if barrier.matches(&frame) => {
                    if confirmed && frame == barrier.bulk {
                        return Ok(());
                    }
                    return Err(Error::Backend("the reset is not confirmed".into()));
                }
                // the last frame before the barrier is the reply to RESET
                Step::Frame(frame) => confirmed = &frame[..] == b"+RESET\r\n",
                Step::Full { .. } => {
                    return Err(Error::Backend("a large frame is on its way".into()));
                }
            }
        }
    }

    /// whether nothing has come on an idle connection, its end included. this asks the kernel, because
    /// the runtime can learn of an end later
    pub fn is_idle(&self) -> bool {
        let read = recv(&self.stream, &mut [0], RecvFlags::PEEK);
        self.start == self.small.len() && read == Err(Errno::WOULDBLOCK)
    }

    /// the run id of the server process this connection reached, for the caller to compare with the
    /// backend it verified
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// the backend's id of this connection, for tracking redirects and CLIENT KILL
    pub fn client_id(&self) -> i64 {
        self.client_id
    }

    /// `send` refuses a command that `allowed` does not accept, so the unflagged connection never
    /// runs a write (the caller passes its own check)
    pub fn with_guard(mut self, allowed: fn(&[Bytes]) -> bool) -> Self {
        self.guard = Some(allowed);
        self
    }

    /// reads on to the next frame in arrival order; cancel-safe
    pub async fn step(&mut self) -> Result<Step> {
        loop {
            let (unread, room) = match &self.large {
                Some(large) => (&large[..], large.capacity()),
                None => (&self.small[self.start..], READ_BUFFER),
            };
            let have = unread.len();
            let need = match self.scan.scan(unread)? {
                Scan::Complete(len) => return Ok(Step::Frame(self.cut(len))),
                Scan::Cut(need) => need,
            };
            if need > room {
                // the first estimate is exact for a message, whose payload is its last element. a
                // reply of many elements gets twice the room each time
                let doubled = self.large.as_ref().map_or(0, |_| 2 * room);
                return Ok(Step::Full {
                    least: need,
                    wanted: need.max(doubled),
                });
            }
            let read = match &mut self.large {
                // at most READ_BUFFER of what follows the frame: `small` takes it over
                Some(large) => {
                    let most = (need - have + READ_BUFFER).min(room - have);
                    self.stream.read_buf(&mut large.limit(most)).await?
                }
                None => {
                    self.small.drain(..self.start);
                    self.start = 0;
                    self.stream
                        .read_buf(&mut (&mut self.small).limit(room - have))
                        .await?
                }
            };
            if read == 0 {
                return Err(Error::Closed);
            }
        }
    }

    /// gives the next frame a buffer of the size that `Step::Full` asked for; the last one is freed
    /// once its bytes were copied
    pub fn grow(&mut self, capacity: usize) {
        let mut large = Vec::with_capacity(capacity);
        match self.large.take() {
            Some(smaller) => large.extend_from_slice(&smaller),
            None => {
                large.extend_from_slice(&self.small[self.start..]);
                self.small.clear();
                self.start = 0;
            }
        }
        self.large = Some(large);
    }

    /// takes the first `len` unread bytes
    fn cut(&mut self, len: usize) -> Bytes {
        self.scan = FrameScan::default();
        let Some(mut large) = self.large.take() else {
            let from = self.start;
            self.start += len;
            return Bytes::copy_from_slice(&self.small[from..self.start]);
        };
        self.small.extend_from_slice(&large[len..]);
        large.truncate(len);
        large.shrink_to_fit();
        large.into()
    }

    /// sends `cmds` and the barrier after them; every frame read before the barrier's reply came
    /// before the barrier on this connection
    pub async fn send<C: AsRef<[Bytes]>>(&mut self, cmds: &[C]) -> Result<Barrier> {
        if let Some(allowed) = self.guard
            && !cmds.iter().all(|cmd| allowed(cmd.as_ref()))
        {
            return Err(Error::NotAllowed);
        }
        // native RESET can leave key associations behind under this client ID
        self.tracking_used |= cmds.iter().any(|cmd| {
            matches!(
                cmd.as_ref(),
                [client, tracking, on, ..] if client.eq_ignore_ascii_case(b"CLIENT")
                    && tracking.eq_ignore_ascii_case(b"TRACKING") && on.eq_ignore_ascii_case(b"ON")
            )
        });
        self.write(cmds).await
    }

    async fn write<C: AsRef<[Bytes]>>(&mut self, cmds: &[C]) -> Result<Barrier> {
        self.sent += 1;
        let token = format!(
            "vr-pin-{:016x}{:016x}",
            self.keys.hash_one(self.sent),
            self.keys.hash_one(!self.sent)
        );
        let mut buf = BytesMut::new();
        for cmd in cmds {
            encode::command(&mut buf, cmd.as_ref());
        }
        encode::command(&mut buf, &[b"PING".as_slice(), token.as_bytes()]);
        self.cut_off = true;
        self.stream.write_all(&buf).await?;
        self.cut_off = false;
        let mut bulk = BytesMut::new();
        encode::bulk(&mut bulk, token.as_bytes());
        let mut pong = BytesMut::new();
        encode::array_header(&mut pong, 2);
        encode::bulk(&mut pong, b"pong");
        pong.extend_from_slice(&bulk);
        Ok(Barrier {
            bulk: bulk.freeze(),
            pong: pong.freeze(),
        })
    }
}

/// a RESP3 push frame (`>`): a message or a subscription confirmation, never a reply
pub fn is_push(frame: &[u8]) -> bool {
    frame.first() == Some(&b'>')
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    /// a pinned connection to a backend that sends `wire` after it is connected
    async fn pinned(wire: Vec<u8>) -> Pinned {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = [0; 1024];
            for reply in [&b"$10\r\nrun_id:1\r\n\r\n"[..], b":7\r\n"] {
                assert!(s.read(&mut buf).await.unwrap() > 0);
                s.write_all(reply).await.unwrap();
            }
            // the connection is open before the first frame comes
            s.read_exact(&mut buf[..1]).await.unwrap();
            s.write_all(&wire).await.unwrap();
            // stays until the test sends a byte or is over
            let _ = s.read_u8().await;
        });
        let mut conn = Pinned::connect(&addr).await.unwrap();
        conn.stream.write_all(b"x").await.unwrap();
        conn
    }

    fn message(payload: usize) -> Vec<u8> {
        let payload = "m".repeat(payload);
        format!(
            ">3\r\n$7\r\nmessage\r\n$1\r\nc\r\n${}\r\n{payload}\r\n",
            payload.len()
        )
        .into_bytes()
    }

    /// the frames of `wire` in order, with the buffer each of them asked for
    async fn frames(wire: Vec<u8>, count: usize) -> Vec<(Bytes, Vec<usize>)> {
        let mut conn = pinned(wire).await;
        let mut all = Vec::new();
        let mut asked = Vec::new();
        while all.len() < count {
            match conn.step().await.unwrap() {
                Step::Full { least, wanted } => {
                    assert!(least <= wanted);
                    asked.push(wanted);
                    conn.grow(wanted);
                }
                Step::Frame(frame) => all.push((frame, std::mem::take(&mut asked))),
            }
            assert_eq!(conn.small.capacity(), READ_BUFFER, "a fixed buffer");
        }
        all
    }

    /// a message larger than the fixed buffer asks for exactly its own size, once, and
    /// the next one is read into the fixed buffer again
    #[tokio::test]
    async fn a_large_message_asks_for_its_own_size() {
        let sizes = [
            10,
            READ_BUFFER - 1,
            20_000,
            3,
            1 << 20,
            0,
            40_000,
            40_000,
            7,
        ];
        let wire: Vec<Vec<u8>> = sizes.map(message).into();
        let read = frames(wire.concat(), wire.len()).await;
        for ((frame, asked), sent) in read.into_iter().zip(&wire) {
            assert!(frame[..] == sent[..], "{} bytes", sent.len());
            let memory = frame
                .try_into_mut()
                .expect("shared with nothing")
                .capacity();
            assert_eq!(memory, sent.len(), "a frame keeps no other memory");
            let want: &[usize] = if sent.len() > READ_BUFFER {
                &[sent.len()]
            } else {
                &[]
            };
            assert_eq!(asked, want, "{} bytes", sent.len());
        }
    }

    /// a reply of many elements does not tell its size: the buffer doubles, and what was read behind
    /// the reply is not lost
    #[tokio::test]
    async fn a_reply_of_many_elements_grows_by_doubling() {
        let reply = [b"*50000\r\n".to_vec(), b"$3\r\nabc\r\n".repeat(50_000)].concat();
        let wire = [reply.clone(), message(5), message(9_000), message(17_000)];
        let read = frames(wire.concat(), wire.len()).await;
        let asked = &read[0].1;
        assert!(asked.len() < 8, "{asked:?}");
        assert!(asked.last().unwrap() < &(2 * reply.len()), "{asked:?}");
        for ((frame, _), sent) in read.into_iter().zip(&wire) {
            assert!(frame[..] == sent[..], "{} bytes", sent.len());
            let memory = frame
                .try_into_mut()
                .expect("shared with nothing")
                .capacity();
            assert_eq!(memory, sent.len(), "a frame keeps no other memory");
        }
    }

    /// decisions B4: a connection is as new only when the backend says that it ran the RESET and answers
    /// the PING behind it as on a connection without subscriptions
    #[tokio::test]
    async fn a_reset_has_to_be_confirmed() {
        let pong = "*2\r\n$4\r\npong\r\n";
        for (before, form, done) in [
            ("+RESET\r\n", "", true),
            ("+OK\r\n:1\r\n+RESET\r\n", "", true),
            ("+RESET\r\n", pong, false),
            ("+OK\r\n", "", false),
            ("+RESET\r\n:1\r\n", "", false),
            (
                "-ERR can only reset normal client connections\r\n",
                "",
                false,
            ),
            ("", "", false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            tokio::spawn(async move {
                let (mut s, _) = listener.accept().await.unwrap();
                let mut buf = [0; 1024];
                for reply in ["$10\r\nrun_id:1\r\n\r\n", ":7\r\n"] {
                    assert!(s.read(&mut buf).await.unwrap() > 0);
                    s.write_all(reply.as_bytes()).await.unwrap();
                }
                let n = s.read(&mut buf).await.unwrap();
                let request = std::str::from_utf8(&buf[..n]).unwrap();
                assert!(request.starts_with("*1\r\n$5\r\nRESET\r\n"), "{request}");
                let token = &request[request.find("vr-pin-").unwrap()..];
                let reply = format!("{before}{form}${}\r\n{token}", token.len() - 2);
                s.write_all(reply.as_bytes()).await.unwrap();
                let _ = s.read_u8().await;
            });
            let mut conn = Pinned::connect(&addr).await.unwrap();
            assert_eq!(conn.reset().await.is_ok(), done, "{before:?} {form:?}");
        }
    }

    #[tokio::test]
    async fn a_backend_that_closes_is_an_error() {
        let mut conn = pinned(b">3\r\n$7\r\nmess".to_vec()).await;
        conn.stream.write_all(b"x").await.unwrap();
        assert!(matches!(
            conn.step().await,
            Err(Error::Closed | Error::Io(_))
        ));
    }
}
