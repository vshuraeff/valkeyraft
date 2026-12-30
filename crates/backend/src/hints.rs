//! members of sets for the candidates of SPOP (docs/decisions.md section 4). each node checks them at
//! the entry's turn, but the log keeps them all, so they come from the backend process that the store
//! verified, from the database of the command, or not at all. whatever goes wrong leaves members out:
//! no failure reaches the caller, the store or the client.

use std::{
    hash::{BuildHasher, RandomState},
    sync::{Mutex, MutexGuard},
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
    time::timeout,
};
use valkeyraft_resp::{encode, frame_len, parse_bulk};

use crate::{
    Error, Result,
    conn::{Conn, Stream},
};

/// for one call, the wait for a connection included: as long as the node's other waits for a backend
/// that may not answer. an answer takes less than a millisecond. a backend that is busy for longer
/// holds up the entry too, so the wait costs the client almost nothing. a command that goes on
/// without candidates makes every node read the whole set, which holds up the next hints in turn
const LIMIT: Duration = Duration::from_secs(5);
/// the members that one draw needs, or it gives none. the longest argument of a client is 16 MiB, so a
/// draw of one member gives it
const NEEDED_BYTES: usize = 32 * 1024 * 1024;
/// the spares of one call: an entry has no more room for them
const SPARE_BYTES: usize = 1024 * 1024;
const READ: usize = 64 * 1024;
const CONNECTIONS: usize = 8;
const NAME: &str = "valkeyraft-hints";
const OK: &[u8] = b"+OK\r\n";

/// connections of their own that send SELECT and SRANDMEMBER and nothing else. the read pool is not
/// for this: its reads hold up the applier, and one that fails starts a recovery
pub struct Hints {
    addr: String,
    limit: Duration,
    source: Mutex<Source>,
    slots: Semaphore,
}

/// members to draw from one set at random: those that are needed, and spares
#[derive(Clone, Copy)]
pub struct Draw<'a> {
    pub key: &'a Bytes,
    pub needed: usize,
    pub spares: usize,
}

/// the answer to a draw
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Drawn {
    /// members in the answer: the whole set where it has fewer than were asked for
    pub answered: usize,
    /// distinct, in random order, first the needed ones: all of them, or no member at all where they are
    /// over the bound. a spare that is over its bound is left out
    pub members: Vec<Bytes>,
}

#[derive(Default)]
struct Source {
    /// the verified backend process, None while there is none
    run_id: Option<String>,
    /// changes with every `open` and `close`
    generation: u64,
    /// connections to that process
    idle: Vec<Stream>,
}

impl Hints {
    /// gives no members until `open`
    pub fn new(addr: &str) -> Self {
        Self {
            addr: addr.to_string(),
            limit: LIMIT,
            source: Mutex::default(),
            slots: Semaphore::new(CONNECTIONS),
        }
    }

    /// the store verified the backend process with this run id
    pub fn open(&self, run_id: &str) {
        self.change(Some(run_id.to_string()));
    }

    /// before a recovery of the backend: closes the connections. a read that is under way gives nothing
    pub fn close(&self) {
        self.change(None);
    }

    fn change(&self, run_id: Option<String>) {
        let mut source = self.source();
        source.run_id = run_id;
        source.generation += 1;
        source.idle.clear();
    }

    fn source(&self) -> MutexGuard<'_, Source> {
        self.source.lock().expect("source of hints")
    }

    /// draws from sets of database `db` in one round trip, and returns what `take` made of the answers. it
    /// gets each with its place among `draws`; some are missing when the read fails
    pub async fn draw<T: Default>(
        &self,
        db: u8,
        draws: &[Draw<'_>],
        mut take: impl FnMut(&mut T, usize, Drawn),
    ) -> T {
        let mut taken = T::default();
        let generation = self.source().generation;
        let mut take = |at, drawn| take(&mut taken, at, drawn);
        let read = timeout(self.limit, self.read(generation, db, draws, &mut take)).await;
        if !matches!(read, Ok(Ok(()))) {
            tracing::debug!("incomplete hint for SPOP");
        }
        if self.source().generation == generation {
            taken
        } else {
            T::default()
        }
    }

    /// a connection goes back only when every answer was read whole: one that is dropped in the
    /// middle, also by the time limit, cannot give its late answer to another read
    async fn read(
        &self,
        generation: u64,
        db: u8,
        draws: &[Draw<'_>],
        take: &mut impl FnMut(usize, Drawn),
    ) -> Result<()> {
        let Ok(_slot) = self.slots.acquire().await else {
            return Err(Error::Closed);
        };
        let (idle, verified) = {
            let mut source = self.source();
            (source.idle.pop(), source.run_id.clone())
        };
        let verified = verified.ok_or(Error::Closed)?;
        let mut stream = match idle {
            Some(stream) => stream,
            None => {
                let mut conn = Conn::connect(&self.addr).await?;
                if conn.run_id().await? != verified {
                    return Err(Error::Closed);
                }
                conn.call(&["CLIENT", "SETNAME", NAME]).await?;
                conn.into_stream()
            }
        };
        let mut buf = BytesMut::new();
        encode::command(&mut buf, &["SELECT", &db.to_string()]);
        for draw in draws {
            let count = (draw.needed + draw.spares).to_string();
            encode::command(&mut buf, &[b"SRANDMEMBER", &draw.key[..], count.as_bytes()]);
        }
        stream.write_all(&buf).await?;
        buf.clear();
        let mut answers = Answers {
            stream: &mut stream,
            buf,
            spare_bytes: SPARE_BYTES,
        };
        if answers.line().await? != OK {
            return Err(Error::Closed);
        }
        for (at, draw) in draws.iter().enumerate() {
            take(at, answers.drawn(draw).await?);
        }
        let mut source = self.source();
        if source.generation == generation {
            source.idle.push(stream);
        }
        Ok(())
    }
}

struct Answers<'a> {
    stream: &'a mut Stream,
    buf: BytesMut,
    /// what the spares of this call may still take
    spare_bytes: usize,
}

impl Answers<'_> {
    /// one array; an error reply has no members. what is over a bound is read too, but not kept, so it
    /// costs neither the needed members nor the answers behind it
    async fn drawn(&mut self, draw: &Draw<'_>) -> Result<Drawn> {
        let header = self.line().await?;
        let answered = header
            .strip_prefix(b"*")
            .and_then(|n| std::str::from_utf8(n).ok()?.trim_end().parse().ok())
            .unwrap_or(0);
        if answered > draw.needed + draw.spares {
            return Err(Error::Closed);
        }
        // the members come in the order of the table, so the places are drawn here
        let random = RandomState::new();
        let mut places: Vec<usize> = (0..answered).collect();
        places.sort_by_cached_key(|place| random.hash_one(place));
        let mut members = vec![None; answered];
        let (mut needed_bytes, mut spare_bytes) = (NEEDED_BYTES, self.spare_bytes);
        for place in places {
            let len = loop {
                if let Some(len) = frame_len(&self.buf)? {
                    break len;
                }
                self.more().await?;
            };
            let frame = self.buf.split_to(len);
            let member = parse_bulk(&frame).ok_or(Error::Closed)?;
            let left = if place < draw.needed {
                &mut needed_bytes
            } else {
                &mut spare_bytes
            };
            if let Some(rest) = left.checked_sub(member.len()) {
                *left = rest;
                // copied: the entry stays in memory, and a slice would keep the whole buffer with it
                members[place] = Some(Bytes::copy_from_slice(member));
            } else if place < draw.needed {
                (needed_bytes, spare_bytes) = (0, 0);
                members.fill(None);
            }
        }
        if members.iter().take(draw.needed).all(Option::is_some) {
            self.spare_bytes = spare_bytes;
        } else {
            members.clear();
        }
        Ok(Drawn {
            answered,
            members: members.into_iter().flatten().collect(),
        })
    }

    async fn line(&mut self) -> Result<BytesMut> {
        loop {
            if let Some(end) = self.buf.iter().position(|&b| b == b'\n') {
                return Ok(self.buf.split_to(end + 1));
            }
            self.more().await?;
        }
    }

    async fn more(&mut self) -> Result<()> {
        self.buf.reserve(READ);
        if self.stream.read_buf(&mut self.buf).await? == 0 {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
