//! the hello of a peer connection: its types, bytes and compatibility checks.
//!
//! a frame is the magic, the length of the rest as a big-endian u16, and the postcard of `Wire`. the
//! heads never change after the first release. everything else is a field with a number, so an old
//! build skips what it does not know and a new one names what is missing.

use std::io;

use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use valkeyraft_core::config::First;
use valkeyraft_core::peers::{Refusal, Why};
use valkeyraft_proto::{Kind, Lineage, NodeId};

use crate::transport::{MAGIC, check_magic, invalid};

/// the channel that carries the messages of the core
pub const LINK: &str = "link";
pub(crate) const CHECK: &str = "check";
/// a base file (docs/decisions.md C11)
pub(crate) const TRANSFER: &str = "transfer";
const MAX_BUILD_LEN: usize = 64;

/// the number of a field is its place here, from 1 on. a new one comes at the end, with a default
/// for a peer that does not send it
const FIELDS: [&str; 24] = [
    "epoch",
    "digest",
    "state",
    "role",
    "uid",
    "joined",
    "born",
    "run",
    "dial",
    "votes",
    "lineage",
    "profile",
    "min_level",
    "max_level",
    "active_level",
    "wal_level",
    "initial_users",
    "reap",
    "build",
    "first",
    "fence",
    "applied",
    "named",
    "why",
];

/// absent on an older build. a known fence can itself be absent before the join.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    pub fence: Option<Option<u64>>,
    pub applied: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Facts {
    #[default]
    None,
    /// `Refusal::LostLog`: the wal that the id belongs to, and the history of a node that is born
    LostLog {
        named: Option<u64>,
        lineage: Option<Lineage>,
    },
    RolledBack(Option<Why>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hello {
    /// of the dialer
    Hello(Head),
    /// the answer to a `Hello`
    Welcome {
        head: Head,
        /// of the acceptor: "member" or "candidate"
        state: String,
    },
    /// the answer to a `Welcome`
    Confirm,
    /// the answer to either. reason is one word, detail is for the log
    Refused {
        reason: String,
        detail: String,
        facts: Facts,
    },
}

/// `refusal` in words, with the uid as the other places write it
pub(crate) fn words(refusal: &Refusal) -> String {
    match refusal {
        Refusal::LostLog { named, .. } => format!("the id belongs to uid {named:016x}"),
        other => other.to_string(),
    }
}

impl Hello {
    /// what the refused peer reads, with the facts by which it judges its own log
    pub fn refused(refusal: &Refusal) -> Hello {
        let facts = match *refusal {
            Refusal::LostLog { named, born } => Facts::LostLog {
                named: Some(named),
                lineage: born,
            },
            Refusal::RolledBack(why) => Facts::RolledBack(Some(why)),
            _ => Facts::None,
        };
        Hello::Refused {
            reason: refusal.word().into(),
            detail: words(refusal),
            facts,
        }
    }
}

/// what a node says about itself
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub from: NodeId,
    /// `NO_NODE` to a seed, whose id is not known
    pub to: NodeId,
    pub cluster_name: String,
    /// `LINK`, "check" or "transfer"
    pub channel: String,
    /// of the newest configuration, from the join on
    pub epoch: Option<u32>,
    pub digest: Option<u64>,
    /// "member" or "arbiter"
    pub role: String,
    pub uid: u64,
    pub joined: bool,
    pub born: bool,
    /// the first state of the cluster. none on a new node that has no table yet
    pub first: Option<First>,
    pub progress: Progress,
    /// on `LINK` only
    pub link: Option<Link>,
    pub lineage: Option<Lineage>,
    pub profile: String,
    pub min_level: u16,
    pub max_level: u16,
    pub active_level: u16,
    pub wal_level: u16,
    /// sha-256 of the initial users; none on a node without a backend
    pub initial_users: Option<[u8; 32]>,
    pub reap: Reap,
    /// for the log, 64 bytes at most
    pub build: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
    /// of the process
    pub run: u64,
    /// counts the dials of a run
    pub dial: u64,
    /// vote records that the wal has held
    pub votes: u64,
}

/// the settings of the reaper
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reap {
    pub interval_ms: u64,
    pub batch: u32,
}

#[derive(Serialize, Deserialize)]
enum Wire {
    Hello(WireHead),
    Welcome(WireHead),
    Confirm {
        fields: Vec<Field>,
    },
    Refused {
        reason: String,
        detail: String,
        fields: Vec<Field>,
    },
}

#[derive(Serialize, Deserialize)]
struct WireHead {
    from: NodeId,
    to: NodeId,
    cluster_name: String,
    channel: String,
    fields: Vec<Field>,
}

/// the number and the postcard of the value
type Field = (u16, Bytes);

/// an error for a value that `decode` would refuse
pub fn encode(hello: &Hello) -> io::Result<Vec<u8>> {
    let wire = match hello {
        Hello::Hello(head) => Wire::Hello(encode_head(head, None)?),
        Hello::Welcome { head, state } => Wire::Welcome(encode_head(head, Some(state))?),
        Hello::Confirm => Wire::Confirm { fields: Vec::new() },
        Hello::Refused {
            reason,
            detail,
            facts,
        } => Wire::Refused {
            reason: reason.clone(),
            detail: detail.clone(),
            fields: facts.fields(reason)?,
        },
    };
    let body = postcard::to_allocvec(&wire).map_err(io::Error::other)?;
    let length = u16::try_from(body.len()).map_err(|_| invalid("peer hello too long"))?;
    Ok([&MAGIC[..], &length.to_be_bytes(), &body].concat())
}

/// one whole frame. every length in it is checked against the bytes that are there
pub fn decode(frame: &[u8]) -> io::Result<Hello> {
    let truncated = || invalid("truncated peer hello");
    let (magic, rest) = frame.split_first_chunk().ok_or_else(truncated)?;
    check_magic(*magic)?;
    let (length, body) = rest.split_first_chunk().ok_or_else(truncated)?;
    let length = usize::from(u16::from_be_bytes(*length));
    if body.len() < length {
        return Err(truncated());
    }
    if body.len() > length {
        return Err(invalid("trailing bytes in peer hello"));
    }
    decode_body(body)
}

fn decode_body(body: &[u8]) -> io::Result<Hello> {
    let (wire, left) = postcard::take_from_bytes::<Wire>(body)
        .map_err(|error| invalid(format!("undecodable peer hello: {error}")))?;
    if !left.is_empty() {
        return Err(invalid("trailing bytes in peer hello"));
    }
    Ok(match wire {
        Wire::Hello(head) => Hello::Hello(decode_head(head)?.0),
        Wire::Welcome(head) => {
            let (head, mut fields) = decode_head(head)?;
            let state = fields.take("state")?;
            Hello::Welcome { head, state }
        }
        Wire::Confirm { .. } => Hello::Confirm,
        Wire::Refused {
            reason,
            detail,
            fields,
        } => {
            let mut fields = Fields::read(fields)?;
            // a bad optional value in a refusal cannot take its reason away
            let facts = match reason.as_str() {
                "lost_log" => Facts::LostLog {
                    named: fields.take("named").ok(),
                    lineage: fields.take("lineage").ok().flatten(),
                },
                "rolled_back" => Facts::RolledBack(fields.take("why").ok()),
                _ => Facts::None,
            };
            Hello::Refused {
                reason,
                detail,
                facts,
            }
        }
    })
}

/// reads exactly one frame and checks the magic before waiting for its length
pub async fn read(stream: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> io::Result<Hello> {
    read_magic(stream).await?;
    read_body(stream).await
}

pub(crate) async fn read_magic(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> io::Result<()> {
    let mut magic = [0; 4];
    stream.read_exact(&mut magic).await?;
    check_magic(magic)
}

pub(crate) async fn read_body(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Hello> {
    let len = stream.read_u16().await?;
    let mut body = vec![0; usize::from(len)];
    stream.read_exact(&mut body).await?;
    decode_body(&body)
}

pub async fn write(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    message: &Hello,
) -> io::Result<()> {
    stream.write_all(&encode(message)?).await?;
    stream.flush().await
}

impl Head {
    /// what a refusal says of the log that sent this head: nothing when it answers a hello without a stamp
    /// (`check`), and nothing when its facts do not fit what this head said
    pub fn judged(&self, reason: &str, facts: &Facts) -> Option<Refusal> {
        let link = self.link?;
        match (reason, *facts) {
            (
                "lost_log",
                Facts::LostLog {
                    named: Some(named),
                    lineage: born,
                },
            ) if named != self.uid => Some(Refusal::LostLog { named, born }),
            ("rolled_back", Facts::RolledBack(Some(why))) => {
                let fits = match why {
                    Why::Votes { had, seen } => had == link.votes && seen > had,
                    Why::SaidLess => !(self.joined && self.born),
                    Why::NoJoined => !self.joined,
                };
                fits.then_some(Refusal::RolledBack(why))
            }
            _ => None,
        }
    }

    /// the checks up to the lineage, in their order. the uid follows them (b8)
    pub(crate) fn check_identity(
        &self,
        peer: NodeId,
        remote: &Head,
    ) -> Result<(), (&'static str, &'static str)> {
        if remote.from != peer || remote.to != self.from {
            return Err(("wrong_target", "the source or target id differs"));
        }
        if remote.cluster_name != self.cluster_name {
            return Err(("cluster", "the cluster names differ"));
        }
        if remote.epoch.is_some() != remote.digest.is_some()
            || (self.epoch == remote.epoch && self.digest != remote.digest)
        {
            return Err(("members", "inconsistent configuration epoch and digest"));
        }
        if self.first.zip(remote.first).is_some_and(|(a, b)| a != b) {
            return Err(("first_state", "the clusters begin with other first states"));
        }
        if self
            .lineage
            .zip(remote.lineage)
            .is_some_and(|(a, b)| a != b)
        {
            return Err(("lineage", "the WAL lineages differ"));
        }
        Ok(())
    }

    /// `named`: what the own table names the peer. it goes before the word of the peer, which counts for a node that
    /// no own table names yet, when a certificate proves its id: a node without a quorum can need its vote
    pub(crate) fn check_features(
        &self,
        peer: NodeId,
        named: Option<Kind>,
        remote: &Head,
    ) -> Result<(), (&'static str, &'static str)> {
        if self.profile != remote.profile {
            return Err(("profile", "the apply profiles differ"));
        }
        for (reader, writer) in [(self, remote), (remote, self)] {
            if reader.min_level > writer.active_level
                || reader.max_level < writer.active_level
                || reader.max_level < writer.wal_level
            {
                return Err((
                    "level",
                    "the active or WAL level is outside the supported range",
                ));
            }
        }
        if !matches!(remote.role.as_str(), "member" | "arbiter") {
            return Err(("protocol", "unknown peer role"));
        }
        let arbiter = remote.role == "arbiter";
        if named.is_some_and(|kind| arbiter != (kind == Kind::Arbiter)) {
            return Err(("role", "the table names this id with another role"));
        }
        // only one that has no users cannot have other ones
        if self.role != "arbiter" && !arbiter {
            if self.initial_users != remote.initial_users {
                return Err(("initial_users", "the configured initial users differ"));
            }
            if self.reap != remote.reap {
                crate::log::limited!(warn, Some(peer), peer, "peer reaper settings differ");
            }
        }
        Ok(())
    }
}

fn encode_head(head: &Head, state: Option<&String>) -> io::Result<WireHead> {
    if head.link.is_some() != (head.channel == LINK) {
        return Err(invalid("run, dial and votes belong to the channel link"));
    }
    check_build(&head.build)?;
    let mut fields = Vec::new();
    put(&mut fields, "epoch", &head.epoch)?;
    put(&mut fields, "digest", &head.digest)?;
    if let Some(state) = state {
        put(&mut fields, "state", state)?;
    }
    put(&mut fields, "role", &head.role)?;
    put(&mut fields, "uid", &head.uid)?;
    put(&mut fields, "joined", &head.joined)?;
    put(&mut fields, "born", &head.born)?;
    if let Some(link) = &head.link {
        put(&mut fields, "run", &link.run)?;
        put(&mut fields, "dial", &link.dial)?;
        put(&mut fields, "votes", &link.votes)?;
    }
    put(&mut fields, "lineage", &head.lineage)?;
    put(&mut fields, "profile", &head.profile)?;
    put(&mut fields, "min_level", &head.min_level)?;
    put(&mut fields, "max_level", &head.max_level)?;
    put(&mut fields, "active_level", &head.active_level)?;
    put(&mut fields, "wal_level", &head.wal_level)?;
    put(&mut fields, "initial_users", &head.initial_users)?;
    put(&mut fields, "reap", &head.reap)?;
    put(&mut fields, "build", &head.build)?;
    put(&mut fields, "first", &head.first)?;
    head.progress.put(&mut fields)?;
    Ok(WireHead {
        from: head.from,
        to: head.to,
        cluster_name: head.cluster_name.clone(),
        channel: head.channel.clone(),
        fields,
    })
}

fn decode_head(wire: WireHead) -> io::Result<(Head, Fields)> {
    let mut fields = Fields::read(wire.fields)?;
    let link = if wire.channel == LINK {
        Some(Link {
            run: fields.take("run")?,
            dial: fields.take("dial")?,
            votes: fields.take("votes")?,
        })
    } else {
        None
    };
    let head = Head {
        from: wire.from,
        to: wire.to,
        cluster_name: wire.cluster_name,
        channel: wire.channel,
        epoch: fields.take("epoch")?,
        digest: fields.take("digest")?,
        role: fields.take("role")?,
        uid: fields.take("uid")?,
        joined: fields.take("joined")?,
        born: fields.take("born")?,
        first: fields.take("first")?,
        progress: Progress {
            fence: fields.optional("fence")?,
            applied: fields.optional("applied")?,
        },
        link,
        lineage: fields.take("lineage")?,
        profile: fields.take("profile")?,
        min_level: fields.take("min_level")?,
        max_level: fields.take("max_level")?,
        active_level: fields.take("active_level")?,
        wal_level: fields.take("wal_level")?,
        initial_users: fields.take("initial_users")?,
        reap: fields.take("reap")?,
        build: fields.take("build")?,
    };
    check_build(&head.build)?;
    Ok((head, fields))
}

fn check_build(build: &str) -> io::Result<()> {
    if build.len() > MAX_BUILD_LEN {
        return Err(invalid("peer hello with a build that is too long"));
    }
    Ok(())
}

fn place(name: &str) -> usize {
    FIELDS
        .iter()
        .position(|field| *field == name)
        .expect("a field")
}

fn put(fields: &mut Vec<Field>, name: &str, value: &impl Serialize) -> io::Result<()> {
    let value = postcard::to_allocvec(value).map_err(io::Error::other)?;
    fields.push((place(name) as u16 + 1, value.into()));
    Ok(())
}

fn optional(fields: &mut Vec<Field>, name: &str, value: &Option<impl Serialize>) -> io::Result<()> {
    if let Some(value) = value {
        put(fields, name, value)?;
    }
    Ok(())
}

impl Progress {
    fn put(&self, fields: &mut Vec<Field>) -> io::Result<()> {
        optional(fields, "fence", &self.fence)?;
        optional(fields, "applied", &self.applied)
    }
}

impl Facts {
    fn fields(&self, reason: &str) -> io::Result<Vec<Field>> {
        let mut fields = Vec::new();
        match self {
            Self::None => {}
            Self::LostLog { named, lineage } if reason == "lost_log" => {
                optional(&mut fields, "named", named)?;
                put(&mut fields, "lineage", lineage)?;
            }
            Self::RolledBack(why) if reason == "rolled_back" => {
                optional(&mut fields, "why", why)?;
            }
            _ => return Err(invalid("refusal fields disagree with the reason")),
        }
        Ok(fields)
    }
}

/// the values by their place in `FIELDS`
struct Fields([Option<Bytes>; FIELDS.len()]);

impl Fields {
    /// skips the numbers that this build does not know
    fn read(list: Vec<Field>) -> io::Result<Fields> {
        let mut fields = Fields([const { None }; FIELDS.len()]);
        for (number, value) in list {
            let at = usize::from(number).wrapping_sub(1);
            let Some(field) = fields.0.get_mut(at) else {
                continue;
            };
            if field.replace(value).is_some() {
                return Err(invalid(format!("peer hello repeats {}", FIELDS[at])));
            }
        }
        Ok(fields)
    }

    fn optional<T: DeserializeOwned>(&mut self, name: &str) -> io::Result<Option<T>> {
        self.0[place(name)]
            .is_some()
            .then(|| self.take(name))
            .transpose()
    }

    fn take<T: DeserializeOwned>(&mut self, name: &str) -> io::Result<T> {
        let value = self.0[place(name)]
            .take()
            .ok_or_else(|| invalid(format!("peer hello without {name}")))?;
        match postcard::take_from_bytes(&value) {
            Ok((value, [])) => Ok(value),
            _ => Err(invalid(format!("peer hello with a bad {name}"))),
        }
    }
}
