//! physical order of a segment (C5). the core checks the order inside the group.
use std::collections::{BTreeMap, BTreeSet};

use super::*;
use postcard::experimental::serialized_size;
use valkeyraft_proto::Kind;

const PART: usize = 1024 * 1024;

#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::node) struct Header {
    pub uid: u64,
    /// the first members by the Identity. none in a restored log, which has `first`
    pub(super) list: Option<ConfigState>,
    pub(super) first: Option<(ConfigState, Lineage)>,
    pub lineage: Option<Lineage>,
    pub level: Option<u16>,
    pub incarnation: u64,
    pub last_issued: u64,
    pub votes: u64,
    pub install: Option<(Slot, [u8; 32])>,
    pub(super) history: Option<History>,
    /// in disk order: why this log has ended, its birth list, and the newest word of each voter by its id
    pub(super) markers: Vec<PeerRecord>,
}

fn place(record: &PeerRecord) -> (u8, NodeId) {
    match record {
        PeerRecord::Lost { .. } | PeerRecord::RolledBack { .. } => (0, 0),
        PeerRecord::Birth(_) => (1, 0),
        PeerRecord::Said { peer, .. } => (2, *peer),
    }
}

/// each member that only one of the two lists has, or that has another kind there
fn difference(log: &ConfigState, file: &ConfigState) -> String {
    let kinds = |list: &ConfigState| -> BTreeMap<NodeId, Kind> {
        list.members.iter().map(|m| (m.id, m.kind)).collect()
    };
    let word = |kind: &Kind| match kind {
        Kind::Data => "a member",
        Kind::Arbiter => "an arbiter",
    };
    let (log, file) = (kinds(log), kinds(file));
    let ids: BTreeSet<_> = log.keys().chain(file.keys()).collect();
    let told = ids
        .into_iter()
        .filter_map(|id| match (log.get(id), file.get(id)) {
            (Some(_), None) => Some(format!("node {id} is only in the WAL")),
            (None, Some(_)) => Some(format!("node {id} is only in the node file")),
            (Some(log), Some(file)) if log != file => Some(format!(
                "node {id} is {} in the WAL and {} in the node file",
                word(log),
                word(file)
            )),
            _ => None,
        });
    told.collect::<Vec<_>>().join(", ")
}

impl Header {
    /// the first state is that of the log
    pub(super) fn first_config(&self, mut cfg: CoreConfig) -> CoreConfig {
        if let Some(list) = &self.list {
            cfg.base.current = list.clone();
        }
        if let Some((state, origin)) = &self.first {
            cfg.origin = Some(*origin);
            cfg.base = ConfigBase {
                at: state.start,
                current: state.clone(),
                pending: None,
            };
        }
        cfg
    }

    /// a record of the birth or of a peer, at its place
    pub fn mark(&mut self, record: PeerRecord) {
        self.markers.retain(|r| place(r) != place(&record));
        self.markers.push(record);
        self.markers.sort_by_key(place);
    }

    pub fn peers(&self) -> impl Iterator<Item = PeerRecord> + '_ {
        self.markers.iter().cloned()
    }

    pub fn encode(
        &self,
        config: &Config,
        seq: u64,
        (head, configs, opens): CheckpointGroup,
    ) -> Result<Vec<Vec<u8>>> {
        let mut frames = Vec::new();
        let mut push = |record: Record<WalRecord>| -> Result<()> {
            frames.push(postcard::to_allocvec(&record)?);
            Ok(())
        };
        push(Record::Format(FORMAT))?;
        push(Record::Identity {
            cluster_name: config.cluster_name.clone(),
            node_id: config.node_id,
            uid: self.uid,
            first: self.list.clone(),
            profile: valkeyraft_backend::PROFILE.into(),
        })?;
        if let Some((state, origin)) = &self.first {
            push(Record::First {
                state: state.clone(),
                origin: *origin,
            })?;
        }
        if let Some(value) = self.lineage {
            push(Record::Lineage(value))?;
        }
        if let Some(level) = self.level {
            push(Record::Level(level))?;
        }
        for marker in &self.markers {
            push(Record::Peer(marker.clone()))?;
        }
        if let Some(history) = &self.history {
            push(Record::History(history.clone()))?;
        }
        push(Record::Segment {
            seq,
            incarnation: self.incarnation,
            last_issued: self.last_issued,
            votes: self.votes,
            install: self.install.filter(|(next, _)| *next > head.base),
            head,
        })?;
        let end = Record::SegmentEnd {
            configs: configs.len() as u64,
            opens: opens.len() as u64,
        };
        parts(configs, |v| push(Record::Configs(v)))?;
        parts(opens, |v| push(Record::Open(v)))?;
        push(end)?;
        Ok(frames)
    }
}

// one byte for the tag and at most ten for the count
pub(super) fn parts<T: Serialize>(
    items: impl IntoIterator<Item = T>,
    mut emit: impl FnMut(Vec<T>) -> Result<()>,
) -> Result<()> {
    let mut part = Vec::new();
    let mut bytes = 0;
    for item in items {
        let size = serialized_size(&item)?;
        if !part.is_empty() && bytes + size + 11 > PART {
            emit(std::mem::take(&mut part))?;
            bytes = 0;
        }
        bytes += size;
        part.push(item);
    }
    if !part.is_empty() {
        emit(part)?;
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Decoder {
    formatted: bool,
    expects_first: bool,
    header: Option<Header>,
    parts: Vec<GroupRecord>,
    complete: bool,
}

impl Decoder {
    pub fn finish(&mut self, seq: u64) -> Result<()> {
        ensure!(
            self.complete,
            "segment {seq:016x}.seg: incomplete checkpoint group"
        );
        *self = Self::default();
        Ok(())
    }

    pub fn frame(
        &mut self,
        config: &Config,
        cfg: &CoreConfig,
        seq: u64,
        bytes: &[u8],
    ) -> Result<Option<Record<WalRecord>>> {
        if !self.formatted {
            // check the tag before decoding any payload of an older format
            let Ok((Record::<WalRecord>::Format(version), [])) = postcard::take_from_bytes(bytes)
            else {
                bail!(
                    "node WAL predates format {FORMAT} or has no initial Format: replay is refused"
                );
            };
            ensure!(
                version == FORMAT,
                "node WAL has format {version}, this build reads format {FORMAT}"
            );
            self.formatted = true;
            return Ok(None);
        }
        let (record, rest) = postcard::take_from_bytes::<Record<WalRecord>>(bytes)?;
        ensure!(rest.is_empty(), "trailing bytes in node WAL record");
        if self.complete {
            return Ok(Some(record));
        }
        if self.header.is_none() {
            let Record::Identity {
                cluster_name,
                node_id,
                uid,
                first,
                profile,
            } = record
            else {
                bail!("node WAL has no Identity after Format");
            };
            let expected = &cfg.base.current;
            let other = first.as_ref().filter(|first| *first != expected);
            ensure!(
                cluster_name == config.cluster_name
                    && node_id == config.node_id
                    && other.is_none()
                    && profile == valkeyraft_backend::PROFILE,
                "WAL Identity (cluster {cluster_name:?}, node {node_id}, profile {profile:?}) differs from configuration (cluster {:?}, node {}, profile {}){}. \
                 Use the original node file and first voter list. Never edit the WAL. For a failed first start, stop all nodes and check every surviving directory with wal-info --begin-again",
                config.cluster_name,
                config.node_id,
                valkeyraft_backend::PROFILE,
                other.map_or(String::new(), |first| {
                    format!(", genesis: {}", difference(first, expected))
                })
            );
            self.expects_first = first.is_none();
            self.header = Some(Header {
                uid,
                list: first,
                ..Header::default()
            });
            return Ok(None);
        }
        let h = self.header.as_mut().expect("identity");
        if self.parts.is_empty() {
            match record {
                Record::First { state, origin }
                    if self.expects_first
                        && h.first.is_none()
                        && h.lineage.is_none()
                        && h.level.is_none()
                        && h.markers.is_empty()
                        && h.history.is_none() =>
                {
                    h.first = Some((state, origin));
                    let cfg = h.first_config(core_config(config, h.uid));
                    cfg.check().map_err(anyhow::Error::msg)?;
                    ensure!(cfg.base.current.epoch != 0, "restored First has epoch zero");
                }
                Record::Lineage(value)
                    if h.lineage.is_none() && h.level.is_none() && h.markers.is_empty() =>
                {
                    h.lineage = Some(value)
                }
                Record::Level(level) if h.level.is_none() && h.markers.is_empty() => {
                    ensure!(
                        level <= *crate::LEVELS.end(),
                        "WAL level {level}, build maximum level {}",
                        crate::LEVELS.end()
                    );
                    h.level = Some(level);
                }
                Record::Peer(record) if h.history.is_none() => {
                    let last = h.markers.last().map(place);
                    ensure!(last < Some(place(&record)), "peer records out of order");
                    h.markers.push(record);
                }
                Record::History(history) if h.history.is_none() => {
                    h.history = Some(history);
                }
                Record::Segment {
                    seq: named,
                    incarnation,
                    last_issued,
                    votes,
                    install,
                    head,
                } => {
                    ensure!(seq == named, "segment number differs from its name");
                    ensure!(
                        !self.expects_first || h.first.is_some(),
                        "restored WAL has no First"
                    );
                    if let Some((state, _)) = &h.first {
                        ensure!(head.base >= state.start, "checkpoint below restored First");
                    }
                    if let Some(history) = &h.history {
                        history.check(h, &head, incarnation, config)?;
                    }
                    h.incarnation = incarnation;
                    h.last_issued = last_issued;
                    h.votes = votes;
                    h.install = install;
                    self.parts.push(GroupRecord::Segment(head));
                }
                _ => bail!("missing Segment or records out of order before the checkpoint"),
            }
        } else {
            self.parts.push(match record {
                Record::Configs(states) if bytes.len() <= PART => GroupRecord::Configs(states),
                Record::Open(records) if bytes.len() <= PART => GroupRecord::Open(records),
                Record::SegmentEnd { configs, opens } => {
                    self.complete = true;
                    return Ok(Some(Record::SegmentEnd { configs, opens }));
                }
                _ => bail!("unexpected or oversized checkpoint part"),
            });
        }
        Ok(None)
    }

    /// how many open votes the group has so far
    pub fn opens(&self) -> usize {
        let opens = self.parts.iter().map(|part| match part {
            GroupRecord::Open(votes) => votes.len(),
            _ => 0,
        });
        opens.sum()
    }

    pub fn group(&mut self, configs: u64, opens: u64) -> Result<(Header, Vec<GroupRecord>)> {
        self.parts.push(GroupRecord::SegmentEnd { configs, opens });
        Ok((
            self.header.take().context("repeated SegmentEnd")?,
            std::mem::take(&mut self.parts),
        ))
    }
}
