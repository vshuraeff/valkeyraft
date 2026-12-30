use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use valkeyraft_core::config::{ConfigBase, ConfigState, First};
use valkeyraft_core::peers::{PeerRecord, Why};
use valkeyraft_core::{
    Ballot, Checkpoint, CheckpointGroup, Core, CoreConfig, GroupRecord, Output, WalRecord, hold,
};
use valkeyraft_proto::{Kind, Lineage, NodeId, Slot, Value};

use crate::basefile::{BaseDir, Prior, WalState};
use crate::config::{Config, Fsync};
use crate::drain::Own;
use crate::failpoints::{Failpoint, Failpoints};
use crate::status::Status;
use crate::wal::{HEADER_LEN, Wal};

mod group;
use group::{Decoder, Header};
mod recovery;
use recovery::History;
pub use recovery::{StoppedRecovery, recover_one};
mod info;
pub(crate) use info::check_backup;
pub use info::{begin_again, wal_info};
mod restore;
pub(crate) use restore::first_segment;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
enum Record<T> {
    Core(T),
    Incarnation(u64),
    /// the first record of a log: the encoding of every record after it
    Format(u32),
    /// first: the list of the node file, without a member in a node that joined a running cluster. none in a restored
    /// log, whose `First` has the state
    Identity {
        cluster_name: String,
        node_id: NodeId,
        uid: u64,
        first: Option<ConfigState>,
        profile: String,
    },
    Lineage(Lineage),
    /// the active level
    Level(u16),
    /// the birth and the words of the peers (decisions A3 and A12)
    Peer(PeerRecord),
    /// the first record of a checkpoint group. install: `next` and
    /// sha-256 of the base file that the segment installs
    Segment {
        seq: u64,
        incarnation: u64,
        last_issued: u64,
        votes: u64,
        install: Option<(Slot, [u8; 32])>,
        head: Checkpoint,
    },
    /// a part of the table of configurations
    Configs(Vec<ConfigState>),
    /// a part of the records of the open slots
    Open(Vec<T>),
    /// closes these records: the number of the states and of the records in their lists
    SegmentEnd {
        configs: u64,
        opens: u64,
    },
    /// the base file with this `next` and sha-256 is to be installed
    Install {
        next: Slot,
        sha256: [u8; 32],
    },
    /// only in a checkpoint of a recovered lineage
    History(History),
    /// the first state of an offline restore, before any WALs are named
    First {
        state: ConfigState,
        origin: Lineage,
    },
}

/// 8: a record that nothing used went, and the ones behind it have other tags (C7)
/// 7: the Identity names the first members (C5)
/// 6: the birth of a cluster (A12); 5: a checkpoint group names the accepts of the open slots (C5)
/// 4: membership and recovery records; 3: entries carry watch and touches (decisions B0); 2 added
/// transaction boundaries (A10). a log of an earlier format is refused, never reinterpreted
pub(crate) const FORMAT: u32 = 8;

pub(crate) fn random_u64() -> io::Result<u64> {
    let mut entropy = [0; 8];
    File::open("/dev/urandom")?.read_exact(&mut entropy)?;
    Ok(u64::from_ne_bytes(entropy))
}

/// the list of the file is the first state of the cluster for ever. later ones stand in the log. a node that is added
/// has none, also when it starts again: the first one of its log comes from a member
fn first_state(config: &Config) -> ConfigState {
    if config.join {
        return ConfigState::genesis(0);
    }
    let mut ids: Vec<_> = config.peers.iter().map(|peer| peer.id).collect();
    ids.push(config.node_id);
    ids.sort_unstable();
    let mut state = ConfigState::first(ids);
    for member in &mut state.members {
        if Some(member.id) == config.first_arbiter {
            member.kind = Kind::Arbiter;
        }
    }
    state
}

pub(super) fn core_config(config: &Config, uid: u64) -> CoreConfig {
    let mut cfg = CoreConfig::new(config.node_id, 0);
    cfg.base.current = first_state(config);
    cfg.heartbeat_ms = config.heartbeat_ms;
    cfg.suspect_ms = config.suspect_ms;
    cfg.lease_ms = config.lease_ms;
    // one period of the ring: one owner slot per Paxos range keeps its largest value within one peer frame
    cfg.revoke_window = None;
    cfg.fsync = config.fsync == Fsync::Always;
    cfg.ahead = config.order.ahead();
    cfg.uid = uid;
    cfg.cluster = config.cluster_name.clone();
    cfg.link_bytes = crate::transport::OUTBOUND_BYTE_BUDGET;
    cfg.arbiter_log_bytes = config.arbiter_backlog_max_mb << 20;
    // `refuse_new_pair` judges it, with the whole log
    cfg.pair_first = true;
    cfg
}

/// the first state of a restored log has an epoch, and so has each state after a change
fn refuse_new_pair(core: &Core) -> Result<()> {
    let table = core.config_at(core.cursor());
    let state = table.newest();
    ensure!(
        state.epoch != 0 || state.members.len() != 2,
        crate::config::PAIR
    );
    Ok(())
}

/// a file with the wrong role never gives a node that serves. an id has one kind for ever, so each state of the log
/// names the same one, and none before the node is added
pub(super) fn check_kind(config: &Config, core: &Core) -> Result<()> {
    let intended = match config.arbiter {
        true => Kind::Arbiter,
        false => Kind::Data,
    };
    let word = |kind| match kind {
        Kind::Data => "member",
        Kind::Arbiter => "arbiter",
    };
    if let Some(kind) = core.kind() {
        ensure!(
            kind == intended,
            "role: the table of the cluster names node {} \"{}\", and its file says \"{}\". Correct the file",
            config.node_id,
            word(kind),
            word(intended)
        );
    }
    Ok(())
}

fn compares_groups() -> bool {
    #[cfg(test)]
    let skips = tests::AS_IN_RELEASE.get();
    #[cfg(not(test))]
    let skips = false;
    cfg!(debug_assertions) && !skips
}

type Start = (Checkpoint, Vec<ConfigState>);
pub(crate) type Opened = (Wal, Core, Journal);

/// only state implied by written records. the group contributes neither bytes to the
/// rotation threshold nor votes to the count.
#[derive(Default)]
pub(crate) struct Journal {
    pub(super) header: Header,
    /// there from the end of the open on
    pub(super) bases: Option<Arc<BaseDir>>,
    /// the proposals of earlier lives that the log leaves open. none: a new log, and the actor has taken them
    pub(super) own: Option<Own>,
    /// the log holds `Joined`, and `Born`. the core says both before they are written
    pub(super) joined: bool,
    pub(super) born: bool,
    /// the `hold` of each closed segment
    closed: Vec<Option<Slot>>,
    /// how many of them the last base has made superfluous
    going: usize,
    /// the highest slot that the active segment decides
    highest: Option<Slot>,
    bytes: u64,
}

impl Journal {
    /// a base file of a peer gets its name after this (decisions C12). it is synced at the return
    pub(super) fn installs(&mut self, wal: &mut Wal, next: Slot, sha256: [u8; 32]) -> Result<()> {
        let record = Record::<&WalRecord>::Install { next, sha256 };
        let (_, bytes) = write(wal, [record]).context("sync the record of an install")?;
        self.header.install = Some((next, sha256));
        self.bytes += bytes;
        Ok(())
    }

    /// this log ends: `Lost` or `RolledBack`
    pub(super) fn condemn(&mut self, wal: &mut Wal, record: PeerRecord) -> Result<()> {
        let (_, bytes) = write(wal, [Record::Peer(record.clone())])?;
        self.header.mark(record);
        self.bytes += bytes;
        Ok(())
    }

    fn observe(&mut self, config: &Config, record: &WalRecord) {
        self.header.votes += u64::from(!record.learned());
        self.lives(record);
        let high = match record {
            WalRecord::Decided { values } => values.iter().map(|(slot, _)| *slot).max(),
            // a node id need not be its position in the ring. keep the whole range.
            WalRecord::Noops { to, .. } => to.checked_sub(1),
            WalRecord::Accept { ballot, values, .. }
                if *ballot == Ballot::implicit(config.node_id) =>
            {
                for (_, value) in values {
                    if let Value::Entry(entry) = value {
                        self.header.last_issued = self.header.last_issued.max(entry.ts_ms);
                    }
                }
                None
            }
            WalRecord::Base { base, .. } => {
                self.header.install = self.header.install.filter(|(next, _)| next > base);
                if let Some(history) = &mut self.header.history {
                    history.prior.retain(|p| p.cursor >= *base);
                }
                None
            }
            _ => None,
        };
        self.highest = self.highest.max(high);
    }

    fn lives(&mut self, record: &WalRecord) {
        self.joined |= matches!(record, WalRecord::Joined { .. });
        self.born |= matches!(record, WalRecord::Born);
    }

    fn open_bases(&mut self, dir: &Path) -> io::Result<()> {
        let wal = match (self.header.lineage, &self.header.first) {
            (None, None) => WalState::WithoutLineage,
            _ => WalState::WithLineage,
        };
        let mut bases = BaseDir::open(dir, wal)?;
        (bases.prior, bases.restored) = self.earlier();
        self.bases = Some(Arc::new(bases));
        Ok(())
    }

    /// whose base files are good here beside those of the lineage: earlier histories, and the restore
    fn earlier(&self) -> (Vec<Prior>, Option<First>) {
        let history = self.header.history.as_ref();
        let first = self.header.first.as_ref();
        (
            history.map_or_else(Vec::new, |history| history.prior.clone()),
            first.map(|(state, origin)| First::of(state, Some(*origin))),
        )
    }

    /// the group with these open slots follows the active segment
    fn closed(&mut self, next: &[WalRecord]) {
        self.closed.push(hold(self.highest.take(), next));
        self.bytes = 0;
    }

    pub(super) fn rotate(
        &mut self,
        wal: &mut Wal,
        config: &Config,
        group: CheckpointGroup,
        points: &Failpoints,
    ) -> Result<()> {
        let seq = wal.next_seq();
        let opens = group.2.clone();
        let frames = self.header.encode(config, seq, group)?;
        wal.rotate(&frames, points)?;
        if seq != 0 {
            self.closed(&opens);
        }
        Ok(())
    }

    /// the synced `Base` record covers what goes from here on
    fn cut_to(&mut self, base: Slot) {
        self.going = valkeyraft_core::removable_segments(self.closed.iter().copied(), base);
    }

    /// whether segments below the base are still there
    pub(super) fn removes(&self) -> bool {
        self.going > 0
    }

    fn remove_one(&mut self, wal: &mut Wal, points: &Failpoints) -> Result<()> {
        wal.remove_oldest(1, points)?;
        self.closed.remove(0);
        self.going -= 1;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn is_full(&mut self) {
        self.bytes = SEGMENT_BYTES;
    }
}

/// a record of the log: its segment, its number there from 1 on, and its first byte
#[derive(Clone, Copy, Debug)]
struct Place {
    segment: u64,
    record: u64,
    byte: u64,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Place {
            segment,
            record,
            byte,
        } = self;
        write!(f, "segment {segment:016x}, record {record} at byte {byte}")
    }
}

/// what only the whole log shows of one record. the file that was read last is not at fault
#[derive(Debug)]
struct BadRecord {
    place: Place,
    why: String,
}

impl fmt::Display for BadRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.place, self.why)
    }
}

impl std::error::Error for BadRecord {}

#[derive(Default)]
struct Replay {
    journal: Journal,
    recovery_start: Option<recovery::RecoveryStart>,
    /// newest table in the log presented to the core, including changes made at a Recovery
    epoch: (u32, Slot),
    original_lineage: Option<Lineage>,
    start_boundary: Option<Slot>,
    start: Option<Start>,
    records: Vec<WalRecord>,
    /// where each of `records` stands
    places: Vec<Place>,
    /// where each open vote of the group in hand stands
    opens: Vec<Place>,
    /// the number of the segment that the log begins with
    oldest: u64,
    /// the record that the reader takes next. none while no record of a segment was read, and after its
    /// end: an error is of the file then
    place: Option<Place>,
    decoder: Decoder,
    required: Slot,
    /// compares each later group with what the log before it says, which takes one recovery for each
    /// segment. an open in a release build leaves it out
    compares: bool,
    /// the end of the first group that is not what the log before it gives
    disagrees: Option<Place>,
}

impl Replay {
    // the group omits decisions. its cursor says which ones the remaining log must supply.
    fn check_cursor(&self, core: &Core) -> Result<()> {
        ensure!(
            core.cursor() >= self.required,
            "WAL missing slot {} below checkpoint cursor {}",
            core.cursor(),
            self.required
        );
        ensure!(
            self.oldest == 0 || core.base() != 0,
            "WAL starts after segment zero but has base zero"
        );
        Ok(())
    }

    /// the core, and the incarnation that the next life of this log reserves
    fn recover(&mut self, config: &Config) -> Result<(Core, u64)> {
        let incarnation = self.journal.header.incarnation.checked_add(1);
        let incarnation = incarnation.context("node incarnation exhausted")?;
        self.journal.born |= self.start.as_ref().is_some_and(|(head, _)| head.born);
        // the group begins them
        for record in &self.records {
            self.journal.lives(record);
        }
        let mut own = Own::recovered(config.node_id, &self.records);
        let cfg = self.replay_config(core_config(config, self.journal.header.uid));
        // the one judge of a table: each state has to follow from the slots, whatever the first one was
        let core = Core::try_recover(cfg, self.start.take(), std::mem::take(&mut self.records));
        let mut core = core.map_err(|bad| match bad.record() {
            Some(record) => BadRecord {
                place: self.places[record],
                why: bad.to_string(),
            }
            .into(),
            None => anyhow::Error::msg(bad),
        })?;
        ensure!(
            core.life().lineage == self.journal.header.lineage,
            "recovery lineage disagrees with the decided log"
        );
        core.restore_birth(self.journal.header.peers());
        self.check_cursor(&core)?;
        if let Some(place) = self.disagrees {
            let why = "checkpoint disagrees with preceding log".into();
            return Err(BadRecord { place, why }.into());
        }
        own.decided_below(core.cursor());
        self.journal.own = Some(own);
        Ok((core, incarnation))
    }

    /// the whole check of a later segment against the log before it. what a segment says of another one
    /// is judged here, but for what a `Base` after it can explain: `recover` judges that at the end of the
    /// log, the names of the group at their place in it and a difference of the rest
    fn check_chain(
        &mut self,
        cfg: &CoreConfig,
        end: Place,
        header: &Header,
        group: CheckpointGroup,
    ) -> Result<Vec<ConfigState>> {
        ensure!(
            self.journal.header == *header,
            "segment header disagrees with preceding log"
        );
        if self.compares && self.disagrees.is_none() {
            let records = self.records.iter().cloned();
            let before =
                Core::try_recover(self.replay_config(cfg.clone()), self.start.clone(), records);
            if before
                .map(|mut core| {
                    core.drain();
                    core.checkpoint()
                })
                .as_ref()
                != Ok(&group)
            {
                self.disagrees = Some(end);
            }
        }
        for (vote, place) in group.2.into_iter().zip(self.opens.drain(..)) {
            if matches!(vote, WalRecord::Named { .. }) {
                self.records.push(vote);
                self.places.push(place);
            }
        }
        Ok(group.1)
    }

    fn check_record(record: &Record<WalRecord>) -> Result<()> {
        let why = match record {
            Record::Peer(PeerRecord::RolledBack {
                why: Why::Votes { had, seen },
                ..
            }) => {
                ensure!(seen > had, "invalid RolledBack vote counts");
                None
            }
            Record::Core(r) => r.unsupported(),
            _ => None,
        };
        if let Some(why) = why {
            bail!("this build cannot serve {why}");
        }
        Ok(())
    }

    fn frame(
        &mut self,
        config: &Config,
        cfg: &CoreConfig,
        seq: u64,
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        let Some(bytes) = bytes else {
            self.decoder.finish(seq)?;
            self.place = None;
            return Ok(());
        };
        let mut place = *self.place.get_or_insert(Place {
            segment: seq,
            record: 1,
            byte: 0,
        });
        self.take(config, cfg, place, bytes)?;
        place.record += 1;
        place.byte += (HEADER_LEN + bytes.len()) as u64;
        self.place = Some(place);
        Ok(())
    }

    fn take(
        &mut self,
        config: &Config,
        cfg: &CoreConfig,
        place: Place,
        bytes: &[u8],
    ) -> Result<()> {
        let seq = place.segment;
        let Some(record) = self.decoder.frame(config, cfg, seq, bytes)? else {
            self.opens.resize(self.decoder.opens(), place);
            return Ok(());
        };
        if let Record::SegmentEnd { configs, opens } = record {
            let (header, parts) = self.decoder.group(configs, opens)?;
            for marker in &header.markers {
                Self::check_record(&Record::Peer(marker.clone()))?;
            }
            let cfg = &header.first_config(cfg.clone());
            let group = valkeyraft_core::read_group(seq, cfg, parts).map_err(anyhow::Error::msg)?;
            ensure!(
                header.lineage.is_some()
                    || !matches!(group.2.first(), Some(WalRecord::Joined { .. })),
                "WAL Joined before Lineage"
            );
            self.required = self.required.max(group.0.cursor);
            let mut recovery_start = recovery::RecoveryStart {
                cursor: group.0.cursor,
                states: Vec::new(),
                index: 0,
                record: place.record,
                joined: matches!(group.2.first(), Some(WalRecord::Joined { .. })),
                born: group.0.born,
            };
            recovery_start.states = if self.start.is_some() {
                self.journal.closed(&group.2);
                self.check_chain(cfg, place, &header, group)?
            } else {
                let newest = group.1.last().context("missing checkpoint configuration")?;
                self.epoch = (newest.epoch, newest.start);
                self.oldest = seq;
                self.start_boundary = header.history.as_ref().map(|history| history.next);
                self.journal.header = header;
                self.start = Some((group.0, group.1.clone()));
                self.records = group.2;
                self.places = std::mem::take(&mut self.opens);
                group.1
            };
            recovery_start.index = self.records.len();
            self.recovery_start = Some(recovery_start);
            return Ok(());
        }
        Self::check_record(&record)?;
        if let Record::Core(WalRecord::Recovery(recovery)) = &record {
            self.change_history(config, place, *recovery)?;
        } else if !matches!(record, Record::Core(WalRecord::Decided { .. })) {
            self.recovery_start = None;
        }
        let journal = &mut self.journal;
        journal.bytes += (HEADER_LEN + bytes.len()) as u64;
        match record {
            Record::Core(r) => {
                ensure!(
                    !matches!(r, WalRecord::Joined { .. }) || journal.header.lineage.is_some(),
                    "WAL Joined before Lineage"
                );
                match &r {
                    WalRecord::Base {
                        base,
                        config: Some(config),
                        ..
                    } => {
                        ensure!(config.at <= *base, "WAL Base below its configuration");
                        if let Err(why) = config.check() {
                            anyhow::bail!("WAL Base with {why}");
                        }
                        if config.at == *base {
                            let newest = config.newest();
                            self.epoch = (newest.epoch, newest.start);
                        }
                    }
                    WalRecord::Epoch(state) => {
                        ensure!(
                            state.owners().next().is_some(),
                            "WAL Epoch with a configuration that gives its slots no owner"
                        );
                        self.epoch = self.epoch.max((state.epoch, state.start));
                    }
                    _ => {}
                }
                // the cut to this base can have removed segments that the groups up to here rest on
                if matches!(r, WalRecord::Base { .. }) && self.oldest != 0 {
                    self.disagrees = None;
                }
                journal.observe(config, &r);
                self.records.push(r);
                self.places.push(place);
            }
            Record::Incarnation(n) => {
                ensure!(
                    n > journal.header.incarnation,
                    "non-increasing node incarnation"
                );
                journal.header.incarnation = n;
            }
            Record::Lineage(value) => ensure!(
                journal.header.lineage.replace(value).is_none(),
                "repeated WAL Lineage"
            ),
            Record::Level(level) => {
                ensure!(
                    level <= *crate::LEVELS.end(),
                    "WAL level {level}, build maximum level {}",
                    crate::LEVELS.end()
                );
                journal.header.level = Some(level);
            }
            Record::Install { next, sha256 } => journal.header.install = Some((next, sha256)),
            Record::Peer(record) => {
                if journal.header.history.is_some() && matches!(record, PeerRecord::Birth(_)) {
                    ensure!(
                        journal.header.markers.contains(&record),
                        "birth differs from the recovery record"
                    );
                }
                journal.header.mark(record);
            }
            _ => bail!("unexpected record after checkpoint"),
        }
        Ok(())
    }
}

pub(crate) fn open(config: &Config, status: &Status) -> Result<Opened> {
    let cfg = core_config(config, 0);
    let mut replay = Replay {
        compares: compares_groups(),
        ..Replay::default()
    };
    let mut recovered = None;
    let base_dir = config.base_dir();
    let mut wal = Wal::open_segments(
        &config.wal_dir,
        &base_dir,
        config.fsync,
        |n| status.log_opens(n),
        |seq, bytes, last| {
            if let Some(bytes) = bytes {
                status.log_record((HEADER_LEN + bytes.len()) as u64);
            }
            replay
                .frame(config, &cfg, seq, bytes)
                .map_err(io::Error::other)?;
            if last {
                recovered = Some(replay.recover(config).map_err(io::Error::other)?);
            }
            Ok(())
        },
    )
    .context("open the WAL in wal_dir")?;
    crate::ensure_space(&config.wal_dir, crate::MIN_WAL_SPACE)?;
    let mut journal = replay.journal;
    let core = if let Some((core, serial)) = recovered {
        refuse_new_pair(&core)?;
        check_kind(config, &core)?;
        journal.open_bases(&base_dir)?;
        crate::restore::finish(&config.wal_dir, &Failpoints::new(false))?;
        let bytes = postcard::to_allocvec(&Record::<WalRecord>::Incarnation(serial))?;
        journal.bytes += (HEADER_LEN + bytes.len()) as u64;
        wal.append_group(&[bytes])
            .context("reserve node incarnation")?;
        // the hello says what was read here, and a process that ended before its sync can have written it
        wal.make_durable().context("sync the log at the start")?;
        journal.header.incarnation = serial;
        core
    } else {
        journal.header.uid = random_u64()?;
        journal.header.list = Some(cfg.base.current.clone());
        // peers can still have entries from a previous life of a wiped log
        journal.header.incarnation = random_u64()? & (u64::MAX >> 1);
        let core = Core::new(core_config(config, journal.header.uid));
        refuse_new_pair(&core)?;
        journal.rotate(&mut wal, config, core.checkpoint(), &Failpoints::new(false))?;
        journal.open_bases(&base_dir)?;
        core
    };
    Ok((wal, core, journal))
}

/// of the records behind its group
const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

impl Journal {
    /// between batches, when the actor has written every record of the last drain
    pub(super) fn after_batch(
        &mut self,
        wal: &mut Wal,
        config: &Config,
        core: &Core,
        points: &Failpoints,
    ) -> Result<()> {
        if self.bytes < SEGMENT_BYTES {
            // one in a batch: each takes a sync, and the peers wait for the actor meanwhile
            return match self.removes() {
                true => self.remove_one(wal, points),
                false => Ok(()),
            };
        }
        let began = std::time::Instant::now();
        let seq = wal.next_seq();
        self.rotate(wal, config, core.checkpoint(), points)?;
        tracing::info!(
            event = "wal_rotation",
            seq,
            elapsed_ms = began.elapsed().as_millis() as u64,
            "WAL rotated"
        );
        Ok(())
    }
}

/// a batch that is in the log and not synced yet
#[must_use]
pub(super) struct Written {
    votes: u64,
    bytes: u64,
    force: bool,
}

impl Written {
    /// a learned fact alone can wait for the next sync. what a hello says of this log, and what this log
    /// knows of the one of a peer, cannot, whatever `fsync` is (a12)
    fn sync(&self, wal: &mut Wal) -> io::Result<()> {
        if self.force {
            wal.make_durable()
        } else if self.votes > 0 {
            // under `never` nothing counts as unsynced
            wal.sync_older_than(Duration::ZERO)
        } else {
            Ok(())
        }
    }
}

fn write<'a>(
    wal: &mut Wal,
    records: impl IntoIterator<Item = Record<&'a WalRecord>>,
) -> Result<(u64, u64)> {
    let written = append(wal, records)?;
    written.sync(wal)?;
    Ok((written.votes, written.bytes))
}

fn append<'a>(
    wal: &mut Wal,
    records: impl IntoIterator<Item = Record<&'a WalRecord>>,
) -> Result<Written> {
    let mut votes = 0;
    let mut bytes = 0;
    let mut force = false;
    let mut frames = Vec::new();
    for record in records {
        if let Record::Core(r) = &record {
            votes += u64::from(!r.learned());
        }
        force |= matches!(
            record,
            Record::Core(WalRecord::Base { .. } | WalRecord::Joined { .. } | WalRecord::Born)
                | Record::Install { .. }
                | Record::Lineage(_)
                | Record::Peer(_)
        );
        let frame = postcard::to_allocvec(&record)?;
        bytes += (HEADER_LEN + frame.len()) as u64;
        frames.push(frame);
    }
    wal.append_unsynced(&frames)?;
    Ok(Written {
        votes,
        bytes,
        force,
    })
}

fn batch(output: &[Output]) -> impl Iterator<Item = Record<&WalRecord>> {
    output.iter().filter_map(|o| match o {
        Output::Persist(r) => Some(Record::Core(r)),
        Output::Remember(r) => Some(Record::Peer(r.clone())),
        Output::Lineage(lineage) => Some(Record::Lineage(*lineage)),
        _ => None,
    })
}

impl Journal {
    pub(super) fn commit(
        &mut self,
        wal: &mut Wal,
        config: &Config,
        output: &[Output],
        points: &Failpoints,
    ) -> Result<u64> {
        let written = self.write(wal, output)?;
        self.sync(wal, config, output, points, &written)
    }

    /// the records of a batch, which outlive this process from here on. `sync` has to follow
    pub(super) fn write(&mut self, wal: &mut Wal, output: &[Output]) -> Result<Written> {
        let written = append(wal, batch(output)).context("persist core output batch")?;
        self.bytes += written.bytes;
        Ok(written)
    }

    /// the sync that this batch needs, and what counts only behind it. returns the votes
    pub(super) fn sync(
        &mut self,
        wal: &mut Wal,
        config: &Config,
        output: &[Output],
        points: &Failpoints,
        written: &Written,
    ) -> Result<u64> {
        written.sync(wal).context("sync core output batch")?;
        for effect in output {
            if let Output::Lineage(value) = effect {
                self.header.lineage = Some(*value);
            }
            if let Output::Remember(r) = effect {
                self.header.mark(r.clone());
            }
            if let Output::Persist(r) = effect {
                self.observe(config, r);
                if let WalRecord::Base { base, .. } = r {
                    points.hit(Failpoint::AfterBaseSync);
                    self.cut_to(*base);
                }
            }
        }
        Ok(written.votes)
    }
}

// fixtures that append to an offline WAL without a running actor
#[cfg(test)]
pub(super) fn persist(wal: &mut Wal, output: &[Output]) -> Result<u64> {
    Ok(write(wal, batch(output))?.0)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::wal::tests::until_free;

    /// the records of a segment behind its group, each with its name and its last byte
    pub(crate) fn ends_of(segment: &[u8]) -> Vec<(String, usize)> {
        let (mut at, mut ends) = (0, Vec::new());
        while let Some(header) = segment.get(at..at + HEADER_LEN) {
            let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
            let payload = &segment[at + HEADER_LEN..at + HEADER_LEN + len];
            at += HEADER_LEN + len;
            let name = match postcard::from_bytes(payload).unwrap() {
                Record::Core(record) => {
                    let record: WalRecord = record;
                    format!("{record:?}")
                }
                Record::Peer(record) => format!("{record:?}"),
                record => format!("{record:?}"),
            };
            let name = name.split(|c: char| !c.is_alphabetic()).next().unwrap();
            ends.push((name.to_owned(), at));
        }
        let group = ends.iter().position(|(name, _)| name == "SegmentEnd");
        ends.split_off(group.unwrap() + 1)
    }

    pub(super) mod segments;

    thread_local! {
        /// `open` does not compare the groups
        pub(super) static AS_IN_RELEASE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    pub(super) fn config(dir: &tempfile::TempDir) -> Config {
        Config::parse(&format!(
            r#"
cluster_name = "test"
node_id = 0
client_addr = "127.0.0.1:7000"
peer_addr = "127.0.0.1:7100"
backend_addr = "127.0.0.1:6380"
wal_dir = {:?}
[[members]]
id = 0
addr = "127.0.0.1:7100"
[[members]]
id = 1
addr = "127.0.0.1:7101"
[[members]]
id = 2
addr = "127.0.0.1:7102"
"#,
            dir.path().to_str().unwrap(),
        ))
        .unwrap()
    }

    #[test]
    fn the_genesis_digest_ignores_order_and_addresses() {
        let digest = 0xc510_1ea8_9a3c_b666;
        for ids in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut file = String::from(
                "node_id = 1\ncluster_name = \"test\"\nclient_addr = \"a:1\"\npeer_addr = \"a:2\"\n\
                 backend_addr = \"a:3\"\nwal_dir = \"w\"\npeer_addrs = { 0 = \"other:1\" }\n",
            );
            for id in ids {
                file += &format!("[[members]]\nid = {id}\naddr = \"host-{id}:2\"\n");
            }
            let config = Config::parse(&file).unwrap();
            let genesis = core_config(&config, 7).base.current;
            assert_eq!(genesis.digest(), digest);
        }
        let mut state = ConfigState::genesis(3);
        state.members[2].addr = "changed:1".into();
        assert_eq!(state.digest(), digest);
        state.members[2].kind = valkeyraft_proto::Kind::Arbiter;
        assert_ne!(state.digest(), digest);
        // ids can have gaps
        let dir = tempfile::tempdir().unwrap();
        let mut gaps = config(&dir);
        (gaps.node_id, gaps.peers[0].id, gaps.peers[1].id) = (7, 300, 0);
        let genesis = core_config(&gaps, 7).base.current;
        assert_eq!(genesis, ConfigState::first([0, 7, 300]));
        assert_ne!(genesis.digest(), digest);
        drop(open(&gaps, &Status::new(&gaps)).unwrap());
        until_free(&gaps.wal_dir);
        let (_, core, _) = open(&gaps, &Status::new(&gaps)).unwrap();
        assert_eq!(core.table(), (&genesis, None));
        assert_eq!(
            core.participants(),
            [(0, String::new()), (300, String::new())]
        );
    }

    #[test]
    fn restart_increments_the_durable_incarnation_and_replays_core_records() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir);
        let (mut wal, core, journal) = open(&config, &Status::new(&config)).unwrap();
        let identity = journal.header;
        assert_eq!(identity.votes, 0);
        assert_eq!(core.cursor(), 0);
        assert!(!core.life().joined);
        let record = WalRecord::joined(19, 7);
        let syncs = wal.syncs();
        assert_eq!(
            persist(
                &mut wal,
                &[Output::Lineage([1; 16]), Output::Persist(record.clone())]
            )
            .unwrap(),
            1
        );
        assert_eq!(wal.syncs(), syncs + 1);
        // a batch of learned records only is written without a sync and crosses no boundary
        let learned = WalRecord::Decided { values: Vec::new() };
        assert_eq!(
            persist(&mut wal, &[Output::Persist(learned.clone())]).unwrap(),
            0
        );
        assert_eq!(wal.syncs(), syncs + 1);
        drop(wal);
        until_free(&config.wal_dir);
        let (wal, core, journal) = open(&config, &Status::new(&config)).unwrap();
        let recovered = journal.header;
        assert_eq!(
            (recovered.uid, recovered.lineage, recovered.votes),
            (identity.uid, Some([1; 16]), 1)
        );
        assert!(core.life().joined);
        assert_eq!(core.fence(), Some(19));
        drop(wal);
        segments::read_only_segment(&config, &[record, learned]).unwrap();
        assert_eq!(recovered.incarnation, identity.incarnation + 1);
    }

    /// a log of an earlier format is refused at open by its number
    #[test]
    fn refuses_a_log_of_an_earlier_format() {
        for old in 2..FORMAT {
            let error = refused(&[Record::Format(old)]);
            let named = format!("node WAL has format {old}, this build reads format 8");
            assert!(error.ends_with(&named), "{error}");
        }
    }

    /// the error of `open` on a log with these records
    fn refused(log: &[Record<WalRecord>]) -> String {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir);
        let mut wal = Wal::open(&config.wal_dir, config.fsync, |_| Ok(())).unwrap();
        let log: Vec<_> = log
            .iter()
            .map(|r| postcard::to_allocvec(r).unwrap())
            .collect();
        wal.append_group(&log).unwrap();
        drop(wal);
        until_free(&config.wal_dir);
        format!("{:#}", open(&config, &Status::new(&config)).err().unwrap())
    }

    pub(in crate::node) fn seed_identity(config: &Config) {
        seed_list(config, first_state(config));
    }

    /// a new log with this first list
    pub(super) fn seed_list(config: &Config, list: ConfigState) {
        let mut wal = Wal::open(&config.wal_dir, config.fsync, |_| Ok(())).unwrap();
        let mut cfg = core_config(config, 7);
        cfg.base.current = list.clone();
        let header = Header {
            uid: 7,
            list: Some(list),
            ..Default::default()
        };
        let frames = header
            .encode(config, 0, Core::new(cfg).checkpoint())
            .unwrap();
        wal.append_group(&frames).unwrap();
        drop(wal);
        until_free(&config.wal_dir);
    }

    fn rejects_tail(record: Record<WalRecord>, name: &str) {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir);
        let (mut wal, ..) = open(&config, &Status::new(&config)).unwrap();
        wal.append_group(&[postcard::to_allocvec(&record).unwrap()])
            .unwrap();
        drop(wal);
        until_free(&config.wal_dir);
        let error = format!("{:#}", open(&config, &Status::new(&config)).err().unwrap());
        assert!(
            error.contains("cannot serve") && error.contains(name),
            "{error}"
        );
    }

    fn identity() -> Record<WalRecord> {
        Record::Identity {
            cluster_name: "test".into(),
            node_id: 0,
            uid: 7,
            first: Some(ConfigState::genesis(3)),
            profile: valkeyraft_backend::PROFILE.into(),
        }
    }

    #[test]
    fn foreign_identity_is_refused_before_the_following_record() {
        for field in ["cluster", "node", "genesis", "profile"] {
            let mut record = identity();
            let Record::Identity {
                cluster_name,
                node_id,
                first,
                profile,
                ..
            } = &mut record
            else {
                unreachable!()
            };
            match field {
                "cluster" => *cluster_name = "other".into(),
                "node" => *node_id = 1,
                "genesis" => *first = Some(ConfigState::genesis(5)),
                _ => *profile = "other-profile".into(),
            }
            let message = refused(&[Record::Format(FORMAT), record, Record::Level(2)]);
            assert!(
                message.contains("WAL Identity") && message.contains(field),
                "{message}"
            );
        }
    }

    #[test]
    fn a_start_names_each_first_member_that_differs() {
        let mut arbiter = ConfigState::genesis(3);
        arbiter.members[2].kind = valkeyraft_proto::Kind::Arbiter;
        for (list, named) in [
            (
                ConfigState::first([0, 1]),
                "node 2 is only in the node file",
            ),
            (
                ConfigState::first([0, 1, 2, 5]),
                "node 5 is only in the WAL",
            ),
            (
                ConfigState::first([0, 1, 5]),
                "node 2 is only in the node file, node 5 is only in the WAL",
            ),
            (
                arbiter,
                "node 2 is an arbiter in the WAL and a member in the node file",
            ),
            (
                ConfigState::genesis(0),
                "node 0 is only in the node file, node 1 is only in the node file, node 2 is only in the node file",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let config = config(&dir);
            seed_list(&config, list);
            let error = open(&config, &Status::new(&config)).err().expect(named);
            let error = format!("{error:#}");
            assert!(
                error.contains("WAL Identity") && error.contains(&format!("genesis: {named}. Use")),
                "{error}"
            );
        }
    }

    #[test]
    fn a_format_without_an_identity_cannot_claim_an_existing_incarnation() {
        let error = refused(&[Record::Format(FORMAT), Record::Incarnation(7)]);
        assert!(error.contains("no Identity after Format"), "{error}");
    }

    #[test]
    fn newer_wal_level_names_both_limits() {
        let error = refused(&[Record::Format(FORMAT), identity(), Record::Level(2)]);
        assert!(
            error.contains("WAL level 2, build maximum level 1"),
            "{error}"
        );
    }

    #[test]
    fn recovery_of_each_prefix_of_the_first_join() {
        for prefix in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let config = config(&dir);
            let (mut wal, ..) = open(&config, &Status::new(&config)).unwrap();
            // the initial group is atomic. only the tail can tear during a join
            if prefix >= 1 {
                wal.append_group(&[
                    postcard::to_allocvec(&Record::<WalRecord>::Lineage([9; 16])).unwrap(),
                ])
                .unwrap();
            }
            if prefix == 3 {
                persist(&mut wal, &[Output::Persist(WalRecord::joined(4, 1))]).unwrap();
            }
            drop(wal);
            until_free(&config.wal_dir);
            if prefix == 1 {
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(config.wal_dir.join(crate::wal::WAL_NAME))
                    .unwrap();
                file.set_len(file.metadata().unwrap().len() - 1).unwrap();
            }
            let (_, core, journal) = open(&config, &Status::new(&config)).unwrap();
            assert_eq!(journal.header.lineage, (prefix >= 2).then_some([9; 16]));
            assert_eq!(core.life().joined, prefix == 3);
        }
    }

    fn head() -> Checkpoint {
        Checkpoint {
            base: 1,
            base_t_eff: Some(12),
            cursor: 2,
            max_round: 3,
            revoked_to: vec![4, 5],
            next_own: 6,
            noop_from: 7,
            reserved: 8,
            max_accepted: Some(9),
            max_seen: Some(10),
            born: true,
        }
    }

    /// pin the bytes of each record and refuse the ones without a rule
    #[test]
    fn records_keep_their_bytes_and_unknown_shapes_are_refused() {
        let records = [
            (
                Record::Identity {
                    cluster_name: "c".into(),
                    node_id: 1,
                    uid: 2,
                    first: Some(ConfigState::genesis(1)),
                    profile: "p".into(),
                },
                "Identity",
                "03016301020100000000808001010100000100000170",
            ),
            (
                Record::Lineage([7; 16]),
                "Lineage",
                "0407070707070707070707070707070707",
            ),
            (Record::Level(1), "Level", "0501"),
            (
                Record::Peer(PeerRecord::RolledBack {
                    peer: 1,
                    why: Why::Votes { had: 2, seen: 3 },
                }),
                "RolledBack",
                "060301000203",
            ),
            (
                Record::Peer(PeerRecord::Said {
                    peer: 1,
                    uid: 2,
                    born: true,
                }),
                "Said",
                "0601010201",
            ),
            (
                Record::Peer(PeerRecord::Lost { peer: 1, named: 2 }),
                "Lost",
                "06020102",
            ),
            (
                Record::Segment {
                    seq: 1,
                    incarnation: 2,
                    last_issued: 3,
                    votes: 4,
                    install: Some((5, [6; 32])),
                    head: head(),
                },
                "Segment",
                "07010203040105060606060606060606060606060606060606060606060606060606060606060601010c02030204050607080109010a01",
            ),
            (
                Record::Configs(vec![ConfigState::genesis(1)]),
                "Configs",
                "08010000000080800101010000010000",
            ),
            (
                Record::Open(vec![WalRecord::joined(1, 2)]),
                "Open",
                "0901050102",
            ),
            (
                Record::SegmentEnd {
                    configs: 1,
                    opens: 2,
                },
                "SegmentEnd",
                "0a0102",
            ),
            (
                Record::Install {
                    next: 1,
                    sha256: [2; 32],
                },
                "Install",
                "0b010202020202020202020202020202020202020202020202020202020202020202",
            ),
            (
                Record::Core(WalRecord::Recovery(valkeyraft_core::config::Recovery {
                    old: [1; 16],
                    next: 2,
                    uid: 3,
                    origin: [4; 16],
                })),
                "WalRecord::Recovery",
                "000c01010101010101010101010101010101020304040404040404040404040404040404",
            ),
            // the tail refuses it. only a group may hold one
            (
                Record::Core(WalRecord::Named {
                    slot: 1,
                    ballot: Ballot { round: 2, node: 3 },
                    own: false,
                }),
                "WalRecord::Named",
                "000a01020300",
            ),
        ];
        for (record, name, bytes) in records {
            let encoded = postcard::to_allocvec(&record).unwrap();
            let hex: String = encoded.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(hex, bytes, "{name}");
            let decode = |bytes: &[u8]| {
                postcard::take_from_bytes::<Record<WalRecord>>(bytes)
                    .map(|(record, rest)| (postcard::to_allocvec(&record).unwrap(), rest.len()))
            };
            assert_eq!(decode(&encoded), Ok((encoded.clone(), 0)), "{name}");
            for at in 0..encoded.len() {
                assert!(decode(&encoded[..at]).is_err());
                let mut changed = encoded.clone();
                for byte in 0..=u8::MAX {
                    changed[at] = byte;
                    let _ = decode(&changed);
                }
                // a length that no memory holds
                changed.splice(at..=at, [&[0xff; 8][..], &[0x0f]].concat());
                let _ = decode(&changed);
            }
            if matches!(record, Record::Core(ref r) if !matches!(r, WalRecord::Recovery(_))) {
                rejects_tail(record, name);
            }
        }
    }

    /// a log written before the format record (or in another format) is refused with a clear
    /// error, before any of its entries is decoded, and is left as it is
    #[test]
    fn refuses_a_log_of_another_format() {
        for first in [
            Record::<WalRecord>::Incarnation(7),
            Record::Format(FORMAT - 1),
            Record::Format(FORMAT + 1),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let config = config(&dir);
            let mut wal = Wal::open(&config.wal_dir, config.fsync, |_| Ok(())).unwrap();
            let first = postcard::to_allocvec(&first).unwrap();
            // an undecodable record after it stands for an entry of the older encoding
            wal.append_group(&[first.as_slice(), b"\xff\xff"]).unwrap();
            drop(wal);
            until_free(&config.wal_dir);
            let error = format!("{:#}", open(&config, &Status::new(&config)).err().unwrap());
            assert!(error.contains(&format!("format {FORMAT}")), "{error}");
            until_free(&config.wal_dir);
            let mut kept = Vec::new();
            drop(
                Wal::open(&config.wal_dir, config.fsync, |r| {
                    kept.push(r.to_vec());
                    Ok(())
                })
                .unwrap(),
            );
            assert_eq!(kept, [first, b"\xff\xff".to_vec()]);
        }
    }
}
