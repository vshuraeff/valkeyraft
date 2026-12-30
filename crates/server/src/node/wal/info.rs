//! `valkeyraft wal-info`: what the log in a directory says, read by the reader of a start and by nothing
//! else. it writes nothing. a no that would be wrong for a part of the log is shown as unknown

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::path::{Path, PathBuf};

use valkeyraft_core::config::{Birth, First};
use valkeyraft_proto::Kind;

use super::*;
use crate::api::CoreLog;
use crate::basefile::{BaseMeta, Sha256Value};
use crate::store::{
    expected,
    open::{Place, has_all, place},
};
use crate::wal;

/// the reader compares the Identity with a node file. there is none here, so each segment is compared with the
/// first Identity of the log
const NO_FILE: &str = r#"
cluster_name = "unread"
node_id = 0
client_addr = "unused:1"
peer_addr = "unused:2"
backend_addr = "unused:3"
wal_dir = "unused"
join = true
"#;

/// how far the reader came, and what it knows by then
struct Reading {
    config: Config,
    cfg: CoreConfig,
    replay: Replay,
    /// the record that the recovery refuses, and why
    refused: Option<String>,
    identity: Option<Record<WalRecord>>,
    /// `Lost` or `RolledBack`
    ended: Option<PeerRecord>,
    joined: Option<WalRecord>,
    core: Option<Core>,
}

impl Reading {
    fn new() -> Self {
        // until the Identity is read. the reader compares nothing before it
        let config = Config::parse(NO_FILE).expect("a good node file");
        Self {
            cfg: core_config(&config, 0),
            config,
            replay: Replay {
                compares: true,
                ..Replay::default()
            },
            refused: None,
            identity: None,
            ended: None,
            joined: None,
            core: None,
        }
    }

    fn read(&mut self, dir: &Path, segments: &[(u64, u64)]) -> io::Result<Option<wal::Torn>> {
        wal::read_log(dir, segments, |seq, bytes, last| {
            self.visit(seq, bytes, last)
                .map_err(|e| io::Error::other(format!("{e:#}")))
        })
        .map_err(|e| self.refused.take().map_or(e, io::Error::other))
    }

    fn visit(&mut self, seq: u64, bytes: Option<&[u8]>, last: bool) -> Result<()> {
        // the reader has to check the Format first
        if let Some(bytes) = bytes
            && self.replay.place.is_some()
        {
            self.notice(bytes)?;
        }
        self.replay.frame(&self.config, &self.cfg, seq, bytes)?;
        if last {
            self.joined = last_joined(&self.replay.records).cloned();
            let recovered = self.replay.recover(&self.config);
            if let Err(error) = &recovered {
                self.refused = error.downcast_ref().map(BadRecord::to_string);
            }
            self.core = Some(recovered?.0);
        }
        Ok(())
    }

    /// the two records that have to be shown also when the reader refuses the log because of them
    fn notice(&mut self, bytes: &[u8]) -> Result<()> {
        // no record of the two is longer, and an entry can be large
        const LONGEST: usize = 1024;
        if bytes.len() > LONGEST {
            return Ok(());
        }
        let Ok(record) = postcard::from_bytes::<Record<WalRecord>>(bytes) else {
            return Ok(());
        };
        match &record {
            Record::Peer(stop @ (PeerRecord::RolledBack { .. } | PeerRecord::Lost { .. })) => {
                self.ended = Some(stop.clone());
            }
            Record::Identity {
                cluster_name,
                node_id,
                first,
                ..
            } if self.identity.is_none() => {
                self.config.cluster_name.clone_from(cluster_name);
                self.config.node_id = *node_id;
                self.cfg = core_config(&self.config, 0);
                if let Some(first) = first {
                    self.cfg.base.current = first.clone();
                }
                self.identity = Some(record);
                // the core panics on such a list
                let checked = self.cfg.check().map_err(anyhow::Error::msg);
                checked.context("the first members of the Identity are no first list")?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn last_joined(records: &[WalRecord]) -> Option<&WalRecord> {
    let joined = |r: &&WalRecord| matches!(r, WalRecord::Joined { .. });
    records.iter().rev().find(joined)
}

/// what a stopped log says of a file: the slots that the file lacks and whether no write is among them, then
/// whether an open with an empty backend could build from it, by the judgement of that open, which knows its name
/// too. no file: the same of the log alone. `wal`: with the `base_dir` of its node, if it has its own
pub(crate) fn check_backup(
    wal: (&Path, Option<&Path>),
    file: Option<(&BaseMeta, Sha256Value)>,
) -> (Result<(String, bool)>, String) {
    match read_stopped(wal, file.map_or(0, |(meta, _)| meta.next)) {
        Ok((reading, core, slots)) => {
            let base = as_base(&reading, &core, file);
            let covers = match file {
                Some((meta, _)) => covers(&reading.config, &core, meta, &slots),
                None => Ok((String::new(), base.is_ok())),
            };
            (covers, base.unwrap_or_else(|why| format!("no, {why}")))
        }
        Err(error) => {
            let word = format!("no, the log: {error:#}");
            (Err(error), word)
        }
    }
}

fn as_base(
    reading: &Reading,
    core: &Core,
    file: Option<(&BaseMeta, Sha256Value)>,
) -> Result<String, String> {
    // an open reads the list first, also when it needs no file
    let dir = reading.config.base_dir();
    if !dir.is_dir() {
        // an arbiter never has one
        return Err(format!("this node has no base_dir {}", dir.display()));
    }
    let refused = BaseDir::refused_in(&dir)
        .map_err(|error| format!("the list of refused files cannot be read: {error}"))?;
    let last = file.and_then(|(meta, _)| meta.next.checked_sub(1));
    let stamp = last.and_then(|slot| Some((slot, core.stamp_at(slot)?)));
    let log = CoreLog {
        base: core.base(),
        base_t_eff: core.base_t_eff(),
        cursor: core.cursor(),
        at: stamp.into_iter().collect(),
        bases: None,
    };
    let begins = format!("the log begins at slot {}", log.base);
    let Some((meta, sha256)) = file else {
        return if has_all(&log) {
            Ok("yes, the whole log".into())
        } else {
            Err(begins)
        };
    };
    if refused.contains(&sha256) {
        return Err("this node refused it before".into());
    }
    let journal = &reading.replay.journal;
    let lineage = journal
        .header
        .lineage
        .ok_or("the log: it has no lineage yet")?;
    let (prior, restored) = journal.earlier();
    let good = expected(&reading.config, lineage).check_local(meta, &prior, restored);
    good.map_err(|why| format!("this file: {why}"))?;
    match (place(&log, &meta.into()), meta.needed_from) {
        (Place::Good, None) => Ok("yes, trusted".into()),
        (Place::Good, Some(slot)) => Ok(format!("yes, not trusted from slot {slot}")),
        (Place::Outside, _) if meta.next < log.base => Err(begins + ", above the file"),
        (Place::Outside, _) => Err(format!(
            "the log ends at slot {}, below the file",
            log.cursor
        )),
        (Place::OtherHistory, _) => {
            Err("this file: the log has another t_eff at its last slot".into())
        }
    }
}

/// writes, reaps and barriers
type Slots = [BTreeSet<Slot>; 3];

/// a log that a start would read, and its slots at or above `from`. an earlier accept counts even if a different
/// value won later. count a slot only once in each class, including when the same value was both accepted and decided.
fn read_stopped(
    (dir, base_dir): (&Path, Option<&Path>),
    from: Slot,
) -> Result<(Reading, Core, Slots)> {
    use valkeyraft_proto::EntryKind;

    let _lock = wal::lock_stopped(dir).context("cannot lock the stopped WAL")?;
    let segments = wal::segments_of(dir)?;
    let mut reading = Reading::new();
    reading.config.wal_dir = dir.to_owned();
    reading.config.lifecycle.base_dir = base_dir.map(Path::to_owned);
    let [mut writes, mut reaps, mut barriers] = Slots::default();
    let torn = wal::read_log(dir, &segments, |seq, bytes, last| {
        // the last visit gives the records to the core, which can discard an old accept.
        if last {
            for record in &reading.replay.records {
                let values = match record {
                    WalRecord::Accept { values, .. } | WalRecord::Decided { values } => values,
                    _ => continue,
                };
                for (slot, value) in values {
                    if *slot < from {
                        continue;
                    }
                    let slots = match value {
                        Value::Noop => continue,
                        Value::Entry(e) if e.kind == EntryKind::Reap => &mut reaps,
                        Value::Entry(e) if e.kind == EntryKind::Barrier => &mut barriers,
                        _ => &mut writes,
                    };
                    slots.insert(*slot);
                }
            }
        }
        reading.visit(seq, bytes, last).map_err(io::Error::other)
    })?;
    if let Some(torn) = torn {
        ensure!(
            !torn.hides_record,
            "damage before a whole record. Do not start this node"
        );
        bail!("the WAL has a torn end. Start the node normally once, stop it and check again");
    }
    let core = reading.core.take().context("no WAL")?;
    ensure!(
        core.stopped().is_none(),
        "a lost or rolled back WAL cannot prove coverage"
    );
    Ok((reading, core, [writes, reaps, barriers]))
}

fn covers(config: &Config, core: &Core, meta: &BaseMeta, slots: &Slots) -> Result<(String, bool)> {
    ensure!(
        config.cluster_name == meta.cluster_name && core.life().lineage == Some(meta.lineage),
        "the backup and WAL have different clusters or lineages"
    );
    ensure!(
        core.base() <= meta.next,
        "WAL base {} above backup slot {}",
        core.base(),
        meta.next
    );
    let mut report = String::new();
    for (name, slots) in ["writes", "reaps", "barriers"].into_iter().zip(slots) {
        write!(report, "wal_{name}: {}", slots.len())?;
        if let (Some(first), Some(last)) = (slots.first(), slots.last()) {
            write!(report, " first {first} last {last}")?;
        }
        report.push('\n');
    }
    Ok((report, slots[0].is_empty()))
}

/// whether the log in `dir` can open, and the text for the operator
pub fn wal_info(dir: &Path) -> (bool, String) {
    let mut reading = Reading::new();
    let mut segments = Vec::new();
    let before = wal::held(dir);
    let read = wal::segments_of(dir).and_then(|found| {
        segments = found;
        reading.read(dir, &segments)
    });
    // a node that started meanwhile counts too
    let held = [before, wal::held(dir)];
    let runs = held.iter().any(|held| matches!(held, Ok(Some(true))));
    let stopped = held
        .iter()
        .all(|held| matches!(held, Ok(Some(false) | None)));

    let mut text = String::new();
    let mut say = |name: &str, value: String| {
        // a name in a log is text of somebody else, and one line is one fact
        let value = crate::shown(value);
        writeln!(text, "{name}: {value}").expect("a string takes it");
    };
    say(
        "node",
        match &held {
            _ if runs => "runs and writes this log".into(),
            [Err(error), _] | [_, Err(error)] => {
                format!("unknown, the lock cannot be read: {error}")
            }
            [Ok(None), _] | [_, Ok(None)] => "none runs here, and the log has no lock file".into(),
            _ => "none runs here".into(),
        },
    );
    // what is not there is known only from a log that was read to its end and that nobody writes. an open
    // can cut a whole record after damage
    let unproved = match &read {
        Err(_) => Some("the log was not read to its end"),
        Ok(_) if segments.is_empty() => Some("there is no log"),
        Ok(Some(torn)) if torn.hides_record => Some("a whole record comes after damage"),
        Ok(_) if !stopped => Some("none yet, but a node can write this log now"),
        Ok(_) => None,
    };
    reading.tell(unproved, &mut say);

    let bytes: u64 = segments.iter().map(|(_, len)| len).sum();
    say("segments", format!("{}, {bytes} bytes", segments.len()));
    for (seq, len) in &segments {
        say(&format!("segment {seq:016x}"), format!("{len} bytes"));
    }
    // the error names the file
    let place = reading.replay.place;
    let place = place.map_or(String::new(), |place| format!("{place}: "));
    let (opens, word) = match read {
        Err(error) if runs => (
            false,
            format!("unknown, because the node runs. ask again, or stop it first. {place}{error}"),
        ),
        Err(error) => (false, format!("no, {place}{error}")),
        Ok(_) if segments.is_empty() => {
            let why = match crate::restore::pending(dir) {
                Ok(true) => crate::restore::UNFINISHED.to_owned(),
                Ok(false) => "there is no log. a start makes a new one".into(),
                Err(error) => format!("cannot check the restore mark: {error}"),
            };
            (false, format!("no, {why}"))
        }
        Ok(None) => (true, "yes".into()),
        Ok(Some(torn)) if runs => (
            true,
            format!(
                "yes. the last {} bytes are a record that the node still writes",
                torn.bytes
            ),
        ),
        Ok(Some(torn)) => {
            let mut word = format!(
                "yes. a start cuts the last {} bytes, from byte {} of segment {:016x} on, which are no \
                 whole record",
                torn.bytes,
                torn.offset,
                segments.last().map_or(0, |(seq, _)| *seq)
            );
            if torn.hides_record {
                word += ". a whole record comes after them: it is lost with them, and a start with fsync = \
                         \"never\" refuses this log";
            }
            (true, word)
        }
    };
    say("can_open", word);
    if opens {
        let others = "the node file, base_dir, the rights of the node to write, the free space of the volume, \
                      and the files beside the log";
        say("not checked", others.into());
    }
    (opens, text)
}

impl Reading {
    /// the facts of the log. `unproved` is why a fact that is not there can still be missed
    fn tell(&self, unproved: Option<&str>, say: &mut impl FnMut(&str, String)) {
        let absent = |word: &str| match unproved {
            Some(why) => format!("unknown, {why}"),
            None => word.to_owned(),
        };
        if let Some(Record::Identity {
            cluster_name,
            node_id,
            uid,
            first,
            profile,
        }) = &self.identity
        {
            say("cluster_name", cluster_name.clone());
            say("node_id", node_id.to_string());
            let restored = self.replay.journal.header.first.as_ref();
            let first = restored.map(|(state, _)| state).or(first.as_ref());
            let (nodes, list) = match first.map(|first| &first.members[..]) {
                None => ("unknown".into(), "unknown".into()),
                Some([]) => (
                    "unknown".into(),
                    "none, this node joined a running cluster".into(),
                ),
                Some(members) => {
                    let shown = members.iter().map(|m| match m.kind {
                        Kind::Data => m.id.to_string(),
                        Kind::Arbiter => format!("{} (arbiter)", m.id),
                    });
                    let list = shown.collect::<Vec<_>>().join(", ");
                    (members.len().to_string(), list)
                }
            };
            say("nodes", nodes);
            say("first members", list);
            say("uid", format!("{uid:016x}"));
            say("profile", profile.clone());
        } else {
            say("identity", "unknown".into());
        }
        let header = &self.replay.journal.header;
        let lineage = header.lineage.map(u128::from_be_bytes);
        let lineage = lineage.map(|value| format!("{value:032x}"));
        say("lineage", lineage.unwrap_or_else(|| absent("none")));
        if let Some(history) = &header.history {
            say("recovery", format!("slot {}", history.next));
            say(
                "old nodes",
                "first_state means the initial states differ. An earlier check can refuse the id with unknown_id. Keep the old nodes stopped.".into(),
            );
        }
        let level = header.level.map(|level| level.to_string());
        say("level", level.unwrap_or_else(|| absent("none")));
        let rolled_back = match &self.ended {
            Some(PeerRecord::RolledBack {
                peer,
                why: Why::Votes { had, seen },
            }) => {
                format!("node {peer} refused this log with {had} votes, it had heard of {seen}")
            }
            Some(PeerRecord::RolledBack { peer, why }) => format!("node {peer}: {why}"),
            _ => absent("none"),
        };
        say("rolled_back", rolled_back);
        let lost = match &self.ended {
            Some(PeerRecord::Lost { peer, named }) => {
                format!("node {peer} names uid {named:016x} for this id")
            }
            _ => absent("none"),
        };
        say("lost", lost);

        let mut marks = header.peers();
        let birth = marks.find_map(|record| match record {
            PeerRecord::Birth(birth) => Some(birth),
            _ => None,
        });
        let first = |first: &First| {
            let origin = first.origin.map(u128::from_be_bytes);
            let origin = origin.map_or("none".into(), |origin| format!("{origin:032x}"));
            let (epoch, start, digest) = (first.epoch, first.start, first.digest);
            format!("epoch {epoch} at slot {start}, digest {digest:016x}, origin {origin}")
        };
        let read = self.core.as_ref();
        let own = read.and_then(|core| core.life().first);
        let own = birth.as_ref().map(|birth| birth.first).or(own);
        say("first", own.as_ref().map_or("unknown".into(), first));
        let listed = birth.map(|birth| {
            let uids = crate::node::lives::uids(&birth);
            format!("{}; {uids}", first(&birth.first))
        });
        say("birth", listed.unwrap_or_else(|| absent("none")));
        let voters = read.map(|core| {
            let (now, next) = core.table();
            let ids: Vec<_> = next
                .unwrap_or(now)
                .members
                .iter()
                .map(|m| m.id.to_string())
                .collect();
            say("members", ids.join(", "));
            let voters = now
                .voters()
                .chain(next.into_iter().flat_map(ConfigState::voters));
            let named: BTreeMap<_, _> = voters.map(|m| (m.id, core.named_uid(m.id))).collect();
            let shown = named.into_iter().map(|(id, uid)| match uid {
                Some(uid) => format!("{id}={uid:016x}"),
                None => format!("{id}=not named"),
            });
            shown.collect::<Vec<_>>().join(", ")
        });
        say("voters", voters.unwrap_or_else(|| "unknown".into()));

        // the recovery takes the records, and a log that was not read to its end still has them
        let joined = self.joined.as_ref();
        let joined = joined.or_else(|| last_joined(&self.replay.records));
        let joined = match joined {
            Some(WalRecord::Joined { fence, round }) => format!("fence {fence}, round {round}"),
            _ => absent("none"),
        };
        say("joined", joined);
        // a log that was not read to its end still has its records
        let mut records = self.replay.records.iter();
        let born = self.replay.journal.born || records.any(|r| matches!(r, WalRecord::Born));
        say("born", if born { "yes".into() } else { absent("no") });
        let said = header.peers().filter_map(|record| match record {
            PeerRecord::Said { peer, born, .. } => {
                Some(format!("{peer}={}", if born { "born" } else { "joined" }))
            }
            _ => None,
        });
        let said = said.collect::<Vec<_>>().join(", ");
        say(
            "said",
            if said.is_empty() {
                absent("none")
            } else {
                said
            },
        );
        for (name, value) in [
            ("votes", read.map(|_| header.votes)),
            ("base", read.map(Core::base)),
            ("cursor", read.map(Core::cursor)),
        ] {
            say(name, value.map_or("unknown".into(), |n| n.to_string()));
        }
    }
}

struct Disk {
    birth: Option<Birth>,
    joined: bool,
    displaced: bool,
}

/// each list must be unable to form a majority. also count distinct ids across
/// all lists, since a different list can have existed on the missing disks.
fn check_lists(voters: &ConfigState, disks: &BTreeMap<(NodeId, u64), Disk>) -> Result<String> {
    let n = voters.voters().count();
    let need = n + 1 - voters.majority();
    let mut named = BTreeSet::new();
    for (&(id, _), disk) in disks {
        let Some(list) = &disk.birth else { continue };
        let mut found = 0;
        let mut cannot_join = false;
        for key in &list.uids {
            if let Some(other) = disks.get(key).filter(|d| !d.displaced) {
                named.insert(key.0);
                found += 1;
                cannot_join |= !other.joined || other.birth.as_ref() != Some(list);
            }
        }
        ensure!(
            cannot_join || found >= need,
            "the birth list on node {id} could have served writes"
        );
    }
    ensure!(
        named.len() >= need,
        "birth lists identify directories for {} voter ids, need {need} of {n}",
        named.len()
    );
    let missing: Vec<_> = voters
        .voters()
        .filter(|m| !disks.keys().any(|&(id, _)| id == m.id))
        .map(|m| m.id)
        .collect();
    Ok(format!(
        "yes, only if all nodes are stopped and every second directory is accounted for.\n\
         ids without a directory: {missing:?}\n\
         A second process with a missing directory for {need} or more of these {n} voter ids can hide writes."
    ))
}

fn check_start(dirs: &[PathBuf], inputs: &mut String) -> Result<(bool, String)> {
    use std::fmt::Write;

    let mut disks = BTreeMap::new();
    let mut refusal = None;
    let mut first = None;
    let mut locks = Vec::new();
    for dir in dirs {
        locks.push(
            wal::lock_stopped(dir).with_context(|| {
                format!("cannot lock {:?}, check that the node is stopped", dir)
            })?,
        );
        let mut reading = Reading::new();
        let segments = wal::segments_of(dir)?;
        if let Some(torn) = reading.read(dir, &segments)? {
            ensure!(
                !torn.hides_record,
                "damage before a whole record in {dir:?}. Do not start this node"
            );
            bail!(
                "incomplete log in {dir:?}. Start this node normally once, stop it and check again"
            );
        }
        let core = reading.core.context("no log in a supplied directory")?;
        let id = reading.config.node_id;
        let journal = reading.replay.journal;
        let uid = journal.header.uid;
        writeln!(inputs, "id {id}, uid {uid:016x}, path {dir:?}")?;
        // a refusal by another node proves a birth. a local Lost only says
        // that this id belongs to another WAL. finish checking all inputs
        // before giving advice that depends on a completed check.
        let displaced =
            matches!(core.stopped(), Some(PeerRecord::Lost { peer, .. }) if *peer == id);
        if journal.born {
            refusal = Some(format!("node {id} has a Born record in {dir:?}"));
        } else if core.stopped().is_some() && !displaced {
            refusal = Some(format!(
                "a peer reported this log lost or rolled back in {dir:?}"
            ));
        }
        let (state, origin) = match journal.header.first {
            Some((state, origin)) => (state, Some(origin)),
            None => (journal.header.list.context("unknown first state")?, None),
        };
        ensure!(
            !state.members.is_empty(),
            "node {id} joined a running cluster and had no part in a first start"
        );
        let cluster = reading.config.cluster_name;
        let (name, voters, source) =
            first.get_or_insert_with(|| (cluster.clone(), state.clone(), origin));
        ensure!(
            *name == cluster && *voters == state && *source == origin,
            "different clusters or first states"
        );
        let birth = core.birth().cloned();
        if let Some(list) = &birth {
            ensure!(
                list.first == First::of(voters, origin)
                    && list
                        .uids
                        .iter()
                        .map(|p| p.0)
                        .eq(voters.voters().map(|m| m.id)),
                "node {id} has an inconsistent birth list"
            );
        }
        if let Some(lineage) = journal.header.lineage {
            ensure!(
                birth.as_ref().is_some_and(|b| b.lineage(name) == lineage),
                "node {id} has a different lineage"
            );
        }
        let disk = Disk {
            // the list can name another WAL before the local Lost is written.
            // check the list even then, but do not count this directory.
            displaced: displaced || birth.as_ref().is_some_and(|b| b.uid(id) != Some(uid)),
            birth,
            joined: journal.joined,
        };
        ensure!(
            disks.insert((id, uid), disk).is_none(),
            "two copies of the log of node {id}"
        );
    }
    let (_, voters, _) = first.context("no directories")?;
    let reason = match refusal {
        Some(reason) => reason,
        None => match check_lists(&voters, &disks) {
            Ok(yes) => return Ok((true, yes)),
            Err(error) => error.to_string(),
        },
    };
    Ok((
        false,
        format!(
            "no, {reason}. Keep every directory. If you know that no client got an answer, start a new cluster with empty directories. \
         Else restore a backup into a new cluster, or use the offline command recover-one on one directory. \
         Writes that this directory does not hold are lost."
        ),
    ))
}

/// read every available log of one stopped first start without changing it
pub fn begin_again(dirs: &[PathBuf]) -> (bool, String) {
    let mut inputs = String::new();
    let (yes, word) = check_start(dirs, &mut inputs).unwrap_or_else(|e| {
        let reason = crate::shown(format!("{e:#}"));
        (false, format!("no, check incomplete. {reason}. Keep every directory and resolve the error before you try again."))
    });
    let text = format!(
        "begin_again: {word}\n\
         {inputs}Give the directory that each node file names now. If one is a copy, no node may have run since it was made.\n\
         A yes can be wrong if second processes took part in this first start and their directories are missing \
         (two ids out of three, one id in a pair).\n\
         A yes can also be wrong if an older copy was put back.\n\
         With too many directories lost or two first starts side by side, a no is possible even if no client got an answer.\n"
    );
    (yes, text)
}

#[cfg(test)]
mod tests;
