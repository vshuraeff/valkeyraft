//! offline backup restore and salvage (C14)

use std::fs::{self, File};
use std::io::{self, Read, Seek, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use valkeyraft_backend::{Applier, Checked, Clear, Expected, Feed, PROFILE, RdbEnd, rdb_crc64};
use valkeyraft_core::config::{ConfigBase, ConfigState};
use valkeyraft_proto::{Kind, Lineage, NodeId, Slot};

use crate::basefile::{
    self, BACKEND_VERSION, BaseDir, BaseFile, BaseMeta, Origin, RDB_VERSION, REDIS_RDB_START,
    Sha256Value, Source, TouchTable,
};
use crate::config::{Config, Restore};
use crate::failpoints::{Failpoint, Failpoints};
use crate::node::wal::{first_segment, random_u64};
use crate::store::identity::{self, Record};
use crate::wal;

/// what the operator of a restore onto two voters reads: each of them is needed
const PAIR: &str = "\ntwo voters: the cluster stops when one of them is away. No node may stop until a third voter is there. \
                    When both are ready, add one: RING ADD, then RING PROMOTE";

pub async fn restore(config: &Config, options: Restore) -> Result<String> {
    let points = Failpoints::new(config.debug_faults);
    if config.debug_faults
        && let Ok(name) = std::env::var("VR_FAILPOINT")
    {
        points.configure(&name, None)?;
    }
    ensure!(
        !options.restore_id.is_empty(),
        "--restore-id must not be empty"
    );
    match (&options.backup, &options.rdb) {
        (Some(path), None) if options.level.is_none() => backup(config, &options, path, &points),
        (None, Some(path)) => salvage(config, &options, path, &points).await,
        _ => anyhow::bail!("choose one of --backup and --rdb; --level applies to --rdb"),
    }
}

fn voters(config: &Config, options: &Restore, first: &ConfigState) -> Result<Vec<NodeId>> {
    let voters = if options.voters.is_empty() {
        let all: Vec<_> = first.owners().map(|m| m.id).collect();
        ensure!(
            all.len() != 1,
            "stop every other node, then name the one voter explicitly with --voters"
        );
        all
    } else {
        let mut voters = options.voters.clone();
        voters.sort_unstable();
        ensure!(
            voters.is_sorted_by(|a, b| a < b),
            "--voters lists an id twice"
        );
        let arbiter = first.members.iter().find(|m| m.kind == Kind::Arbiter);
        if let Some(arbiter) = arbiter.filter(|m| voters.contains(&m.id)) {
            anyhow::bail!(
                "--voters: node {} is an arbiter and holds no data. A restore begins with the members that do",
                arbiter.id
            );
        }
        voters
    };
    ensure!(
        voters.contains(&config.node_id),
        "this node is not a voter of the restore"
    );
    Ok(voters)
}

fn origin(
    config: &Config,
    options: &Restore,
    checksum: Sha256Value,
    level: u16,
    state: &ConfigState,
    uid: Option<u64>,
) -> Result<Lineage> {
    let mut hash = Sha256::new_with_prefix(b"valkeyraft restore");
    hash.update(checksum);
    hash.update(postcard::to_allocvec(&(
        &config.cluster_name,
        &options.restore_id,
        PROFILE,
        level,
        &state.members,
        uid,
    ))?);
    let mut origin = Lineage::default();
    origin.copy_from_slice(&hash.finalize()[..size_of::<Lineage>()]);
    Ok(origin)
}

fn regular(path: &Path) -> Result<()> {
    ensure!(
        path.metadata()?.is_file(),
        "the source must be a regular file"
    );
    Ok(())
}

fn backup(config: &Config, options: &Restore, path: &Path, points: &Failpoints) -> Result<String> {
    regular(path)?;
    let (backup, table) = BaseFile::open_with_table(path)?;
    let old = backup.meta();
    ensure!(
        old.next < Slot::MAX,
        "the backup has no slot for the new history"
    );
    let level = basefile::restore_level(old).map_err(anyhow::Error::msg)?;
    let first = old.config.newest();
    let state = first
        .restored(old.next, &voters(config, options, first)?)
        .map_err(|why| anyhow::anyhow!("{why}"))?;
    let (target, previous, _) = Target::open(
        config,
        Origin::Restore,
        path.metadata()?.len(),
        points,
        |uid| {
            origin(
                config,
                options,
                backup.sha256(),
                level,
                &state,
                (state.members.len() == 1).then_some(uid),
            )
        },
    )?;
    let (uid, origin) = (target.uid, target.origin);
    let source = Source {
        lineage: old.lineage,
        profile: old.profile.clone(),
        level: old.level,
    };
    let meta = BaseMeta {
        cluster_name: config.cluster_name.clone(),
        lineage: origin,
        level,
        profile: PROFILE.into(),
        config: ConfigBase {
            at: old.next,
            current: state,
            pending: None,
        },
        origin: Origin::Restore,
        source: Some(source),
        ..old.clone()
    };
    let frames = first_segment(config, &meta.config.current, origin, uid, level, meta.t_eff)?;
    if let Some(previous) = previous {
        ensure!(
            previous.meta().next == old.next
                && previous.meta().source == meta.source
                && rdb_hash(previous.rdb())? == rdb_hash(backup.rdb())?,
            "the base file in base_dir is from another backup"
        );
    }
    target
        .publish(meta, table, backup.rdb(), &frames, points)
        .map(|result| {
            format!(
                "source cluster: {}\nsource profile: {}, level: {}, RDB version: {}\n{result}",
                old.cluster_name.replace(char::is_control, "?"),
                old.profile,
                old.level,
                old.rdb_version
            )
        })
}

const MARK: &str = "restore.pending";
const TEMP: &str = "restore.pending.tmp";

pub(crate) const UNFINISHED: &str = "unfinished restore, no lineage. Retry only on the original directories, never on a copy, and only if this node never served after the restore. If the same command and input are unavailable, keep both directories aside and use new ones with a new empty backend";

pub(crate) fn pending(wal: &Path) -> io::Result<bool> {
    Ok(wal.join(MARK).try_exists()? || wal.join(TEMP).try_exists()?)
}

/// only after the published segment and its name are durable
pub(crate) fn finish(wal: &Path, points: &Failpoints) -> io::Result<()> {
    match fs::remove_file(wal.join(MARK)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        other => other?,
    }
    points.hit(Failpoint::AfterRestoreRemove);
    wal::sync_dir(wal)?;
    points.hit(Failpoint::AfterRestoreRemovalSync);
    Ok(())
}

fn room(free: u64, input: u64, shared: bool, part: u64) -> Result<()> {
    let reserve = if shared { crate::MIN_WAL_SPACE } else { 0 };
    ensure!(
        free.saturating_add(part)
            .checked_sub(input)
            .is_some_and(|left| left >= reserve),
        "not enough free space in base_dir for the input and the WAL reserve"
    );
    Ok(())
}

struct Target {
    _lock: File,
    _base_lock: File,
    wal: PathBuf,
    base: PathBuf,
    uid: u64,
    origin: Lineage,
}

impl Target {
    fn open(
        config: &Config,
        mode: Origin,
        bytes: u64,
        points: &Failpoints,
        identify: impl Fn(u64) -> Result<Lineage>,
    ) -> Result<(Self, Option<BaseFile>, Option<Record>)> {
        let wal = config
            .wal_dir
            .canonicalize()
            .context("wal_dir must exist")?;
        let base = config
            .base_dir()
            .canonicalize()
            .context("base_dir must exist")?;
        ensure!(
            wal != base && !wal.starts_with(&base),
            "wal_dir and base_dir overlap"
        );
        ensure!(
            !base.starts_with(&wal) || base == wal.join("bases"),
            "base_dir overlaps wal_dir"
        );
        let check = || -> Result<_> {
            let mark = wal.join(MARK);
            let retry = mark.try_exists()?;
            for entry in fs::read_dir(&wal)? {
                let entry = entry?;
                let name = entry.file_name();
                let ty = entry.file_type()?;
                ensure!(
                    (name == "log" && ty.is_dir())
                        || entry.path() == base
                        || ((name == MARK || name == TEMP) && ty.is_file())
                        || (retry
                            && mode == Origin::Salvage
                            && (name == identity::RECORD || name == identity::TEMP)
                            && ty.is_file()),
                    "wal_dir is in use"
                );
            }
            if !retry {
                ensure!(
                    fs::read_dir(&base)?.next().is_none(),
                    "base_dir is in use without a matching restore in wal_dir"
                );
            }
            Ok(retry)
        };
        let retry = check()?;
        let device = base.metadata()?.dev();
        let shared = wal.metadata()?.dev() == device;
        if !shared {
            crate::ensure_space(&wal, crate::MIN_WAL_SPACE)?;
        }
        // The take removes its own partial file first. A second hard link keeps its blocks.
        let part = base.join(basefile::RESTORE_PART);
        let reclaim = if retry && part.try_exists()? {
            let meta = part.symlink_metadata()?;
            if meta.is_file() && meta.dev() == device && meta.nlink() == 1 {
                meta.blocks().saturating_mul(512)
            } else {
                0
            }
        } else {
            0
        };
        room(crate::metrics::free_bytes(&base)?, bytes, shared, reclaim)?;
        let lock = wal::lock_restore(&wal).context("lock the stopped node for restore")?;
        let base_lock = File::open(&base)?;
        rustix::fs::flock(
            &base_lock,
            rustix::fs::FlockOperation::NonBlockingLockExclusive,
        )
        .context("lock base_dir for restore")?;
        let retry = check()?;
        let mark = wal.join(MARK);
        let temp = wal.join(TEMP);
        let saved = retry.then(|| fs::read(&mark)).transpose()?;
        let uid = match &saved {
            Some(bytes) => u64::from_be_bytes(
                bytes
                    .get(..8)
                    .with_context(|| format!("short restore mark in wal_dir. {UNFINISHED}"))?
                    .try_into()?,
            ),
            None => random_u64()?,
        };
        let origin = identify(uid)?;
        let mut expected = uid.to_be_bytes().to_vec();
        let base_name = base.strip_prefix(&wal).unwrap_or(&base);
        expected.extend(postcard::to_allocvec(&(
            mode,
            config.node_id,
            origin,
            base_name.as_os_str().as_encoded_bytes(),
        ))?);
        ensure!(
            saved.as_ref().is_none_or(|bytes| *bytes == expected),
            "wal_dir and base_dir must match the unfinished restore and its input. {UNFINISHED}"
        );
        let previous = BaseDir::unfinished_restore(&base, mode, retry.then_some(origin))?;
        let record = if wal.join(identity::RECORD).try_exists()? {
            let record = Record::load(&wal)?.filter(|record| {
                record.rebuild && record.needed_from == Some(0) && record.lineage == Some(origin)
            });
            Some(record.context("wal_dir has a backend record from outside this salvage")?)
        } else {
            None
        };
        wal::sync_dir(wal::parent_dir(&wal))?;
        wal::sync_dir(wal::parent_dir(&base))?;
        if !retry {
            if temp.try_exists()? {
                fs::remove_file(&temp)?;
            }
            let mut file = wal::private_file()
                .create_new(true)
                .read(true)
                .open(&temp)?;
            file.write_all(&expected)?;
            points.hit(Failpoint::AfterRestoreWrite);
            wal::sync_file(&file)?;
            points.hit(Failpoint::AfterRestoreSync);
            fs::rename(temp, mark)?;
            points.hit(Failpoint::AfterRestoreRename);
        }
        wal::sync_dir(&wal)?;
        points.hit(Failpoint::AfterRestoreDirSync);
        Ok((
            Self {
                _lock: lock,
                _base_lock: base_lock,
                wal,
                base,
                uid,
                origin,
            },
            previous,
            record,
        ))
    }

    fn publish(
        self,
        meta: BaseMeta,
        table: TouchTable,
        mut bytes: impl Read,
        frames: &[Vec<u8>],
        points: &Failpoints,
    ) -> Result<String> {
        let dir = BaseDir::open(&self.base, basefile::WalState::WithLineage)?;
        let mut take = dir.restore_take()?;
        io::copy(&mut bytes, &mut RestoreWriter(&mut take))?;
        points.hit(Failpoint::AfterTakeStream);
        let ready = take.finish(&table, &meta, |_| Ok(()))?;
        points.hit(Failpoint::AfterTakeSync);
        dir.publish_restore(ready, points)?;
        points.hit(Failpoint::AfterTakeRename);
        wal::publish_segment(&self.wal.join("log"), 0, frames, points)?;
        finish(&self.wal, points)?;
        let pair = match meta.config.current.voters().count() {
            2 => PAIR,
            _ => "",
        };
        Ok(format!(
            "restored slot: {}\nt_eff: {}\nrestore identity: {}\nprofile: {}\nlevel: {}{pair}",
            meta.next,
            meta.t_eff,
            basefile::hex(&meta.lineage),
            meta.profile,
            meta.level
        ))
    }
}

struct RestoreWriter<'a>(&'a mut basefile::Take);

impl Write for RestoreWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn salvage(
    config: &Config,
    options: &Restore,
    path: &Path,
    points: &Failpoints,
) -> Result<String> {
    ensure!(
        !config.members.is_empty(),
        "salvage needs members in the node file"
    );
    regular(path)?;
    let mut rdb = File::open(path)?;
    let (end, version, checksum) = check_rdb(&mut rdb)?;
    let level = options
        .level
        .or_else(|| {
            (crate::LEVELS.start() == crate::LEVELS.end()).then_some(*crate::LEVELS.start())
        })
        .context("specify the level of the cluster with --level")?;
    ensure!(
        crate::LEVELS.contains(&level),
        "--level is outside the range {:?}",
        crate::LEVELS
    );
    let mut ids: Vec<_> = config.members.iter().map(|m| m.id).collect();
    ids.sort_unstable();
    let mut first = ConfigState::first(ids);
    for member in &mut first.members {
        let saved = config
            .members
            .iter()
            .find(|m| m.id == member.id)
            .expect("member is in config");
        member.addr.clone_from(&saved.addr);
        if Some(member.id) == config.first_arbiter {
            member.kind = Kind::Arbiter;
        }
    }
    let voters = voters(config, options, &first)?;
    let state = first
        .restored(0, &voters)
        .map_err(|why| anyhow::anyhow!("{why}"))?;
    let (target, previous, retry) =
        Target::open(config, Origin::Salvage, end.len, points, |uid| {
            origin(
                config,
                options,
                checksum,
                level,
                &state,
                (voters.len() == 1).then_some(uid),
            )
        })?;
    let (uid, restored) = (target.uid, target.origin);
    let (slot, t_eff) = load_rdb(
        config,
        &target.wal,
        &rdb,
        end,
        restored,
        retry.as_ref(),
        points,
    )
    .await?;
    let meta = salvage_meta(config, state, restored, level, version, (slot, t_eff))?;
    let frames = first_segment(config, &meta.config.current, restored, uid, level, t_eff)?;
    ensure!(
        previous.is_none_or(|file| file.meta().next == meta.next),
        "salvage slot differs in base_dir and wal_dir"
    );
    let table = TouchTable {
        all: meta.next,
        ..TouchTable::default()
    };
    rdb.rewind()?;
    target.publish(meta, table, rdb.take(end.len), &frames, points)
}

fn salvage_meta(
    config: &Config,
    mut state: ConfigState,
    restored: Lineage,
    level: u16,
    version: u16,
    (slot, t_eff): (Slot, u64),
) -> Result<BaseMeta> {
    let next = slot
        .checked_add(1)
        .filter(|&next| next < Slot::MAX)
        .context("slot of the marker is too large")?;
    state.start = next;
    state.ring_start = next;
    Ok(BaseMeta {
        version: BaseMeta::VERSION,
        cluster_name: config.cluster_name.clone(),
        lineage: restored,
        level,
        profile: PROFILE.into(),
        backend_version: BACKEND_VERSION.into(),
        rdb_version: version,
        next,
        marker: Some((slot, t_eff)),
        t_eff,
        needed_from: Some(0),
        config: ConfigBase {
            at: next,
            current: state,
            pending: None,
        },
        taken_by: 0,
        taken_ms: 0,
        origin: Origin::Salvage,
        source: None,
    })
}

fn salvage_clear(
    named: Option<&str>,
    run_id: &str,
    contents: &valkeyraft_backend::Contents,
    libraries: Vec<String>,
) -> Result<Clear> {
    if named == Some(run_id) {
        return Ok(Clear::All);
    }
    ensure!(
        contents.is_empty(),
        "backend is not empty ({contents}); libraries: {}",
        crate::store::shown(libraries).join(", ")
    );
    Ok(Clear::BesideKeys)
}

async fn load_rdb(
    config: &Config,
    wal_dir: &Path,
    rdb: &File,
    end: RdbEnd,
    intent: Lineage,
    retry: Option<&Record>,
    points: &Failpoints,
) -> Result<(Slot, u64)> {
    let named = retry.map(|record| record.run_id.as_str());
    let checked = Checked::connect(
        &config.backend_addr,
        config.allow_insecure.contains("backend"),
    )
    .await?;
    let mut checked = checked.judge_role(named).await?;
    let (run_id, contents, libraries) = checked.restore_target().await?;
    let clear = salvage_clear(named, &run_id, &contents, libraries)?;
    ensure!(
        run_id.len() == 40 && run_id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid backend run_id"
    );
    let lifecycle = &config.lifecycle;
    let feed = Feed::bind(&lifecycle.feed_listen, lifecycle.feed_advertise()).await?;
    let temp = wal_dir.join(identity::TEMP);
    match fs::remove_file(temp) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    Record {
        run_id,
        lineage: Some(intent),
        rebuild: true,
        needed_from: Some(0),
    }
    .write(wal_dir)?;
    points.hit(Failpoint::AfterInstallRecord);
    let (mut applier, _) = Applier::inspect_checked(checked).await?;
    applier.clear(clear).await?;
    points.hit(Failpoint::AfterInstallFlush);
    let mut file = rdb.try_clone()?;
    file.rewind()?;
    feed.load(
        &mut applier,
        tokio::fs::File::from_std(file),
        end,
        Expected::Verified,
    )
    .await?;
    points.hit(Failpoint::AfterInstallLoad);
    applier.marker().context("salvage needs a verified marker")
}

fn rdb_hash(mut bytes: impl Read) -> io::Result<Sha256Value> {
    let mut hash = Sha256::new();
    io::copy(&mut bytes, &mut hash)?;
    Ok(hash.finalize().into())
}

/// verify the source before making a record or changing a backend
fn check_rdb(file: &mut File) -> Result<(RdbEnd, u16, Sha256Value)> {
    let len = file.metadata()?.len();
    ensure!(len >= 18, "RDB is too short");
    let mut start = [0; 9];
    file.read_exact(&mut start)?;
    let version = if start == *b"VALKEY081" {
        RDB_VERSION
    } else {
        ensure!(
            start.as_slice() == REDIS_RDB_START,
            "RDB must start with VALKEY081 or REDIS0011"
        );
        11
    };
    let mut bytes = vec![0; 64 * 1024];
    let mut hash = Sha256::new_with_prefix(start);
    let mut crc64 = rdb_crc64(0, &start);
    let mut left = len - 18;
    while left != 0 {
        let chunk = left.min(bytes.len() as u64) as usize;
        file.read_exact(&mut bytes[..chunk])?;
        hash.update(&bytes[..chunk]);
        crc64 = rdb_crc64(crc64, &bytes[..chunk]);
        left -= chunk as u64;
    }
    let mut end = [0; 9];
    file.read_exact(&mut end)?;
    let [eof, sum @ ..] = end;
    crc64 = rdb_crc64(crc64, &[eof]);
    ensure!(
        eof == 0xff && crc64 != 0 && u64::from_le_bytes(sum) == crc64,
        "RDB checksum or end code is invalid"
    );
    hash.update(end);
    Ok((RdbEnd { len, crc64 }, version, hash.finalize().into()))
}

#[cfg(test)]
pub(crate) mod tests;
