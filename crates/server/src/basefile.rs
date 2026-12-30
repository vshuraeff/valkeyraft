//! base files: a snapshot of the backend with everything that belongs to its slot, in one file.
//! `next` is the first slot that the file does not cover.
//!
//! ```text
//! magic  8 bytes
//! rdb    as the backend wrote it
//! table  postcard of TouchTable
//! meta   postcard of BaseMeta
//! tail   rdb_len u64, table_len u64, meta_len u32, crc32(meta) u32, sha256(magic, rdb, table, meta);
//!        big endian
//! ```
//!
//! the sha256 of the tail is the one identity of a file: in `refused`, in the name of a download and
//! in each offer and record. a file can come from a peer, so nothing in it is trusted before a check.
//!
//! nothing here takes the `fsync` mode of the WAL: every sync runs in each mode. all calls block, for
//! as long as the disk needs for GBs, so they never belong in the node actor.

use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::RangeInclusive;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use std::{error, fmt};

use serde::de::{DeserializeOwned, Error as _, SeqAccess, Visitor};
use serde::ser::{SerializeSeq as _, Serializer};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt as _};
use valkeyraft_backend::{RdbEnd, rdb_crc64};
use valkeyraft_core::config::{ConfigBase, First};
use valkeyraft_proto::{CLIENT_DBS, Lineage, NodeId, Slot};

use crate::config::Fsync;
use crate::wal::{create_directory, private_file};

/// number of buckets of the WATCH table
pub const WATCH_BUCKETS: usize = 1 << 22;
/// how often the owner of the directory calls `BaseDir::scrub`
pub const SCRUB_INTERVAL: Duration = Duration::from_secs(3600);
/// kept files of a node
pub const KEPT_FILES: usize = 2;
/// values in `refused`
pub const MAX_REFUSED: usize = 64;

const MAGIC: &[u8; 8] = b"VRBASE1\0";
/// 2: `config` is the whole configuration, and no longer its slot only
const VERSION: u16 = 2;
const TAIL_LEN: usize = 56;
const MAX_TABLE_LEN: u64 = 64 * 1024 * 1024;
const MAX_META_LEN: u32 = 1024 * 1024;
/// of the RDB that a take writes, as `RDB_START` says it
pub const RDB_VERSION: u16 = 81;
const RDB_START: &[u8] = b"VALKEY081";
pub(crate) const REDIS_RDB_START: &[u8] = b"REDIS0011";
const RDB_END: u8 = 0xff;
const RDB_CRC_LEN: u64 = 8;
const MIN_RDB_LEN: u64 = RDB_START.len() as u64 + 1 + RDB_CRC_LEN;
pub(super) const MIN_FILE_LEN: u64 = MAGIC.len() as u64 + MIN_RDB_LEN + TAIL_LEN as u64;
/// backend and RDB versions that this build loads
pub(crate) const BACKEND_VERSION: &str = "9.2.2";
const IMPORTS: &[(&str, u16)] = &[(BACKEND_VERSION, RDB_VERSION)];

/// no sync has to wait for more dirty bytes than this
const SYNC_STEP: u64 = 16 * 1024 * 1024;
const READ_CHUNK: usize = 1024 * 1024;

const TAKE_NAME: &str = "take.part";
pub(crate) const RESTORE_PART: &str = "restore.part";
const REFUSED_NAME: &str = "refused";
const REFUSED_TEMP: &str = "refused.tmp";
const HEX_LEN: usize = 64;
/// hex digits of the sha256 in the name of a download
const PREFIX_LEN: usize = 16;

pub type Sha256Value = [u8; 32];

/// postcard cannot skip a field that it does not know: a change of the fields is a new version
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseMeta {
    pub version: u16,
    pub cluster_name: String,
    pub lineage: Lineage,
    /// the active level at `next`
    pub level: u16,
    /// the execution profile of the backend
    pub profile: String,
    pub backend_version: String,
    pub rdb_version: u16,
    pub next: Slot,
    /// the last applied entry and its t_eff; None when the covered slots hold no entry
    pub marker: Option<(Slot, u64)>,
    /// t_eff of slot next - 1; 0 without an entry
    pub t_eff: u64,
    /// the first slot from which a window in mode `needed` could have made these data.
    /// a node that is built from the file keeps it in its record
    pub needed_from: Option<Slot>,
    /// of slot `next`
    pub config: ConfigBase,
    // for the operator only
    pub taken_by: NodeId,
    pub taken_ms: u64,
    pub origin: Origin,
    /// set by a restore: the file that this one was made from
    pub source: Option<Source>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    Take,
    Restore,
    Salvage,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub lineage: Lineage,
    pub profile: String,
    pub level: u16,
}

impl BaseMeta {
    pub const VERSION: u16 = VERSION;

    /// what this build asks of every meta, whatever the node
    fn check(&self) -> Result<(), String> {
        if self.version != VERSION {
            return Err(unknown_version(self.version));
        }
        if self.marker.is_some_and(|(slot, _)| slot >= self.next) {
            return Err(format!(
                "the marker {:?} is not below next {}",
                self.marker, self.next
            ));
        }
        let t_eff = self.marker.map_or(0, |(_, t_eff)| t_eff);
        if self.t_eff != t_eff {
            return Err(format!(
                "t_eff is {} and that of the marker {t_eff}",
                self.t_eff
            ));
        }
        if self.config.at != self.next {
            return Err(format!(
                "the configuration is that of slot {}, next is {}",
                self.config.at, self.next
            ));
        }
        Ok(())
    }
}

fn unknown_version(version: u16) -> String {
    format!("format version {version}, this build reads {VERSION}")
}

/// the bucket of a key: the first 22 bits of the SHA-256 of its database and its name
pub fn watch_bucket(db: u8, key: &[u8]) -> usize {
    let hash = Sha256::new_with_prefix([db]).chain_update(key).finalize();
    (u32::from_be_bytes([hash[0], hash[1], hash[2], hash[3]]) >> 10) as usize
}

/// the last touch of each bucket of keys, of each database and of all of them, for WATCH (decisions C13).
/// every slot is stored plus one, and 0 is never. it has 32 MiB whatever was touched, and the system gives
/// only the pages that were written
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TouchTable {
    /// one slot for each bucket. a file has the touched buckets alone, ascending
    #[serde(
        serialize_with = "touched_buckets",
        deserialize_with = "ascending_buckets"
    )]
    pub buckets: Vec<Slot>,
    pub dbs: [Slot; CLIENT_DBS as usize],
    pub all: Slot,
}

impl Default for TouchTable {
    fn default() -> Self {
        Self {
            buckets: vec![0; WATCH_BUCKETS],
            dbs: Default::default(),
            all: 0,
        }
    }
}

impl fmt::Debug for TouchTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let buckets: Vec<_> = touched(&self.buckets).collect();
        write!(f, "{buckets:?}, dbs {:?}, all {}", self.dbs, self.all)
    }
}

impl TouchTable {
    /// a table at `next` knows no later slot
    fn check(&self, next: Slot) -> Result<(), Refusal> {
        let mut buckets = touched(&self.buckets).map(|(_, slot)| slot);
        if buckets.all(|slot| slot <= next)
            && self.dbs.iter().all(|&slot| slot <= next)
            && self.all <= next
        {
            Ok(())
        } else {
            Err(damaged(format!("the table has a touch outside 0..{next}")))
        }
    }
}

/// steps over the pages without a touch, of which most tables are made
fn touched(buckets: &[Slot]) -> impl Iterator<Item = (u32, Slot)> {
    const PAGE: usize = 512;
    let pages = (0..).step_by(PAGE).zip(buckets.chunks(PAGE));
    pages
        .filter(|(_, page)| **page != [0; PAGE])
        .flat_map(|(first, page)| (first..).zip(page.iter().copied()))
        .filter(|(_, slot)| *slot != 0)
}

fn touched_buckets<S: Serializer>(buckets: &[Slot], to: S) -> Result<S::Ok, S::Error> {
    let mut list = to.serialize_seq(Some(touched(buckets).count()))?;
    for touch in touched(buckets) {
        list.serialize_element(&touch)?;
    }
    list.end()
}

/// refuses the first bucket that is out of order, out of range or without a touch. so one table has one
/// encoding, and a hostile one takes no more memory than any other, whatever count it announces
fn ascending_buckets<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<Slot>, D::Error> {
    struct Buckets;
    impl<'de> Visitor<'de> for Buckets {
        type Value = Vec<Slot>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("ascending buckets")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut buckets = vec![0; WATCH_BUCKETS];
            let mut free = 0;
            while let Some((bucket, slot)) = seq.next_element::<(u32, Slot)>()? {
                let bucket = bucket as usize;
                if !(free..WATCH_BUCKETS).contains(&bucket) || slot == 0 {
                    return Err(A::Error::custom("bucket out of order or without a touch"));
                }
                buckets[bucket] = slot;
                free = bucket + 1;
            }
            Ok(buckets)
        }
    }
    from.deserialize_seq(Buckets)
}

/// why a file is not used
#[derive(Debug)]
pub enum Refusal {
    /// its bytes are not those of a base file, or its value is in `refused`
    Damaged(String),
    /// the bytes match the file's SHA-256, but even another copy would have this invalid RDB
    BadRdb {
        next: Slot,
        sha256: Sha256Value,
        stored: u64,
        computed: u64,
    },
    /// it belongs to another cluster, lineage, build or name. nothing here renames or removes such a
    /// file, but for a download, which has its origin with a peer
    Unusable(String),
    /// a complete download waits, so no other one begins
    Busy(String),
    /// nothing is known about its content
    Io(io::Error),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Damaged(why) => write!(f, "damaged base file: {why}"),
            Self::BadRdb { stored: 0, .. } => {
                write!(f, "the RDB has a zero CRC64 (rdbchecksum no)")
            }
            Self::BadRdb {
                stored, computed, ..
            } => write!(f, "RDB CRC64 {stored:016x}, computed {computed:016x}"),
            Self::Unusable(why) => write!(f, "unusable base file: {why}"),
            Self::Busy(why) => write!(f, "no download: {why}"),
            Self::Io(error) => write!(f, "base file: {error}"),
        }
    }
}

impl error::Error for Refusal {}

impl From<io::Error> for Refusal {
    fn from(error: io::Error) -> Self {
        // a file that ends before its own length does
        if error.kind() == io::ErrorKind::UnexpectedEof {
            Self::Damaged(error.to_string())
        } else {
            Self::Io(error)
        }
    }
}

fn damaged(why: impl Into<String>) -> Refusal {
    Refusal::Damaged(why.into())
}

/// what a file must say to be good for this node. a node whose WAL holds no lineage has no such value,
/// and so no good file
#[derive(Clone, Debug)]
pub struct Expected {
    pub cluster_name: String,
    /// that of the WAL
    pub lineage: Lineage,
    /// the levels of the build
    pub levels: RangeInclusive<u16>,
    /// that of the build
    pub profile: String,
}

impl Expected {
    /// also for the meta of an offer, before a byte of its file is fetched
    pub fn check(&self, meta: &BaseMeta) -> Result<(), String> {
        self.check_local(meta, &[], None)
    }

    /// for a file that lies in the directory of this node. `prior` and `restored` are those of its WAL
    pub(crate) fn check_local(
        &self,
        meta: &BaseMeta,
        prior: &[Prior],
        restored: Option<First>,
    ) -> Result<(), String> {
        meta.check()?;
        let differs = |what: &str, file: &str, node: &str| {
            Err(format!("{what} {file:?}, this node has {node:?}"))
        };
        if meta.cluster_name != self.cluster_name {
            return differs("cluster", &meta.cluster_name, &self.cluster_name);
        }
        if meta.lineage != self.lineage
            && !prior
                .iter()
                .any(|p| p.lineage == meta.lineage && meta.next <= p.cursor)
            && !(matches!(meta.origin, Origin::Restore | Origin::Salvage)
                && restored == Some(First::of(&meta.config.current, Some(meta.lineage)))
                && meta.config.pending.is_none()
                && meta.next == meta.config.current.start)
        {
            return differs("lineage", &hex(&meta.lineage), &hex(&self.lineage));
        }
        let salvage = meta.origin == Origin::Salvage;
        if salvage && meta.needed_from != Some(0) {
            return Err("a salvage must report needed_from 0".into());
        }
        importable(meta, &self.levels, &self.profile, salvage)
    }
}

/// whether a build of these levels and this profile can load a file of this meta, whoever wrote it
fn importable(
    meta: &BaseMeta,
    levels: &RangeInclusive<u16>,
    profile: &str,
    salvage: bool,
) -> Result<(), String> {
    if meta.profile != profile {
        return Err(format!(
            "profile {:?}, this build has {profile:?}",
            meta.profile
        ));
    }
    if !levels.contains(&meta.level) {
        return Err(format!("level {}, this build has {levels:?}", meta.level));
    }
    let version = (meta.backend_version.as_str(), meta.rdb_version);
    if !(IMPORTS.contains(&version) || salvage && version == (BACKEND_VERSION, 11)) {
        return Err(format!(
            "backend and RDB version {version:?}, this build loads {IMPORTS:?}"
        ));
    }
    Ok(())
}

/// an import is a one-time change at the first slot of the restored history
pub(crate) fn restore_level(meta: &BaseMeta) -> Result<u16, String> {
    // this build imports its own profile and level 1
    importable(meta, &(1..=1), valkeyraft_backend::PROFILE, false)?;
    Ok(meta.level.max(*crate::LEVELS.start()))
}

#[derive(PartialEq, Eq)]
struct Layout {
    rdb_len: u64,
    table_len: u64,
    meta_len: u32,
    meta_crc: u32,
    sha256: Sha256Value,
}

impl Layout {
    fn encode(&self) -> Vec<u8> {
        let mut tail = Vec::with_capacity(TAIL_LEN);
        tail.extend(self.rdb_len.to_be_bytes());
        tail.extend(self.table_len.to_be_bytes());
        tail.extend(self.meta_len.to_be_bytes());
        tail.extend(self.meta_crc.to_be_bytes());
        tail.extend(self.sha256);
        tail
    }

    /// after this every length is within its cap and all parts lie in the file
    fn decode(tail: &[u8; TAIL_LEN], file_len: u64) -> Result<Self, String> {
        let u64_at = |at: usize| u64::from_be_bytes(tail[at..at + 8].try_into().unwrap());
        let u32_at = |at: usize| u32::from_be_bytes(tail[at..at + 4].try_into().unwrap());
        let layout = Self {
            rdb_len: u64_at(0),
            table_len: u64_at(8),
            meta_len: u32_at(16),
            meta_crc: u32_at(20),
            sha256: tail[24..].try_into().unwrap(),
        };
        if layout.table_len > MAX_TABLE_LEN || layout.meta_len > MAX_META_LEN {
            return Err(format!(
                "a table of {} and a meta of {} bytes",
                layout.table_len, layout.meta_len
            ));
        }
        let sum = (MAGIC.len() as u64 + TAIL_LEN as u64)
            .checked_add(layout.rdb_len)
            .and_then(|sum| sum.checked_add(layout.table_len))
            .and_then(|sum| sum.checked_add(layout.meta_len.into()));
        if sum != Some(file_len) || layout.rdb_len < MIN_RDB_LEN {
            return Err(format!("its lengths do not make {file_len} bytes"));
        }
        Ok(layout)
    }

    fn table_at(&self) -> u64 {
        MAGIC.len() as u64 + self.rdb_len
    }

    fn meta_at(&self) -> u64 {
        self.table_at() + self.table_len
    }

    fn file_len(&self) -> u64 {
        self.meta_at() + u64::from(self.meta_len) + TAIL_LEN as u64
    }
}

/// from_bytes of postcard would accept bytes behind the value
fn decode<T: DeserializeOwned>(what: &str, bytes: &[u8]) -> Result<T, Refusal> {
    match postcard::take_from_bytes(bytes) {
        Ok((value, [])) => Ok(value),
        Ok((_, rest)) => Err(damaged(format!("{} bytes behind the {what}", rest.len()))),
        Err(error) => Err(damaged(format!("{what}: {error}"))),
    }
}

fn decode_meta(bytes: &[u8]) -> Result<BaseMeta, Refusal> {
    // the other fields can differ in another version
    let (version, _) = postcard::take_from_bytes::<u16>(bytes)
        .map_err(|error| damaged(format!("meta: {error}")))?;
    if version != VERSION {
        return Err(Refusal::Unusable(unknown_version(version)));
    }
    let meta: BaseMeta = decode("meta", bytes)?;
    meta.check().map_err(Refusal::Unusable)?;
    Ok(meta)
}

fn decode_table(bytes: &[u8], next: Slot) -> Result<TouchTable, Refusal> {
    let table: TouchTable = decode("table", bytes)?;
    table.check(next)?;
    Ok(table)
}

/// a file whose tail, meta and ends of the RDB were right when it was opened. that is enough to list it
/// and to say what it claims to be. it gives none of its bytes: only `Verified` does
#[derive(Debug)]
pub struct BaseFile {
    /// stays the same file when another one takes its name
    file: File,
    path: PathBuf,
    layout: Layout,
    /// the CRC64 that ends the RDB
    rdb_sum: u64,
    meta: BaseMeta,
    meta_bytes: Vec<u8>,
}

impl fmt::Debug for Layout {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} bytes, {}", self.file_len(), hex(&self.sha256))
    }
}

impl BaseFile {
    /// checks a standalone file in full, without changing it or the directory
    pub fn open(path: &Path) -> Result<Self, Refusal> {
        Self::open_with_table(path).map(|(file, _)| file)
    }

    pub(crate) fn open_with_table(path: &Path) -> Result<(Self, TouchTable), Refusal> {
        let file = Self::inspect(path)?;
        let table = file.check()?;
        Ok((file, table))
    }

    fn inspect(path: &Path) -> Result<Self, Refusal> {
        Self::read(File::open(path)?, path.to_owned())
    }

    fn read(file: File, path: PathBuf) -> Result<Self, Refusal> {
        let file_len = file.metadata()?.len();
        let Some(tail_at) = file_len.checked_sub(TAIL_LEN as u64) else {
            return Err(damaged(format!("{file_len} bytes")));
        };
        let mut tail = [0; TAIL_LEN];
        file.read_exact_at(&mut tail, tail_at)?;
        let layout = Layout::decode(&tail, file_len).map_err(damaged)?;
        let mut magic = [0; MAGIC.len()];
        file.read_exact_at(&mut magic, 0)?;
        if magic != *MAGIC {
            return Err(damaged("another magic"));
        }
        let mut meta_bytes = vec![0; layout.meta_len as usize];
        file.read_exact_at(&mut meta_bytes, layout.meta_at())?;
        if crc32fast::hash(&meta_bytes) != layout.meta_crc {
            return Err(damaged("checksum of the meta"));
        }
        let meta = decode_meta(&meta_bytes)?;
        let mut start = [0; RDB_START.len()];
        file.read_exact_at(&mut start, MAGIC.len() as u64)?;
        let mut end = [0; 1 + RDB_CRC_LEN as usize];
        file.read_exact_at(&mut end, layout.table_at() - RDB_CRC_LEN - 1)?;
        let [code, sum @ ..] = end;
        let header = if meta.rdb_version == 11 {
            REDIS_RDB_START
        } else {
            RDB_START
        };
        if start != header || code != RDB_END {
            return Err(damaged("the RDB has another start or no end code"));
        }
        Ok(Self {
            file,
            path,
            layout,
            rdb_sum: u64::from_le_bytes(sum),
            meta,
            meta_bytes,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn meta(&self) -> &BaseMeta {
        &self.meta
    }

    pub fn sha256(&self) -> Sha256Value {
        self.layout.sha256
    }

    pub(crate) fn rdb(&self) -> Section<'_> {
        Section {
            file: &self.file,
            at: MAGIC.len() as u64,
            end: self.layout.table_at(),
        }
    }

    /// bytes of the whole file
    pub fn file_len(&self) -> u64 {
        self.layout.file_len()
    }

    /// Only for sending to a peer. Both ends check the file independently (C11).
    pub(crate) fn unchecked_transfer_source(&self) -> io::Result<File> {
        self.file.try_clone()
    }

    /// reads every byte of the file as it is now, whatever was read before. a difference from what was
    /// read at the open is damage. it touches no other file and no name, and it does not ask whose file
    /// this is
    pub fn check(&self) -> Result<TouchTable, Refusal> {
        // the RDB checksum covers its header through its end code. The SHA also covers
        // the file magic, the stored checksum, the table and the metadata.
        let mut hash = Sha256::new_with_prefix(MAGIC);
        let mut rdb = Section {
            file: &self.file,
            at: MAGIC.len() as u64,
            end: self.layout.table_at() - RDB_CRC_LEN,
        };
        let mut chunk = vec![0; READ_CHUNK];
        let mut computed = 0;
        loop {
            let read = rdb.read(&mut chunk)?;
            if read == 0 {
                break;
            }
            hash.update(&chunk[..read]);
            computed = rdb_crc64(computed, &chunk[..read]);
        }
        hash.update(self.rdb_sum.to_le_bytes());
        let mut table = vec![0; self.layout.table_len as usize];
        self.file
            .read_exact_at(&mut table, self.layout.table_at())?;
        hash.update(&table);
        // length, tail and meta come last, so a file that was cut meanwhile does not pass
        let now =
            Self::read(self.file.try_clone()?, self.path.clone()).map_err(
                |refusal| match refusal {
                    Refusal::Unusable(why) => Refusal::Damaged(why),
                    other => other,
                },
            )?;
        let same = now.layout == self.layout && now.rdb_sum == self.rdb_sum;
        if !same || now.meta_bytes != self.meta_bytes {
            return Err(damaged("its tail or meta changed since it was opened"));
        }
        hash.update(&now.meta_bytes);
        if hash.finalize()[..] != now.layout.sha256 {
            return Err(damaged("its bytes have another sha256"));
        }
        // the tail that was read again has the same sum
        let stored = self.rdb_sum;
        if stored == 0 || stored != computed {
            return Err(Refusal::BadRdb {
                next: now.meta.next,
                sha256: now.layout.sha256,
                stored,
                computed,
            });
        }
        decode_table(&table, now.meta.next)
    }

    /// the checks that need only the tail and the meta
    fn check_use(
        &self,
        next: Slot,
        expected: &Expected,
        refused: &[Sha256Value],
        dir: Option<&BaseDir>,
    ) -> Result<(), Refusal> {
        let (prior, restored) = dir.map_or((&[][..], None), |dir| (&dir.prior[..], dir.restored));
        expected
            .check_local(&self.meta, prior, restored)
            .map_err(Refusal::Unusable)?;
        if self.meta.next != next {
            return Err(Refusal::Unusable(format!(
                "its name says {next} and its meta {}",
                self.meta.next
            )));
        }
        if refused.contains(&self.layout.sha256) {
            return Err(refused_value(&self.layout.sha256));
        }
        Ok(())
    }
}

fn refused_value(sha256: &Sha256Value) -> Refusal {
    damaged(format!("sha256 {} is refused", hex(sha256)))
}

/// a file of this node whose bytes were all read and checked. Only such a file feeds a backend.
#[derive(Debug)]
pub struct Verified {
    file: BaseFile,
    pub table: TouchTable,
}

impl Verified {
    pub fn file(&self) -> &BaseFile {
        &self.file
    }

    pub fn rdb(&self) -> Section<'_> {
        self.file.rdb()
    }

    /// the RDB for a load, and what it has to end with. one stream at a time: they share their place in the
    /// file
    pub fn rdb_stream(&self) -> io::Result<(impl AsyncRead + Unpin, RdbEnd)> {
        let len = self.file.layout.rdb_len;
        let mut file = self.file.file.try_clone()?;
        file.seek(SeekFrom::Start(MAGIC.len() as u64))?;
        let end = RdbEnd {
            len,
            crc64: self.file.rdb_sum,
        };
        Ok((tokio::fs::File::from_std(file).take(len), end))
    }

    /// the bytes of the whole file from an offset on, for a peer
    pub fn bytes(&self, from: u64) -> Section<'_> {
        let end = self.file.file_len();
        Section {
            file: &self.file.file,
            at: from.min(end),
            end,
        }
    }
}

/// a part of a file. several can read one file at a time
pub struct Section<'a> {
    file: &'a File,
    at: u64,
    end: u64,
}

impl Read for Section<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.end - self.at).unwrap_or(usize::MAX);
        let want = buf.len().min(left);
        let read = self.file.read_at(&mut buf[..want], self.at)?;
        if read == 0 && want > 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.at += read as u64;
        Ok(read)
    }
}

/// a file under construction
struct Part {
    file: File,
    len: u64,
    unsynced: u64,
    failed: bool,
}

impl Part {
    /// an error makes the part unusable: a sync that failed says nothing when it is repeated
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("base file failed on a prior write"));
        }
        let result = self.write(bytes);
        self.failed = result.is_err();
        result
    }

    fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let (now, later) =
                bytes.split_at(bytes.len().min((SYNC_STEP - self.unsynced) as usize));
            self.file.write_all(now)?;
            self.len += now.len() as u64;
            self.unsynced += now.len() as u64;
            if self.unsynced == SYNC_STEP {
                sync(&self.file)?;
                self.unsynced = 0;
            }
            bytes = later;
        }
        Ok(())
    }
}

/// removes the file of a take that got no name
struct Abandon(Option<(PathBuf, File)>);

impl Drop for Abandon {
    fn drop(&mut self) {
        if let Some((path, file)) = &self.0
            && let Err(error) = remove_same(path, file)
        {
            tracing::warn!(%error, "base file of a failed take stays");
        }
    }
}

/// a base file that this node writes from the RDB of its own backend
pub struct Take {
    part: Part,
    path: PathBuf,
    hash: Sha256,
    abandon: Abandon,
}

impl Take {
    /// the next bytes of the RDB
    pub fn write(&mut self, rdb: &[u8]) -> io::Result<()> {
        self.part.append(rdb)?;
        self.hash.update(rdb);
        Ok(())
    }

    /// writes the rest of the file and syncs it, unless `room` refuses the bytes of that rest before the
    /// first one. the CRC64 of the RDB is checked by who reads the stream. between this and
    /// `BaseDir::publish` the node makes its log durable, so that the file never lies above a recovered log
    pub fn finish(
        mut self,
        table: &TouchTable,
        meta: &BaseMeta,
        room: impl FnOnce(u64) -> io::Result<()>,
    ) -> Result<Ready, Refusal> {
        let rdb_len = self.part.len - MAGIC.len() as u64;
        let encode_error = |error: postcard::Error| Refusal::Io(io::Error::other(error));
        // what a reader would refuse is not written
        table.check(meta.next)?;
        let table = postcard::to_allocvec(table).map_err(encode_error)?;
        let meta = postcard::to_allocvec(meta).map_err(encode_error)?;
        decode_meta(&meta)?;
        room((table.len() + meta.len() + TAIL_LEN) as u64).map_err(Refusal::Io)?;
        self.write(&table)?;
        self.write(&meta)?;
        let layout = Layout {
            rdb_len,
            table_len: table.len() as u64,
            meta_len: u32::try_from(meta.len()).map_err(|_| damaged("the meta is too long"))?,
            meta_crc: crc32fast::hash(&meta),
            sha256: self.hash.finalize().into(),
        };
        self.part.append(&layout.encode())?;
        sync(&self.part.file)?;
        Ok(Ready {
            file: BaseFile::read(self.part.file, self.path)?,
            abandon: self.abandon,
        })
    }
}

/// a base file that a peer sends
pub struct Download {
    part: Part,
    path: PathBuf,
    next: Slot,
    len: u64,
    sha256: Sha256Value,
}

impl Download {
    /// where the peer goes on
    pub fn offset(&self) -> u64 {
        self.part.len
    }

    /// so many bytes are free in the directory
    pub(super) fn check_space(&self, free: u64) -> io::Result<()> {
        let need = self.len - self.offset();
        if free < need {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!("base_dir has {free} bytes free, the download needs {need}"),
            ));
        }
        Ok(())
    }

    /// no space after the check: resume only through the last successful sync. A failed
    /// truncation or any other error leaves no part to resume.
    pub fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() as u64 > self.len - self.part.len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "more bytes than the offer said",
            ));
        }
        self.part.append(bytes).inspect_err(|error| {
            if error.kind() == io::ErrorKind::StorageFull {
                match self.part.file.set_len(self.part.len - self.part.unsynced) {
                    Ok(()) => return,
                    Err(error) => {
                        tracing::warn!(%error, "could not shorten a download in base_dir")
                    }
                }
            }
            if let Err(error) = remove_same(&self.path, &self.part.file) {
                tracing::warn!(%error, "part of a failed download stays");
            }
        })
    }
}

/// a complete, checked and synced file that waits for its name. dropped without one, the file of a take
/// is removed and a download stays: `BaseDir::resume_downloads` gives it again
pub struct Ready {
    file: BaseFile,
    abandon: Abandon,
}

impl Ready {
    pub fn file(&self) -> &BaseFile {
        &self.file
    }
}

/// what the WAL beside a base directory holds
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalState {
    /// there is none yet
    New,
    WithoutLineage,
    WithLineage,
}

/// the good files of a directory by what they claim, each list ascending. nothing is removed and no log is
/// cut on the strength of a list: that takes a `Verified`
#[derive(Debug, Default)]
pub struct Listing {
    /// base <= next <= cursor
    pub kept: Vec<BaseFile>,
    /// above the cursor: a donor file when the install record of the WAL names its next and sha256,
    /// else an own file that outlived the end of the log
    pub waiting: Vec<BaseFile>,
    pub below: Vec<BaseFile>,
    /// the files that are not good
    pub refused: Vec<(PathBuf, Refusal)>,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Name {
    Base(Slot),
    Bad,
    Take,
    Download { next: Slot, prefix: String },
}

impl Name {
    fn parse(name: &str) -> Option<Self> {
        let slot = |digits: &str| {
            let exact = digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit());
            exact.then(|| digits.parse().ok()).flatten()
        };
        if name == TAKE_NAME {
            return Some(Self::Take);
        }
        match name.rsplit_once('.')? {
            (stem, "vrbase") => slot(stem).map(Self::Base),
            (stem, "bad") => slot(stem).map(|_| Self::Bad),
            (stem, "part") => {
                let (next, prefix) = stem.split_once('-')?;
                (prefix.len() == PREFIX_LEN && is_hex(prefix)).then_some(Self::Download {
                    next: slot(next)?,
                    prefix: prefix.to_owned(),
                })
            }
            _ => None,
        }
    }
}

/// extra space in use while a take or transfer writes the next file
pub(crate) fn unfinished(dir: &Path) -> std::io::Result<u64> {
    let mut bytes = 0u64;
    for item in std::fs::read_dir(dir)? {
        let item = item?;
        let name = item.file_name();
        if matches!(
            name.to_str().and_then(Name::parse),
            Some(Name::Take | Name::Download { .. })
        ) {
            // a file that got its name or went away since the listing is unfinished no more
            match item.metadata() {
                Ok(meta) if meta.is_file() => bytes = bytes.saturating_add(meta.len()),
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
    }
    Ok(bytes)
}

/// the old lineage is proved below cursor. the new lineage starts at next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Prior {
    pub(crate) lineage: Lineage,
    pub(crate) cursor: Slot,
    pub(crate) next: Slot,
}

/// the base directory of one node. who opens it holds the lock of the WAL that it belongs to
pub struct BaseDir {
    dir: PathBuf,
    /// earlier histories admitted only for a file already kept by this wal
    pub(crate) prior: Vec<Prior>,
    pub(crate) restored: Option<First>,
    /// held while names change or a list of them is judged
    names: Mutex<()>,
    /// files that became the `.bad` file since the start
    aside: AtomicU64,
}

impl BaseDir {
    pub(crate) fn path(&self) -> &Path {
        &self.dir
    }

    /// check the directory before a restore changes it or reaches its backend
    pub(crate) fn unfinished_restore(
        dir: &Path,
        wanted: Origin,
        retry: Option<Lineage>,
    ) -> anyhow::Result<Option<BaseFile>> {
        let mut previous = None;
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            anyhow::ensure!(
                retry.is_some() && entry.file_type()?.is_file(),
                "base_dir is in use without a matching restore in wal_dir"
            );
            if name == RESTORE_PART {
                continue;
            }
            let file = BaseFile::inspect(&entry.path())?;
            let slot = file.meta().next;
            anyhow::ensure!(
                name == format!("{slot:020}.vrbase").as_str()
                    && file.meta().origin == wanted
                    && Some(file.meta().lineage) == retry
                    && previous.is_none(),
                "base_dir contains a file that is not from this restore in wal_dir"
            );
            previous = Some(file);
        }
        Ok(previous)
    }

    /// publish under the offline WAL lock, after checking the only possible previous file
    pub(crate) fn publish_restore(
        &self,
        mut ready: Ready,
        points: &crate::failpoints::Failpoints,
    ) -> anyhow::Result<()> {
        ready.file.check()?;
        #[cfg(test)]
        crate::wal::power::synced_file(&ready.file.file);
        let path = self.final_path(ready.file.meta.next);
        fs::rename(&ready.file.path, path)?;
        ready.abandon.0 = None;
        points.hit(crate::failpoints::Failpoint::BeforeRestoreBaseSync);
        sync_directory(&self.dir)?;
        #[cfg(test)]
        crate::wal::power::synced_dir(&self.dir);
        Ok(())
    }

    /// applies the rules that tie the directory to its WAL, before anything in it is touched. a new WAL
    /// gets its directory first: the other order could leave a WAL whose start is refused
    pub fn open(dir: &Path, wal: WalState) -> io::Result<Self> {
        let holds_entry = match fs::read_dir(dir) {
            Ok(mut entries) => Some(entries.next().transpose()?.is_some()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(at(dir, &error)),
        };
        match (wal, holds_entry) {
            (WalState::WithLineage, Some(_)) | (WalState::WithoutLineage, Some(false)) => {}
            (WalState::New, None) => create_directory(dir, Fsync::Always)?,
            // the attempt that made it can have ended before it was durable
            (WalState::New, Some(false)) => {
                let parent = dir.parent().filter(|path| !path.as_os_str().is_empty());
                sync_directory(parent.unwrap_or(Path::new(".")))?;
            }
            (WalState::New | WalState::WithoutLineage, Some(true)) => {
                return Err(io::Error::other(format!(
                    "base directory {} is not empty, and the WAL has no lineage: its files come from \
                     an earlier life of this node or from another one. Keep them. For an unfinished restore, run the restore again with the original wal_dir",
                    dir.display()
                )));
            }
            (WalState::WithoutLineage | WalState::WithLineage, None) => {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "base directory {} is missing beside its WAL. is the volume mounted?",
                        dir.display()
                    ),
                ));
            }
        }
        let opened = Self {
            dir: dir.to_owned(),
            prior: Vec::new(),
            restored: None,
            names: Mutex::new(()),
            aside: AtomicU64::new(0),
        };
        remove_if_there(&dir.join(TAKE_NAME))?;
        remove_if_there(&dir.join(REFUSED_TEMP))?;
        Ok(opened)
    }

    /// how many files this process took out of use
    pub fn set_aside_total(&self) -> u64 {
        self.aside.load(Relaxed)
    }

    fn lock(&self) -> MutexGuard<'_, ()> {
        self.names.lock().expect("base directory poisoned")
    }

    /// starts the file of a take. a node runs one take at a time
    pub fn take(&self) -> io::Result<Take> {
        self.take_at(TAKE_NAME)
    }

    pub(crate) fn restore_take(&self) -> io::Result<Take> {
        self.take_at(RESTORE_PART)
    }

    fn take_at(&self, name: &str) -> io::Result<Take> {
        let path = self.dir.join(name);
        remove_if_there(&path)?;
        let file = private_file().read(true).create_new(true).open(&path)?;
        let own = file.try_clone()?;
        let mut take = Take {
            part: Part {
                file,
                len: 0,
                unsynced: 0,
                failed: false,
            },
            abandon: Abandon(Some((path.clone(), own))),
            path,
            hash: Sha256::new(),
        };
        take.write(MAGIC)?;
        Ok(take)
    }

    /// ends the take that runs: its file gets no name after this
    pub fn abandon_take(&self) -> io::Result<()> {
        remove_if_there(&self.dir.join(TAKE_NAME))
    }

    fn final_path(&self, next: Slot) -> PathBuf {
        self.dir.join(format!("{next:020}.vrbase"))
    }

    /// gives a file its final name, durably before it returns, after it has read the file once more: a
    /// download can have waited for long. it takes the place of a good file of this node with the same
    /// `next`, but never of anything else; who has the old one open goes on with the old bytes. when the
    /// same file is there already, nothing is renamed
    pub fn publish(&self, ready: Ready, expected: &Expected) -> Result<BaseFile, Refusal> {
        self.publish_if(ready, expected, || Ok(()))
    }

    /// `publish`, if `decide` allows it. it is asked last, and what it gives is held until the name is durable:
    /// that takes one rename and one sync of the directory
    pub fn publish_if<G>(
        &self,
        mut ready: Ready,
        expected: &Expected,
        decide: impl FnOnce() -> Result<G, Refusal>,
    ) -> Result<BaseFile, Refusal> {
        // it reads GBs, and an open that asks for the files does not wait for that
        let whole = ready.file.check();
        let _names = self.lock();
        let next = ready.file.meta.next;
        let refused = self.refused()?;
        if !is_same(&ready.file.path, &ready.file.file)? {
            return Err(Refusal::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} is another file by now", ready.file.path.display()),
            )));
        }
        let judged = ready.file.check_use(next, expected, &refused, None);
        if let Err(refusal) = judged.and(whole) {
            if matches!(refusal, Refusal::BadRdb { .. }) {
                self.set_aside(&ready.file.path, &ready.file.file, &refusal)?;
            } else if !matches!(refusal, Refusal::Io(_)) {
                remove_same(&ready.file.path, &ready.file.file)?;
            }
            return Err(refusal);
        }
        let path = self.final_path(next);
        if let Some(there) = self.good_file_at(&path, expected, &refused)?
            && there.sha256() == ready.file.sha256()
        {
            // who gave it this name can have ended before a sync
            sync(&there.file)?;
            sync_directory(&self.dir)?;
            remove_same(&ready.file.path, &ready.file.file)?;
            return decide().map(|_| there);
        }
        let _decided = decide()?;
        fs::rename(&ready.file.path, &path)?;
        ready.abandon.0 = None;
        ready.file.path = path;
        sync_directory(&self.dir)?;
        Ok(ready.file)
    }

    /// None when the name is free. anything but a good file is an error, so that nobody replaces it. a
    /// damaged file of this node leaves its name by a scrub
    fn good_file_at(
        &self,
        path: &Path,
        expected: &Expected,
        refused: &[Sha256Value],
    ) -> Result<Option<BaseFile>, Refusal> {
        let taken = |why: String| {
            let path = path.display();
            Refusal::Unusable(format!("{path} is taken by a file that is not good: {why}"))
        };
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(at(path, &error).into()),
            Ok(metadata) if !metadata.is_file() => return Err(taken("no regular file".to_owned())),
            Ok(_) => {}
        }
        let judge = || {
            let file = BaseFile::inspect(path)?;
            if let Err(error) = self.judge_use(&file, expected, refused) {
                if matches!(error, Refusal::BadRdb { .. }) {
                    self.set_aside(path, &file.file, &error)?;
                }
                return Err(error);
            }
            Ok(file)
        };
        match judge() {
            Ok(file) => Ok(Some(file)),
            Err(Refusal::Io(error)) => Err(at(path, &error).into()),
            Err(error @ Refusal::BadRdb { .. }) => Err(Refusal::Unusable(format!(
                "{} was set aside: {error}",
                path.display()
            ))),
            Err(refusal) => Err(taken(refusal.to_string())),
        }
    }

    /// starts or resumes the download of an offered file. there is at most one complete download, which
    /// nobody writes to again, and one unfinished one. so a complete one refuses every other offer until
    /// it got its name or was discarded, and an unfinished one goes when another begins.
    ///
    /// a download that is complete already is resumed at its end, and `complete` judges it again
    pub fn download(&self, next: Slot, len: u64, sha256: Sha256Value) -> Result<Download, Refusal> {
        let _names = self.lock();
        if self.refused()?.contains(&sha256) {
            return Err(refused_value(&sha256));
        }
        let another_length = |here: u64| {
            Refusal::Unusable(format!(
                "an offer of {len} bytes, and {here} bytes of the same file are here"
            ))
        };
        let prefix = &hex(&sha256)[..PREFIX_LEN];
        let path = self.dir.join(format!("{next:020}-{prefix}.part"));
        let mut complete = None;
        let mut unfinished = Vec::new();
        for (name, other) in self.names()? {
            if !matches!(name, Name::Download { .. }) {
                continue;
            }
            match BaseFile::inspect(&other) {
                Ok(file) if other == path && file.sha256() == sha256 => {
                    if file.file_len() != len {
                        return Err(another_length(file.file_len()));
                    }
                    complete = Some(file.file);
                }
                Ok(_) | Err(Refusal::Unusable(_) | Refusal::Busy(_) | Refusal::BadRdb { .. }) => {
                    return Err(Refusal::Busy(format!(
                        "{} is complete and waits for its name",
                        other.display()
                    )));
                }
                Err(Refusal::Io(error)) => return Err(at(&other, &error).into()),
                Err(Refusal::Damaged(_)) if other != path => unfinished.push(other),
                Err(Refusal::Damaged(_)) => {}
            }
        }
        for other in unfinished {
            remove_if_there(&other)?;
        }
        let (file, here) = match complete {
            Some(file) => (file, len),
            None => {
                is_regular(&path)?;
                let file = private_file()
                    .read(true)
                    .append(true)
                    .create(true)
                    .open(&path)?;
                let here = file.metadata()?.len();
                if here > len {
                    return Err(another_length(here));
                }
                // the last connection can have ended short of a sync step: the next step counts from
                // here. after a sync that failed nothing is known about these bytes
                if here > 0
                    && let Err(error) = sync(&file)
                {
                    remove_same(&path, &file)?;
                    return Err(error.into());
                }
                (file, here)
            }
        };
        Ok(Download {
            part: Part {
                file,
                len: here,
                unsynced: 0,
                failed: false,
            },
            path,
            next,
            len,
            sha256,
        })
    }

    /// checks a complete download in full and makes it and its name durable, so that the WAL can name it
    /// before it is published. a sealed file with a bad RDB becomes .bad. other failed downloads
    /// are deleted. one that lacks bytes stays
    pub fn complete(&self, download: Download, expected: &Expected) -> Result<Ready, Refusal> {
        if download.part.len != download.len {
            return Err(Refusal::Io(io::Error::other(format!(
                "{} of {} bytes are here",
                download.part.len, download.len
            ))));
        }
        self.judge_download(&download.path, download.next, expected, |sha256| {
            *sha256 == download.sha256
        })
    }

    /// deletes a complete file that gets no name
    pub fn discard(&self, ready: Ready) -> io::Result<()> {
        let _names = self.lock();
        remove_same(&ready.file.path, &ready.file.file)
    }

    /// while no download runs: the complete one that still waits for its name. an unfinished one is
    /// deleted when it got no byte for longer than `keep`
    pub fn resume_downloads(&self, expected: &Expected, keep: Duration) -> io::Result<Vec<Ready>> {
        let mut ready = Vec::new();
        for (name, path) in self.names()? {
            let Name::Download { next, prefix } = name else {
                continue;
            };
            if is_complete(&path) {
                match self.judge_download(&path, next, expected, |sha256| {
                    hex(sha256).starts_with(&prefix)
                }) {
                    Ok(file) => ready.push(file),
                    Err(Refusal::Io(error)) => return Err(at(&path, &error)),
                    Err(error) => {
                        tracing::warn!(path = %path.display(), %error, "downloaded base file");
                    }
                }
            } else if fs::metadata(&path)?
                .modified()?
                .elapsed()
                .is_ok_and(|age| age > keep)
            {
                remove_if_there(&path)?;
            }
        }
        Ok(ready)
    }

    fn judge_download(
        &self,
        path: &Path,
        next: Slot,
        expected: &Expected,
        is_offered: impl Fn(&Sha256Value) -> bool,
    ) -> Result<Ready, Refusal> {
        let refused = self.refused()?;
        let file = File::open(path)?;
        let judge = || {
            let base = BaseFile::read(file.try_clone()?, path.to_owned())?;
            // the process that wrote it can have ended before its last sync
            sync(&file)?;
            if !is_offered(&base.layout.sha256) {
                return Err(damaged("another sha256 than that of the offer"));
            }
            // a crash may have left the download between recording the refusal and the rename.
            if refused.contains(&base.sha256()) {
                let _names = self.lock();
                self.set_bad(path, &file, &self.final_path(next))?;
                return Err(refused_value(&base.sha256()));
            }
            base.check_use(next, expected, &refused, None)?;
            base.check()?;
            Ok(base)
        };
        match judge() {
            Ok(base) => {
                sync_directory(&self.dir)?;
                Ok(Ready {
                    file: base,
                    abandon: Abandon(None),
                })
            }
            Err(Refusal::Io(error)) => Err(Refusal::Io(error)),
            Err(refusal @ Refusal::BadRdb { .. }) => {
                let _names = self.lock();
                self.set_aside(path, &file, &refusal)?;
                Err(refusal)
            }
            Err(refusal) => {
                remove_same(path, &file)?;
                Err(refusal)
            }
        }
    }

    /// the files with a final name, by their tail and meta. before a use, `verify` reads all bytes
    pub fn list(&self, expected: &Expected, base: Slot, cursor: Slot) -> io::Result<Listing> {
        let _names = self.lock();
        self.judge_names(expected, base, cursor)
    }

    fn judge_names(&self, expected: &Expected, base: Slot, cursor: Slot) -> io::Result<Listing> {
        // a publish can have ended between its rename and its sync: what is listed is durable
        sync_directory(&self.dir)?;
        let refused = self.refused()?;
        let mut listing = Listing::default();
        for (name, path) in self.names()? {
            let Name::Base(next) = name else {
                continue;
            };
            match BaseFile::inspect(&path).and_then(|file| {
                file.check_use(next, expected, &refused, Some(self))
                    .map(|()| file)
            }) {
                Ok(file) if next < base => listing.below.push(file),
                Ok(file) if next > cursor => listing.waiting.push(file),
                Ok(file) => listing.kept.push(file),
                Err(refusal) => listing.refused.push((path, refusal)),
            }
        }
        Ok(listing)
    }

    /// when the log begins at the file that was read, no file below it is needed: removes the good ones, but
    /// none whose `next` is in `held`. when the file that was read has lost its name, nothing goes
    pub fn remove_below(
        &self,
        read: &Verified,
        expected: &Expected,
        held: &[Slot],
    ) -> io::Result<()> {
        let _names = self.lock();
        let BaseFile {
            path, file, meta, ..
        } = &read.file;
        if !is_same(path, file)? {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} is another file by now", path.display()),
            ));
        }
        // not synced: a name that comes back after a loss of power is removed again
        for file in self.judge_names(expected, meta.next, Slot::MAX)?.below {
            if !held.contains(&file.meta.next) {
                remove_same(&file.path, &file.file)?;
            }
        }
        Ok(())
    }

    /// whether a file is a good one of this directory, by all its bytes as they are now
    fn judge_use(
        &self,
        file: &BaseFile,
        expected: &Expected,
        refused: &[Sha256Value],
    ) -> Result<TouchTable, Refusal> {
        let next = file.meta.next;
        if file.path != self.final_path(next) {
            return Err(Refusal::Unusable(format!(
                "{} is not the name of a base file at {next} of this node",
                file.path.display()
            )));
        }
        file.check_use(next, expected, refused, Some(self))?;
        file.check()
    }

    /// reads all bytes of a file before it is used. a damaged one becomes the `.bad` file
    pub fn verify(&self, file: BaseFile, expected: &Expected) -> Result<Verified, Refusal> {
        let table = self.read(&file, expected)?;
        Ok(Verified { file, table })
    }

    /// `verify` for a file that was read before
    pub fn read(&self, file: &BaseFile, expected: &Expected) -> Result<TouchTable, Refusal> {
        let judged = self.judge_use(file, expected, &self.refused()?);
        if let Err(refusal) = &judged {
            let _names = self.lock();
            self.set_aside(&file.path, &file.file, refusal)?;
        }
        judged
    }

    /// after a load whose marker is not that of the file, or when its t_eff is not that of the log: it
    /// becomes the `.bad` file, and no file with its sha256 is accepted again. the value comes first: a
    /// crash between the two leaves a file that is refused, and not one that is fetched again
    pub fn reject(&self, file: &BaseFile) -> io::Result<()> {
        let _names = self.lock();
        self.refuse(file.sha256())?;
        self.set_bad(&file.path, &file.file, &self.final_path(file.meta.next))
    }

    /// for an open of the backend: the good files by their tail and meta, ascending, wherever the log
    /// stands. a damaged one and one whose value is refused lose their name. a file about which nothing is
    /// known is an error, and never a missing one
    pub fn candidates(&self, expected: &Expected) -> io::Result<Vec<BaseFile>> {
        let _names = self.lock();
        let Listing { kept, refused, .. } = self.judge_names(expected, 0, Slot::MAX)?;
        for (path, refusal) in refused {
            match refusal {
                Refusal::Io(error) if error.kind() == io::ErrorKind::NotFound => {}
                Refusal::Io(error) => return Err(at(&path, &error)),
                refusal => self.set_aside(&path, &File::open(&path)?, &refusal)?,
            }
        }
        Ok(kept)
    }

    /// reads all bytes of each file with a final name and returns those that are not good. a damaged one
    /// becomes the `.bad` file, but its value is not refused: the same file with its right bytes is good
    pub fn scrub(&self, expected: &Expected) -> io::Result<Vec<(PathBuf, Refusal)>> {
        let mut found = Vec::new();
        let refused = self.refused()?;
        for (name, path) in self.names()? {
            let Name::Base(next) = name else {
                continue;
            };
            let file = match File::open(&path) {
                Ok(file) => file,
                // removed since the names were read
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    found.push((path, error.into()));
                    continue;
                }
            };
            let result = BaseFile::read(file.try_clone()?, path.clone()).and_then(|base| {
                base.check_use(next, expected, &refused, Some(self))?;
                base.check()
            });
            if let Err(refusal) = result {
                let _names = self.lock();
                self.set_aside(&path, &file, &refusal)?;
                found.push((path, refusal));
            }
        }
        Ok(found)
    }

    /// reports a file that is not good, and takes the name of a damaged one away
    fn set_aside(&self, path: &Path, file: &File, refusal: &Refusal) -> io::Result<()> {
        tracing::warn!(path = %path.display(), %refusal, "base file");
        match refusal {
            Refusal::BadRdb { next, sha256, .. } => {
                self.refuse(*sha256)?;
                self.set_bad(path, file, &self.final_path(*next))?;
            }
            Refusal::Damaged(_) => self.set_bad(path, file, path)?,
            _ => {}
        }
        Ok(())
    }

    /// renames `file` to the only `.bad` file, unless another file has its name by now. the caller has
    /// locked the names, as for `refuse`
    fn set_bad(&self, path: &Path, file: &File, final_path: &Path) -> io::Result<()> {
        if !is_same(path, file)? {
            return Ok(());
        }
        for (name, other) in self.names()? {
            if name == Name::Bad {
                fs::remove_file(other)?;
            }
        }
        fs::rename(path, final_path.with_extension("bad"))?;
        self.aside.fetch_add(1, Relaxed);
        sync_directory(&self.dir)
    }

    /// the sha256 values that this node never accepts or loads again, the oldest first. a list that
    /// cannot be read is an error and never an empty list
    pub fn refused(&self) -> io::Result<Vec<Sha256Value>> {
        Self::refused_in(&self.dir)
    }

    /// `refused` of a node that is stopped
    pub(crate) fn refused_in(dir: &Path) -> io::Result<Vec<Sha256Value>> {
        let path = dir.join(REFUSED_NAME);
        if !is_regular(&path)? {
            return Ok(Vec::new());
        }
        let file = File::open(&path).map_err(|error| at(&path, &error))?;
        let mut text = Vec::new();
        let longest = MAX_REFUSED * (HEX_LEN + 1);
        file.take(longest as u64 + 1)
            .read_to_end(&mut text)
            .map_err(|error| at(&path, &error))?;
        parse_refused(&text).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: not a list of refused base files", path.display()),
            )
        })
    }

    /// a value that is there already is written again: the attempt that wrote it can have failed after
    /// its rename
    fn refuse(&self, sha256: Sha256Value) -> io::Result<()> {
        let mut values = self.refused()?;
        values.retain(|value| *value != sha256);
        values.push(sha256);
        let newest = &values[values.len().saturating_sub(MAX_REFUSED)..];
        let text: String = newest.iter().map(|value| hex(value) + "\n").collect();
        let temp = self.dir.join(REFUSED_TEMP);
        remove_if_there(&temp)?;
        let mut file = private_file().create_new(true).open(&temp)?;
        file.write_all(text.as_bytes())?;
        sync(&file)?;
        fs::rename(&temp, self.dir.join(REFUSED_NAME))?;
        sync_directory(&self.dir)
    }

    /// the regular files that belong to this module, ascending
    fn names(&self) -> io::Result<Vec<(Name, PathBuf)>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.dir).map_err(|error| at(&self.dir, &error))? {
            let entry = entry?;
            if entry.file_type()?.is_file()
                && let Some(name) = entry.file_name().to_str().and_then(Name::parse)
            {
                names.push((name, entry.path()));
            }
        }
        names.sort();
        Ok(names)
    }
}

/// writes a finished take to a name outside of its directory, which can be another volume, durably and never in
/// the place of another file: `to` is a hard link to `part`, and a link fails where anything has the name. `part`
/// is removed before the return, unless another file has its name by then. `room` is asked before each step, with
/// the bytes of the step. `decide` as in `publish_if`, and what it gave comes back, so the caller still holds it when it tells of the name
pub fn copy_out<G>(
    ready: &Ready,
    part: &Path,
    to: &Path,
    room: impl Fn(u64) -> io::Result<()>,
    decide: impl FnOnce() -> Result<G, Refusal>,
) -> Result<G, Refusal> {
    ready.file.check()?;
    let mut file = private_file().create_new(true).open(part)?;
    let _part = Abandon(Some((part.to_owned(), file.try_clone()?)));
    let mut bytes = Section {
        file: &ready.file.file,
        at: 0,
        end: ready.file.file_len(),
    };
    while bytes.at < bytes.end {
        room(SYNC_STEP.min(bytes.end - bytes.at))?;
        io::copy(&mut Read::by_ref(&mut bytes).take(SYNC_STEP), &mut file)?;
        sync(&file)?;
    }
    let decided = decide()?;
    fs::hard_link(part, to).map_err(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => {
            Refusal::Unusable(format!("{} is there already", to.display()))
        }
        _ => at(to, &error).into(),
    })?;
    // the link takes the file by its name, and who can write in the directory can have put another one there. it is
    // not ours to remove
    if !is_same(to, &file)? {
        return Err(Refusal::Unusable(format!(
            "{} is not what this node wrote, because somebody replaced {}. both stay: do not use them",
            to.display(),
            part.display()
        )));
    }
    let parent = to.parent().filter(|path| !path.as_os_str().is_empty());
    if let Err(error) = sync_directory(parent.unwrap_or(Path::new("."))) {
        // a name that a loss of power can take back is not told, and does not stay
        remove_same(to, &file)?;
        return Err(error.into());
    }
    Ok(decided)
}

/// None for anything but one or more whole lines, each a value in lowercase hex
fn parse_refused(text: &[u8]) -> Option<Vec<Sha256Value>> {
    let (lines, rest) = text.as_chunks::<{ HEX_LEN + 1 }>();
    if lines.is_empty() || !rest.is_empty() || lines.len() > MAX_REFUSED {
        return None;
    }
    lines
        .iter()
        .map(|line| match line {
            [digits @ .., b'\n'] => unhex(digits),
            _ => None,
        })
        .collect()
}

fn is_hex(digits: &str) -> bool {
    digits
        .bytes()
        .all(|digit| matches!(digit, b'0'..=b'9' | b'a'..=b'f'))
}

fn unhex(digits: &[u8; HEX_LEN]) -> Option<Sha256Value> {
    let nibble = |digit: u8| match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        _ => None,
    };
    let mut value = Sha256Value::default();
    for (byte, [high, low]) in value.iter_mut().zip(digits.as_chunks().0) {
        *byte = nibble(*high)? << 4 | nibble(*low)?;
    }
    Some(value)
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// whether a download has its tail and its meta. the lengths in a tail add up for no other prefix of a
/// file, but by an accident that the sha256 finds
fn is_complete(path: &Path) -> bool {
    !matches!(BaseFile::inspect(path), Err(Refusal::Damaged(_)))
}

/// every sync of this module but those of a new directory
fn sync(file: &File) -> io::Result<()> {
    #[cfg(test)]
    tests::before_sync(file)?;
    file.sync_all()
}

fn sync_directory(dir: &Path) -> io::Result<()> {
    sync(&File::open(dir)?)
}

/// whether `path` still names the open `file`. what was read of a file says nothing about another one
/// that got its name since
fn is_same(path: &Path, file: &File) -> io::Result<bool> {
    let open = file.metadata()?;
    match fs::symlink_metadata(path) {
        Ok(named) => Ok((named.dev(), named.ino()) == (open.dev(), open.ino())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(at(path, &error)),
    }
}

/// false: nothing has this name. an open of anything but a regular file is an error: one of a pipe would wait
/// for ever
fn is_regular(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(at(path, &io::Error::other("no regular file"))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(at(path, &error)),
    }
}

fn remove_same(path: &Path, file: &File) -> io::Result<()> {
    if is_same(path, file)? {
        remove_if_there(path)?;
    }
    Ok(())
}

fn remove_if_there(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(at(path, &error)),
        _ => Ok(()),
    }
}

fn at(path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::{Cell, RefCell};
    use std::os::unix::fs::PermissionsExt;

    use valkeyraft_core::config::ConfigState;

    use super::*;

    const LINEAGE: Lineage = [7; 16];

    thread_local! {
        /// whether it was a directory, and the length of the file
        static SYNCS: RefCell<Vec<(bool, u64)>> = const { RefCell::new(Vec::new()) };
        static DIRECTORY_FAILS: Cell<bool> = const { Cell::new(false) };
        static FILE_FULL: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn before_sync(file: &File) -> io::Result<()> {
        let metadata = file.metadata()?;
        if !metadata.is_dir() && FILE_FULL.replace(false) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        if metadata.is_dir() && DIRECTORY_FAILS.get() {
            return Err(io::Error::other("the directory is not durable"));
        }
        SYNCS.with_borrow_mut(|syncs| syncs.push((metadata.is_dir(), metadata.len())));
        Ok(())
    }

    /// the syncs since the last call
    fn syncs() -> Vec<(bool, u64)> {
        SYNCS.take()
    }

    /// two nodes of one level take the same base files: the guard of the versions
    #[test]
    fn the_base_files_that_load_are_those_of_level_1() {
        assert_eq!(
            (IMPORTS, RDB_START),
            (&[("9.2.2", 81)][..], &b"VALKEY081"[..]),
            "the backend and RDB versions of a base file changed. if that is meant: before 1.0.0 change \
             the held value in the same commit, from 1.0.0 on it needs a new level"
        );
    }

    fn expected() -> Expected {
        Expected {
            cluster_name: "ring".to_owned(),
            lineage: LINEAGE,
            levels: 1..=2,
            profile: "profile v1".to_owned(),
        }
    }

    pub(crate) fn meta(next: Slot) -> BaseMeta {
        BaseMeta {
            version: VERSION,
            cluster_name: "ring".to_owned(),
            lineage: LINEAGE,
            level: 1,
            profile: "profile v1".to_owned(),
            backend_version: "9.2.2".to_owned(),
            rdb_version: 81,
            next,
            marker: Some((next - 1, 5000)),
            t_eff: 5000,
            needed_from: None,
            config: ConfigBase {
                at: next,
                ..ConfigBase::genesis(3)
            },
            taken_by: 1,
            taken_ms: 6000,
            origin: Origin::Take,
            source: None,
        }
    }

    /// the shape of a table in a file
    type Listed = (Vec<(u32, Slot)>, [Slot; 16], Slot);

    fn listed() -> Listed {
        let mut dbs = [0; 16];
        dbs[15] = 3;
        let last = WATCH_BUCKETS as u32 - 1;
        (vec![(0, 1), (9, 3), (last, 2)], dbs, 0)
    }

    fn table() -> TouchTable {
        let (buckets, dbs, all) = listed();
        let mut table = TouchTable {
            dbs,
            all,
            ..TouchTable::default()
        };
        for (bucket, slot) in buckets {
            table.buckets[bucket as usize] = slot;
        }
        table
    }

    /// one key in two tables is one bucket, and one table is one row of bytes: the guard of both.
    /// the numbers come from another program
    #[test]
    fn the_table_of_watch_is_that_of_level_1() {
        let long = [b'x'; 100];
        let keys = [
            (0, &b""[..]),
            (0, b"a"),
            (1, b"a"),
            (15, b"key:{1}"),
            (0, &long),
        ];
        assert_eq!(
            (WATCH_BUCKETS, keys.map(|(db, key)| watch_bucket(db, key))),
            (
                4_194_304,
                [1_805_570, 35_482, 3_721_555, 1_933_627, 3_728_607]
            ),
            "the bucket of a key changed, and two nodes of level 1 would give two verdicts. if that is \
             meant: before 1.0.0 change the held values in the same commit, from 1.0.0 on it needs a new \
             level, which folds or doubles the table (decisions C13)"
        );
        let held = b"\x03\x00\x01\x09\x03\xff\xff\xff\x01\x02\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x03\0";
        let bytes = postcard::to_allocvec(&table()).unwrap();
        assert_eq!(
            bytes, held,
            "a change of these bytes is a new version of the file"
        );
        assert_eq!(bytes, postcard::to_allocvec(&listed()).unwrap());
        assert_eq!(decode_table(&bytes, 3).unwrap(), table());
    }

    /// two files with another body have another sha256
    pub(crate) fn rdb(body: &str) -> Vec<u8> {
        let mut bytes = [RDB_START, body.as_bytes(), &[RDB_END]].concat();
        bytes.extend_from_slice(&rdb_crc64(0, &bytes).to_le_bytes());
        bytes
    }

    /// a file with right checksums, whatever its parts hold
    fn encode(rdb: &[u8], table: &[u8], meta: &[u8]) -> Vec<u8> {
        let covered = [MAGIC, rdb, table, meta].concat();
        let layout = Layout {
            rdb_len: rdb.len() as u64,
            table_len: table.len() as u64,
            meta_len: meta.len() as u32,
            meta_crc: crc32fast::hash(meta),
            sha256: Sha256::digest(&covered).into(),
        };
        [covered, layout.encode()].concat()
    }

    pub(crate) fn encode_meta(meta: &BaseMeta) -> Vec<u8> {
        encode(
            &rdb("data"),
            &postcard::to_allocvec(&table()).unwrap(),
            &postcard::to_allocvec(meta).unwrap(),
        )
    }

    fn sha256(file: &[u8]) -> Sha256Value {
        file[file.len() - 32..].try_into().unwrap()
    }

    pub(crate) struct Fixture {
        /// removes the directory at the end
        pub(crate) root: tempfile::TempDir,
        dir: BaseDir,
    }

    impl Fixture {
        pub(crate) fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let dir = BaseDir::open(&root.path().join("bases"), WalState::New).unwrap();
            Self { root, dir }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.dir.dir.join(name)
        }

        fn base(&self, next: Slot) -> PathBuf {
            self.path(&format!("{next:020}.vrbase"))
        }

        pub(crate) fn ready(&self, next: Slot, body: &str) -> Ready {
            let mut take = self.dir.take().unwrap();
            take.write(&rdb(body)).unwrap();
            take.finish(&table(), &meta(next), |_| Ok(())).unwrap()
        }

        fn publish(&self, next: Slot, body: &str) -> BaseFile {
            self.dir
                .publish(self.ready(next, body), &expected())
                .unwrap()
        }

        /// the log begins at this file from now on
        fn cut_to(&self, next: Slot, held: &[Slot]) -> io::Result<()> {
            let file = BaseFile::open(&self.base(next)).unwrap();
            let read = self.dir.verify(file, &expected()).unwrap();
            self.dir.remove_below(&read, &expected(), held)
        }

        fn reopen(&mut self) {
            self.dir = BaseDir::open(&self.dir.dir, WalState::WithLineage).unwrap();
        }

        fn files(&self) -> Vec<String> {
            let mut names: Vec<_> = fs::read_dir(&self.dir.dir)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }

        /// the slots of the kept, the waiting and the older files
        fn list(&self, base: Slot, cursor: Slot) -> [Vec<Slot>; 3] {
            let listing = self.dir.list(&expected(), base, cursor).unwrap();
            [listing.kept, listing.waiting, listing.below].map(|files| slots(&files))
        }

        /// the bytes of an offered file, and its complete download
        fn downloaded(&self, bytes: &[u8], next: Slot) -> Download {
            let mut download = self
                .dir
                .download(next, bytes.len() as u64, sha256(bytes))
                .unwrap();
            let offset = download.offset() as usize;
            download.write(&bytes[offset..]).unwrap();
            download
        }
    }

    fn slots(files: &[BaseFile]) -> Vec<Slot> {
        files.iter().map(|file| file.meta.next).collect()
    }

    fn flip(path: &Path, at: u64) {
        let file = private_file().read(true).open(path).unwrap();
        let mut byte = [0];
        file.read_exact_at(&mut byte, at).unwrap();
        file.write_all_at(&[byte[0] ^ 1], at).unwrap();
    }

    fn judge(path: &Path) -> Result<TouchTable, Refusal> {
        BaseFile::inspect(path)?.check()
    }

    #[test]
    fn a_file_comes_back_as_it_was_written() {
        let fixture = Fixture::new();
        let mut take = fixture.dir.take().unwrap();
        // however the stream is cut
        for byte in rdb("data") {
            take.write(&[byte]).unwrap();
        }
        let ready = take.finish(&table(), &meta(4), |_| Ok(())).unwrap();
        let published = fixture.dir.publish(ready, &expected()).unwrap();
        assert_eq!(published.path(), fixture.base(4));
        let bytes = fs::read(fixture.base(4)).unwrap();
        assert_eq!(bytes, encode_meta(&meta(4)));
        let mode = fs::metadata(fixture.base(4)).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);

        let listing = fixture.dir.list(&expected(), 0, 4).unwrap();
        let file = listing.kept.into_iter().next().unwrap();
        assert_eq!(file.meta(), &meta(4));
        assert_eq!(file.meta().needed_from, None);
        assert_eq!(file.sha256(), sha256(&bytes));
        assert_eq!(file.file_len(), bytes.len() as u64);

        let verified = fixture.dir.verify(file, &expected()).unwrap();
        let mut rest = Vec::new();
        verified.bytes(10).read_to_end(&mut rest).unwrap();
        assert_eq!(rest, bytes[10..]);
        assert_eq!(verified.bytes(u64::MAX).read(&mut [0]).unwrap(), 0);
        assert_eq!(verified.table, table());
        let mut read = Vec::new();
        verified.rdb().read_to_end(&mut read).unwrap();
        assert_eq!(read, rdb("data"));
    }

    #[test]
    fn a_dataset_without_an_entry_has_a_file() {
        let fixture = Fixture::new();
        let mut take = fixture.dir.take().unwrap();
        take.write(&rdb("")).unwrap();
        let empty = BaseMeta {
            marker: None,
            t_eff: 0,
            ..meta(1)
        };
        let ready = take
            .finish(&TouchTable::default(), &empty, |_| Ok(()))
            .unwrap();
        ready.file().check().unwrap();
    }

    #[test]
    fn each_changed_byte_and_each_cut_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file");
        let good = encode_meta(&meta(4));
        fs::write(&path, &good).unwrap();
        judge(&path).unwrap();
        for at in 0..good.len() {
            for change in [1, 0x80, 0xff] {
                let mut bytes = good.clone();
                bytes[at] ^= change;
                fs::write(&path, bytes).unwrap();
                let refusal = judge(&path).unwrap_err();
                assert!(matches!(refusal, Refusal::Damaged(_)), "{at}: {refusal}");
            }
        }
        for len in 0..good.len() {
            fs::write(&path, &good[..len]).unwrap();
            assert!(matches!(judge(&path), Err(Refusal::Damaged(_))), "{len}");
        }
        fs::write(&path, [&good[..], &[0]].concat()).unwrap();
        assert!(matches!(judge(&path), Err(Refusal::Damaged(_))));
    }

    /// the files are sparse: a refusal that came after an allocation or a read would take long
    #[test]
    fn lengths_are_checked_before_they_are_used() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file");
        let frame = (MAGIC.len() + TAIL_LEN) as u64;
        let max = u64::MAX;
        for (rdb_len, table_len, meta_len, file_len) in [
            (max, max, u32::MAX, 4096),
            (max, 0, 0, frame - 1),
            (max - frame + 1, 0, 0, 0),
            (max - frame - 5, 3, 3, 0),
            (0, 0, 0, frame),
            (MIN_RDB_LEN - 1, 0, 0, frame + MIN_RDB_LEN - 1),
            (MIN_RDB_LEN, 0, 0, frame + MIN_RDB_LEN + 1),
            (18, MAX_TABLE_LEN + 1, 0, frame + 18 + MAX_TABLE_LEN + 1),
            (18, 1 << 40, 0, frame + 18 + (1 << 40)),
            (
                18,
                0,
                MAX_META_LEN + 1,
                frame + 19 + u64::from(MAX_META_LEN),
            ),
        ] {
            let tail = Layout {
                rdb_len,
                table_len,
                meta_len,
                meta_crc: 0,
                sha256: [0; 32],
            }
            .encode();
            let tail: [u8; TAIL_LEN] = tail.try_into().unwrap();
            assert!(Layout::decode(&tail, file_len).is_err(), "{rdb_len}");
            let file = File::create(&path).unwrap();
            let file_len = file_len.max(TAIL_LEN as u64);
            file.set_len(file_len).unwrap();
            file.write_all_at(&tail, file_len - TAIL_LEN as u64)
                .unwrap();
            assert!(matches!(judge(&path), Err(Refusal::Damaged(_))));
        }
    }

    #[test]
    fn parts_with_right_checksums_are_still_checked() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file");
        let good_table = postcard::to_allocvec(&table()).unwrap();
        let good_meta = postcard::to_allocvec(&meta(4)).unwrap();
        let of = |change: fn(&mut Listed)| {
            let mut table = listed();
            change(&mut table);
            postcard::to_allocvec(&table).unwrap()
        };
        // a count of 2^63 buckets with nothing behind it, and one with two bytes for each bucket
        let huge = [&[0xff; 8][..], &[0x7f]].concat();
        let repeated = [&huge[..], &[0; 4096]].concat();
        for table in [
            huge,
            repeated,
            [&good_table[..], &[0]].concat(),
            of(|table| table.0.swap(0, 1)),
            of(|table| table.0[1].0 = 0),
            of(|table| table.0[2].0 = WATCH_BUCKETS as u32),
            of(|table| table.0[0].1 = 0),
            of(|table| table.0[0].1 = 5),
            of(|table| table.1[0] = 5),
            of(|table| table.2 = 5),
        ] {
            fs::write(&path, encode(&rdb("data"), &table, &good_meta)).unwrap();
            assert!(matches!(judge(&path), Err(Refusal::Damaged(_))));
        }
        for meta in [Vec::new(), [&good_meta[..], &[0]].concat()] {
            fs::write(&path, encode(&rdb("data"), &good_table, &meta)).unwrap();
            assert!(matches!(judge(&path), Err(Refusal::Damaged(_))));
        }
        let mut no_end = rdb("data");
        no_end[13] = 0;
        for rdb in [no_end, [b"REDIS0011", &rdb("data")[9..]].concat()] {
            fs::write(&path, encode(&rdb, &good_table, &good_meta)).unwrap();
            assert!(matches!(judge(&path), Err(Refusal::Damaged(_))));
        }
    }

    /// a change of these bytes is a new version
    #[test]
    fn the_meta_keeps_its_bytes() {
        let mut meta = meta(4);
        meta.needed_from = Some(2);
        meta.config.pending = Some(ConfigState::genesis(1));
        meta.source = Some(Source {
            lineage: [8; 16],
            profile: "p".to_owned(),
            level: 1,
        });
        let bytes = postcard::to_allocvec(&meta).unwrap();
        assert_eq!(
            hex(&bytes),
            "020472696e6707070707070707070707070707070707010a70726f66696c6520763105392e322e32510401038827882701020400000000808001030300000100000100010000020001000001000000008080010101000001000001f02e000108080808080808080808080808080808017001"
        );
        assert_eq!(postcard::from_bytes::<BaseMeta>(&bytes).unwrap(), meta);
    }

    #[test]
    fn a_needed_from_comes_back_as_it_was_written() {
        let fixture = Fixture::new();
        for needed_from in [Some(0), Some(2)] {
            let needed = BaseMeta {
                needed_from,
                ..meta(4)
            };
            let mut take = fixture.dir.take().unwrap();
            take.write(&rdb("data")).unwrap();
            let ready = take.finish(&table(), &needed, |_| Ok(())).unwrap();
            fixture.dir.publish(ready, &expected()).unwrap();
            let listing = fixture.dir.list(&expected(), 0, 9).unwrap();
            assert_eq!(listing.kept[0].meta(), &needed);
        }
    }

    #[test]
    fn a_file_of_another_history_or_build_is_not_good_and_stays() {
        type Change = fn(&mut BaseMeta);
        let changes: [(Change, &str); 11] = [
            (|meta| meta.lineage = [8; 16], "lineage"),
            (|meta| meta.cluster_name = "other".to_owned(), "cluster"),
            (|meta| meta.profile = "other v1".to_owned(), "profile"),
            (|meta| meta.level = 0, "level"),
            (|meta| meta.level = 3, "level"),
            (|meta| meta.backend_version = "9.2.3".to_owned(), "9.2.3"),
            (|meta| meta.rdb_version = 80, "80"),
            (|meta| meta.version = 1, "format version 1"),
            (|meta| meta.marker = Some((4, 5000)), "marker"),
            (|meta| meta.t_eff = 5001, "t_eff"),
            (|meta| meta.config.at = 3, "configuration"),
        ];
        for (change, names) in changes {
            let fixture = Fixture::new();
            let mut other = meta(4);
            change(&mut other);
            assert!(expected().check(&other).is_err(), "{names}");
            fs::write(fixture.base(4), encode_meta(&other)).unwrap();
            let listing = fixture.dir.list(&expected(), 0, 9).unwrap();
            assert!(listing.kept.is_empty(), "{names}");
            let [(_, Refusal::Unusable(why))] = &listing.refused[..] else {
                panic!("{names}: {listing:?}");
            };
            assert!(why.contains(names), "{why}");
            fixture.dir.scrub(&expected()).unwrap();
            fixture.publish(9, "data");
            fixture.cut_to(9, &[]).unwrap();
            assert!(fixture.base(4).exists(), "{names}");
        }
        // a copy under another name
        let fixture = Fixture::new();
        fs::write(fixture.base(5), encode_meta(&meta(4))).unwrap();
        assert_eq!(fixture.list(0, 9), [const { Vec::<u64>::new() }; 3]);
        assert_eq!(fixture.dir.scrub(&expected()).unwrap().len(), 1);
        assert!(fixture.base(5).exists());
    }

    #[test]
    fn a_crash_before_the_rename_leaves_only_the_part() {
        let mut fixture = Fixture::new();
        let ready = fixture.ready(4, "data");
        std::mem::forget(ready);
        assert_eq!(fixture.files(), [TAKE_NAME]);
        assert_eq!(fixture.list(0, 9), [const { Vec::<u64>::new() }; 3]);
        fixture.reopen();
        assert!(fixture.files().is_empty());
    }

    #[test]
    fn a_take_that_ends_without_a_name_leaves_nothing() {
        let fixture = Fixture::new();
        let mut take = fixture.dir.take().unwrap();
        take.write(b"VALKEY081 and then the stream broke").unwrap();
        drop(take);
        assert!(fixture.files().is_empty());
        // no end code
        let mut take = fixture.dir.take().unwrap();
        take.write(b"VALKEY081 and then the stream broke").unwrap();
        assert!(take.finish(&table(), &meta(4), |_| Ok(())).is_err());
        assert!(fixture.files().is_empty());
        drop(fixture.ready(4, "data"));
        assert!(fixture.files().is_empty());
    }

    #[test]
    fn each_step_of_16_mib_is_synced() {
        let fixture = Fixture::new();
        let mut take = fixture.dir.take().unwrap();
        take.write(&vec![0; SYNC_STEP as usize]).unwrap();
        // what the magic pushed over the step
        assert_eq!(take.part.unsynced, MAGIC.len() as u64);
        assert_eq!(take.part.len, SYNC_STEP + MAGIC.len() as u64);
        take.part.failed = true;
        assert!(take.write(b"more").is_err());
    }

    #[test]
    fn the_files_below_the_one_that_was_read_go_but_for_those_that_are_held() {
        let fixture = Fixture::new();
        for next in [4, 5, 6, 12] {
            fixture.publish(next, "data");
        }
        // a new file at the slot of a kept one takes its place
        fixture.publish(6, "again");
        fixture.cut_to(5, &[4]).unwrap();
        assert_eq!(fixture.list(5, 9), [vec![5, 6], vec![12], vec![4]]);
        fixture.cut_to(5, &[]).unwrap();
        assert_eq!(fixture.list(0, 9), [vec![5, 6], vec![12], vec![]]);
        assert_eq!(fixture.list(0, 12), [vec![5, 6, 12], vec![], vec![]]);

        // the file that was read is another one by now: nothing says that this one is right
        let read = BaseFile::open(&fixture.base(6)).unwrap();
        let read = fixture.dir.verify(read, &expected()).unwrap();
        fixture.publish(6, "once more");
        let removed = fixture.dir.remove_below(&read, &expected(), &[]);
        assert_eq!(removed.unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(fixture.list(0, 9)[0], [5, 6]);
    }

    /// an open of a pipe would wait for ever
    #[test]
    fn nothing_but_a_regular_file_is_opened() {
        let fixture = Fixture::new();
        fixture.publish(4, "data");
        for name in [REFUSED_TEMP, TAKE_NAME, REFUSED_NAME] {
            let pipe = std::process::Command::new("mkfifo")
                .arg(fixture.path(name))
                .status();
            assert!(pipe.unwrap().success());
        }
        drop(fixture.dir.take().unwrap());
        assert!(!fixture.path(TAKE_NAME).exists());
        let refused = fixture.dir.refused().unwrap_err().to_string();
        assert!(refused.contains("no regular file"), "{refused}");
        fs::remove_file(fixture.path(REFUSED_NAME)).unwrap();
        fixture.dir.refuse([3; 32]).unwrap();
        assert_eq!(fixture.dir.refused().unwrap(), [[3; 32]]);
    }

    #[test]
    fn a_copy_for_an_operator_takes_the_place_of_no_file() {
        let fixture = Fixture::new();
        let ready = fixture.ready(4, "data");
        let dir = fixture.root.path().join("backups");
        fs::create_dir(&dir).unwrap();
        let (part, to) = (dir.join("part"), dir.join("ring-4-a.vrbackup"));
        let room = |_| Ok(());
        copy_out(&ready, &part, &to, room, || Ok(())).unwrap();
        let bytes = fs::read(&ready.file.path).unwrap();
        assert_eq!(fs::read(&to).unwrap(), bytes);
        // whatever has the name, also when it came after the take began
        fs::write(&to, "older").unwrap();
        let again = copy_out(&ready, &part, &to, room, || Ok(())).unwrap_err();
        assert!(again.to_string().contains("is there already"), "{again}");
        assert_eq!(fs::read(&to).unwrap(), b"older");
        let other = dir.join("ring-4-b.vrbackup");
        let given_up = || Err::<(), _>(Refusal::Unusable("rolled back".to_owned()));
        copy_out(&ready, &part, &other, room, given_up).unwrap_err();
        let full = |bytes| {
            assert!(bytes > 0);
            Err(io::Error::other("no room"))
        };
        copy_out(&ready, &part, &other, full, || Ok(())).unwrap_err();
        // the name is not durable, so nobody keeps it
        DIRECTORY_FAILS.set(true);
        copy_out(&ready, &part, &other, room, || Ok(())).unwrap_err();
        DIRECTORY_FAILS.set(false);
        let names: Vec<_> = fs::read_dir(&dir).unwrap().flatten().collect();
        let names: Vec<_> = names.iter().map(fs::DirEntry::file_name).collect();
        assert_eq!(names, ["ring-4-a.vrbackup"]);
        // somebody else puts a file in the place of the finished one, before it gets its name
        let swap = || {
            fs::remove_file(&part)?;
            fs::write(&part, "forged")?;
            Ok(())
        };
        let told = copy_out(&ready, &part, &other, room, swap).unwrap_err();
        assert!(
            told.to_string().contains("b.vrbackup is not what"),
            "{told}"
        );
        assert_eq!(fs::read(&other).unwrap(), b"forged");
    }

    #[test]
    fn a_check_reads_the_file_as_it_is() {
        let fixture = Fixture::new();
        let bytes = encode_meta(&meta(4));
        let table_end = bytes.len() - TAIL_LEN - postcard::to_allocvec(&meta(4)).unwrap().len();
        let other = encode_meta(&BaseMeta {
            taken_ms: 1,
            ..meta(4)
        });
        assert_eq!(other[..table_end], bytes[..table_end]);
        let foreign = encode_meta(&BaseMeta {
            lineage: [8; 16],
            ..meta(4)
        });
        let mut other_sum = bytes.clone();
        other_sum[MAGIC.len() + rdb("data").len() - 1] ^= 1;
        let changed: [&[u8]; 7] = [
            &other_sum,
            &bytes[..table_end],
            &bytes[..bytes.len() - 1],
            &[&bytes[..], &[0]].concat(),
            &other,
            &foreign,
            &[],
        ];
        for content in changed {
            fs::write(fixture.base(4), &bytes).unwrap();
            let mut listing = fixture.dir.list(&expected(), 0, 9).unwrap();
            let file = listing.kept.pop().unwrap();
            // the same inode
            fs::write(fixture.base(4), content).unwrap();
            let refusal = fixture.dir.verify(file, &expected()).unwrap_err();
            assert!(matches!(refusal, Refusal::Damaged(_)), "{refusal}");
            assert!(!fixture.base(4).exists());
        }
    }

    #[test]
    fn only_a_file_of_this_node_can_be_used() {
        let fixture = Fixture::new();
        let foreign = encode_meta(&BaseMeta {
            lineage: [8; 16],
            ..meta(4)
        });
        fs::write(fixture.base(4), foreign).unwrap();
        // right bytes under a name that is not theirs, and damaged ones outside the directory
        fs::write(fixture.base(5), encode_meta(&meta(4))).unwrap();
        let outside = fixture
            .dir
            .dir
            .with_file_name("00000000000000000004.vrbase");
        fs::write(&outside, encode_meta(&meta(4))).unwrap();
        flip(&outside, 18);
        for path in [fixture.base(4), fixture.base(5), outside] {
            let file = BaseFile::inspect(&path).unwrap();
            let refusal = fixture.dir.verify(file, &expected()).unwrap_err();
            assert!(matches!(refusal, Refusal::Unusable(_)), "{refusal}");
            assert!(path.exists());
        }
    }

    #[test]
    fn a_publish_replaces_only_a_good_file_of_this_node() {
        let fixture = Fixture::new();
        let foreign = encode_meta(&BaseMeta {
            lineage: [8; 16],
            ..meta(4)
        });
        let mut damaged = encode_meta(&meta(4));
        damaged[18] ^= 1;
        for there in [&foreign[..], &damaged, b"something else"] {
            fs::write(fixture.base(4), there).unwrap();
            let result = fixture.dir.publish(fixture.ready(4, "data"), &expected());
            assert!(matches!(result, Err(Refusal::Unusable(_))));
            assert_eq!(fs::read(fixture.base(4)).unwrap(), there);
            assert_eq!(fixture.files().len(), 1, "the take is gone");
        }
        fs::remove_file(fixture.base(4)).unwrap();
        fs::create_dir(fixture.base(4)).unwrap();
        let ready = fixture.ready(4, "data");
        assert!(fixture.dir.publish(ready, &expected()).is_err());
        fs::remove_dir(fixture.base(4)).unwrap();

        // the same file is there: it keeps its inode
        let first = fixture.publish(4, "data");
        let again = fixture.publish(4, "data");
        assert!(is_same(again.path(), &first.file).unwrap());
        assert_eq!(fixture.files().len(), 1);
        // another good one at the slot is replaced
        let other = fixture.publish(4, "other");
        assert!(!is_same(other.path(), &first.file).unwrap());
    }

    #[test]
    fn a_file_is_read_again_before_it_gets_its_name() {
        let fixture = Fixture::new();
        let ready = fixture.ready(4, "data");
        flip(&fixture.path(TAKE_NAME), 18);
        assert!(fixture.dir.publish(ready, &expected()).is_err());
        assert!(fixture.files().is_empty());
        // a take that was given up does not take the file of the next one with it
        let old = fixture.ready(4, "data");
        let new = fixture.ready(5, "data");
        assert!(fixture.dir.publish(old, &expected()).is_err());
        fixture.dir.publish(new, &expected()).unwrap();
        assert_eq!(fixture.list(0, 9)[0], [5]);
    }

    #[test]
    fn a_name_that_only_looks_like_a_download_is_foreign() {
        let mut fixture = Fixture::new();
        let stem = "00000000000000000004-";
        for prefix in ["z".repeat(16), "A".repeat(16), "a".repeat(15)] {
            fs::write(fixture.path(&format!("{stem}{prefix}.part")), b"x").unwrap();
        }
        fs::write(
            fixture.path(&format!("{stem}{}.part", "a".repeat(16))),
            b"x",
        )
        .unwrap();
        fixture.reopen();
        fixture.dir.download(5, 1000, [3; 32]).unwrap();
        let ready = fixture.dir.resume_downloads(&expected(), Duration::ZERO);
        assert!(ready.unwrap().is_empty());
        let files = fixture.files();
        assert_eq!(
            files.iter().filter(|name| name.starts_with(stem)).count(),
            3
        );
    }

    #[test]
    fn a_reader_goes_on_with_the_file_that_lost_its_name() {
        let fixture = Fixture::new();
        let old = fixture.publish(4, "old");
        fixture.publish(4, "new");
        old.check().unwrap();
        // the damage of the old one does not take the new one away
        fixture
            .dir
            .set_bad(&old.path, &old.file, &old.path)
            .unwrap();
        assert_eq!(fixture.list(0, 9)[0], [4]);
    }

    #[test]
    fn a_rejected_file_becomes_the_only_bad_one_and_stays_refused() {
        let mut fixture = Fixture::new();
        let bad = |next: Slot| format!("{next:020}.bad");
        for next in [4, 5] {
            let file = fixture.publish(next, "data");
            let bytes = fs::read(&file.path).unwrap();
            let loaded = fixture.dir.verify(file, &expected()).unwrap();
            fixture.dir.reject(loaded.file()).unwrap();
            assert_eq!(fixture.files(), [bad(next), REFUSED_NAME.to_owned()]);

            // neither the same bytes under the old name nor an offer of them are accepted
            fixture.reopen();
            fs::write(fixture.base(next), &bytes).unwrap();
            assert!(fixture.list(0, 9)[0].is_empty());
            let offer = fixture
                .dir
                .download(next, bytes.len() as u64, sha256(&bytes));
            assert!(offer.is_err());
            let file = BaseFile::open(&fixture.base(next)).unwrap();
            assert!(fixture.dir.verify(file, &expected()).is_err());
            assert_eq!(fixture.files(), [bad(next), REFUSED_NAME.to_owned()]);
        }
        assert_eq!(fixture.dir.refused().unwrap().len(), 2);
        // another file at the same slot is
        fixture.publish(5, "other");
        assert_eq!(fixture.list(0, 9)[0], [5]);
    }

    /// a rejected download has the one name that the next rejection and a start know
    #[test]
    fn a_rejected_download_becomes_the_only_bad_one() {
        let fixture = Fixture::new();
        let offers = [4, 5].map(|next| (next, encode_meta(&meta(next))));
        for (next, bytes) in &offers {
            let download = fixture.downloaded(bytes, *next);
            let ready = fixture.dir.complete(download, &expected()).unwrap();
            fixture.dir.reject(ready.file()).unwrap();
            let files = fixture.files();
            assert_eq!(files, [format!("{next:020}.bad"), REFUSED_NAME.to_owned()]);
            assert_eq!(Name::parse(&files[0]), Some(Name::Bad));
        }
        for (next, bytes) in &offers {
            let offer = fixture
                .dir
                .download(*next, bytes.len() as u64, sha256(bytes));
            assert!(offer.is_err());
        }
        let values = offers.map(|(_, bytes)| sha256(&bytes));
        assert_eq!(fixture.dir.refused().unwrap(), values);
    }

    #[test]
    fn the_newest_64_values_are_refused() {
        let fixture = Fixture::new();
        for value in 0..=MAX_REFUSED as u8 {
            fixture.dir.refuse([value; 32]).unwrap();
        }
        let refused = fixture.dir.refused().unwrap();
        assert_eq!(refused.len(), MAX_REFUSED);
        assert_eq!((refused[0], refused[63]), ([1; 32], [64; 32]));
        fixture.dir.refuse([1; 32]).unwrap();
        let refused = fixture.dir.refused().unwrap();
        assert_eq!(refused.len(), MAX_REFUSED);
        assert_eq!((refused[0], refused[63]), ([2; 32], [1; 32]));
        let text = fs::read_to_string(fixture.path(REFUSED_NAME)).unwrap();
        assert!(text.ends_with(&("01".repeat(32) + "\n")));
    }

    #[test]
    fn a_damaged_list_of_refused_values_is_an_error() {
        let fixture = Fixture::new();
        fixture.publish(4, "data");
        let line = "ab".repeat(32) + "\n";
        for text in [
            String::new(),
            "\n".to_owned(),
            line.trim_end().to_owned(),
            line.to_uppercase(),
            line.replace('a', "g"),
            line.replace('\n', "\r\n"),
            line.clone() + "ab",
            line.clone() + "\n",
            line.repeat(65),
        ] {
            fs::write(fixture.path(REFUSED_NAME), &text).unwrap();
            for error in [
                fixture.dir.refused().unwrap_err(),
                fixture.dir.list(&expected(), 0, 9).unwrap_err(),
                fixture.dir.scrub(&expected()).unwrap_err(),
                fixture.dir.refuse([1; 32]).unwrap_err(),
            ] {
                let path = fixture.path(REFUSED_NAME);
                assert!(error.to_string().contains(path.to_str().unwrap()));
            }
            let after = fs::read_to_string(fixture.path(REFUSED_NAME)).unwrap();
            assert_eq!(after, text);
        }
        fs::write(fixture.path(REFUSED_NAME), line.repeat(64)).unwrap();
        assert_eq!(fixture.dir.refused().unwrap(), [[0xab; 32]; 64]);
        fs::remove_file(fixture.path(REFUSED_NAME)).unwrap();
        fs::create_dir(fixture.path(REFUSED_NAME)).unwrap();
        assert!(fixture.dir.refused().is_err());
    }

    #[test]
    fn a_broken_download_goes_on_where_it_stopped() {
        let mut fixture = Fixture::new();
        let bytes = encode_meta(&meta(4));
        let start = |fixture: &Fixture| {
            let len = bytes.len() as u64;
            fixture.dir.download(4, len, sha256(&bytes)).unwrap()
        };
        let mut download = start(&fixture);
        assert_eq!(download.offset(), 0);
        download.write(&bytes[..100]).unwrap();
        assert!(fixture.dir.complete(download, &expected()).is_err());
        fixture.reopen();
        let keep = Duration::from_secs(3600);
        assert!(
            fixture
                .dir
                .resume_downloads(&expected(), keep)
                .unwrap()
                .is_empty()
        );

        let mut download = start(&fixture);
        assert_eq!(download.offset(), 100);
        let name = [format!("{:020}-{}.part", 4, &hex(&sha256(&bytes))[..16])];
        assert_eq!(fixture.files(), name);
        assert!(download.write(&bytes).is_err(), "more than was offered");
        download.write(&bytes[100..]).unwrap();
        // it waits for its name, also over a restart
        drop(fixture.dir.complete(download, &expected()).unwrap());
        assert_eq!(fixture.files(), name);
        fixture.reopen();
        let mut ready = fixture
            .dir
            .resume_downloads(&expected(), Duration::ZERO)
            .unwrap();
        fixture
            .dir
            .publish(ready.pop().unwrap(), &expected())
            .unwrap();
        assert_eq!(fs::read(fixture.base(4)).unwrap(), bytes);
        assert_eq!(fixture.files().len(), 1);
    }

    #[test]
    fn a_sealed_file_with_an_invalid_rdb_is_refused_before_use() {
        let mut rdb = rdb(&"x".repeat(READ_CHUNK));
        let at = rdb.len() - 8;
        let computed = rdb_crc64(0, &rdb[..at]);
        for stored in [0, computed ^ 1] {
            rdb[at..].copy_from_slice(&stored.to_le_bytes());
            let bytes = encode(
                &rdb,
                &postcard::to_allocvec(&table()).unwrap(),
                &postcard::to_allocvec(&meta(4)).unwrap(),
            );
            let check = |error: Refusal| {
                let text = error.to_string();
                assert!(text.contains("CRC64"), "{text}");
                if stored == 0 {
                    assert!(text.contains("zero"), "{text}");
                } else {
                    assert!(text.contains(&format!("{stored:016x}")), "{text}");
                    assert!(text.contains(&format!("{computed:016x}")), "{text}");
                }
            };
            let kept = |fixture: &Fixture| {
                assert_eq!(fixture.dir.refused().unwrap(), [sha256(&bytes)]);
                assert_eq!(fixture.files(), ["00000000000000000004.bad", REFUSED_NAME]);
                assert_eq!(
                    fs::read(fixture.path("00000000000000000004.bad")).unwrap(),
                    bytes
                );
                assert!(
                    fixture
                        .dir
                        .download(4, bytes.len() as u64, sha256(&bytes))
                        .is_err()
                );
            };
            let fixture = Fixture::new();
            fs::write(fixture.base(4), &bytes).unwrap();
            check(BaseFile::open(&fixture.base(4)).unwrap_err());
            let mut files = fixture.dir.list(&expected(), 0, 4).unwrap().kept;
            check(
                fixture
                    .dir
                    .verify(files.pop().unwrap(), &expected())
                    .unwrap_err(),
            );
            kept(&fixture);

            let fixture = Fixture::new();
            fs::write(fixture.base(4), &bytes).unwrap();
            let mut found = fixture.dir.scrub(&expected()).unwrap();
            check(found.pop().unwrap().1);
            kept(&fixture);

            let fixture = Fixture::new();
            let part = fixture.downloaded(&bytes, 4);
            check(fixture.dir.complete(part, &expected()).err().unwrap());
            kept(&fixture);

            // the refusal was durable but the rename was not.
            let mut fixture = Fixture::new();
            drop(fixture.downloaded(&bytes, 4));
            fixture.dir.refuse(sha256(&bytes)).unwrap();
            fixture.reopen();
            assert!(
                fixture
                    .dir
                    .resume_downloads(&expected(), Duration::MAX)
                    .unwrap()
                    .is_empty()
            );
            kept(&fixture);
        }
    }

    #[test]
    fn no_space_during_a_download_preserves_the_synced_prefix() {
        let fixture = Fixture::new();
        let open = || fixture.dir.download(4, 3 * SYNC_STEP, [7; 32]).unwrap();
        let mut download = open();
        let block = vec![1; SYNC_STEP as usize];
        download.write(&block).unwrap();
        FILE_FULL.set(true);
        let error = download.write(&block).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        drop(download);
        assert_eq!(open().offset(), SYNC_STEP);
    }

    #[test]
    fn a_complete_download_that_fails_is_deleted() {
        let fixture = Fixture::new();
        let bytes = encode_meta(&meta(4));
        let mut wrong = bytes.clone();
        wrong[20] ^= 1;
        // the same tail, so only the content shows it
        let download = fixture.downloaded(&wrong, 4);
        let result = fixture.dir.complete(download, &expected());
        assert!(matches!(result, Err(Refusal::Damaged(_))));
        assert!(fixture.files().is_empty());
        assert!(fixture.dir.refused().unwrap().is_empty());
        let offer = fixture.dir.download(4, bytes.len() as u64, sha256(&bytes));
        assert_eq!(offer.unwrap().offset(), 0);

        // the same at a start
        drop(fixture.downloaded(&wrong, 4));
        let ready = fixture
            .dir
            .resume_downloads(&expected(), Duration::MAX)
            .unwrap();
        assert!(ready.is_empty());
        assert!(fixture.files().is_empty());

        // a good file, but not the one of the offer
        let other = encode_meta(&BaseMeta {
            taken_ms: 1,
            ..meta(4)
        });
        let mut download = fixture
            .dir
            .download(4, other.len() as u64, [3; 32])
            .unwrap();
        download.write(&other).unwrap();
        assert!(fixture.dir.complete(download, &expected()).is_err());
        assert!(fixture.files().is_empty());

        let foreign = encode_meta(&BaseMeta {
            lineage: [8; 16],
            ..meta(4)
        });
        let download = fixture.downloaded(&foreign, 4);
        let result = fixture.dir.complete(download, &expected());
        assert!(matches!(result, Err(Refusal::Unusable(_))));
        assert!(fixture.files().is_empty());
    }

    #[test]
    fn a_complete_download_is_durable_before_it_is_ready() {
        let fixture = Fixture::new();
        let bytes = encode_meta(&meta(4));
        let len = bytes.len() as u64;
        let download = fixture.downloaded(&bytes, 4);
        syncs();
        let ready = fixture.dir.complete(download, &expected()).unwrap();
        let order: Vec<_> = syncs().into_iter().map(|(is_dir, _)| is_dir).collect();
        assert_eq!(order, [false, true]);
        fixture.dir.discard(ready).unwrap();
        assert!(fixture.files().is_empty());

        let download = fixture.downloaded(&bytes, 4);
        DIRECTORY_FAILS.set(true);
        let result = fixture.dir.complete(download, &expected());
        assert!(matches!(result, Err(Refusal::Io(_))));
        let ready = fixture.dir.resume_downloads(&expected(), Duration::ZERO);
        assert!(ready.is_err());
        assert_eq!(fixture.files().len(), 1, "nothing is removed");
        DIRECTORY_FAILS.set(false);
        syncs();
        let ready = fixture.dir.resume_downloads(&expected(), Duration::ZERO);
        assert_eq!(ready.unwrap().len(), 1);
        assert_eq!(syncs()[0], (false, len));
    }

    #[test]
    fn there_is_one_complete_and_one_unfinished_download() {
        let fixture = Fixture::new();
        let [older, newer] = [4, 5].map(|next| encode_meta(&meta(next)));
        let offer =
            |bytes: &[u8], next, len: usize| fixture.dir.download(next, len as u64, sha256(bytes));
        // an unfinished one goes when another begins, also at its own slot
        for sha256 in [[1; 32], [2; 32], [3; 32]] {
            let mut download = fixture.dir.download(4, 1000, sha256).unwrap();
            download.write(b"some").unwrap();
            assert_eq!(fixture.files().len(), 1);
        }
        let mut download = offer(&older, 4, older.len()).unwrap();
        download.write(&older[..100]).unwrap();
        // fewer bytes than are here already
        assert!(matches!(offer(&older, 4, 99), Err(Refusal::Unusable(_))));
        download.write(&older[100..]).unwrap();
        let ready = fixture.dir.complete(download, &expected()).unwrap();
        let part = fixture.files();
        assert_eq!(part.len(), 1);

        // a complete one keeps its bytes, whatever is offered
        let another = encode_meta(&BaseMeta {
            taken_ms: 1,
            ..meta(4)
        });
        for (bytes, next) in [(&another, 4), (&newer, 5)] {
            let Err(Refusal::Busy(why)) = offer(bytes, next, bytes.len()) else {
                panic!("a second download at {next}");
            };
            assert!(why.contains(&part[0]), "{why}");
        }
        for len in [10, older.len() - 1, older.len() + 1] {
            assert!(matches!(offer(&older, 4, len), Err(Refusal::Unusable(_))));
        }
        let mut again = offer(&older, 4, older.len()).unwrap();
        assert_eq!(again.offset(), older.len() as u64);
        assert!(again.write(b"more").is_err());
        assert_eq!(fixture.files(), part);
        assert_eq!(fs::read(fixture.path(&part[0])).unwrap(), older);
        fixture.dir.complete(again, &expected()).unwrap();
        // files of this node do not end the wait
        for next in [5, 6, 7] {
            fixture.publish(next, "data");
        }
        fixture.cut_to(6, &[]).unwrap();
        assert!(fixture.files().contains(&part[0]));

        fixture.dir.discard(ready).unwrap();
        let mut download = offer(&newer, 5, newer.len()).unwrap();
        // a write that failed takes the file with it
        download.part.failed = true;
        assert!(download.write(b"more").is_err());
        assert!(!fixture.files().iter().any(|name| name.ends_with(".part")));
    }

    /// each connection brings less than a step, and together they bring more
    #[test]
    fn short_connections_leave_no_step_unsynced() {
        let fixture = Fixture::new();
        let piece = vec![0; SYNC_STEP as usize * 3 / 8];
        let mut durable = 0;
        for connection in 0..5 {
            syncs();
            let mut download = fixture.dir.download(4, 1 << 30, [3; 32]).unwrap();
            assert_eq!(download.offset(), connection * piece.len() as u64);
            if connection > 0 {
                assert_eq!(syncs(), [(false, download.offset())]);
                durable = download.offset();
            }
            download.write(&piece).unwrap();
            assert!(download.offset() - durable <= SYNC_STEP);
        }
    }

    #[test]
    fn an_unfinished_download_is_kept_for_a_time() {
        let fixture = Fixture::new();
        let mut download = fixture.dir.download(4, 1000, [3; 32]).unwrap();
        download.write(b"some").unwrap();
        let aged = std::time::SystemTime::now() - Duration::from_secs(60);
        download.part.file.set_modified(aged).unwrap();
        let resume = |keep| {
            let ready = fixture.dir.resume_downloads(&expected(), keep).unwrap();
            assert!(ready.is_empty());
            fixture.files().len()
        };
        assert_eq!(resume(Duration::from_secs(3600)), 1);
        assert_eq!(resume(Duration::from_secs(30)), 0);
    }

    #[test]
    fn a_directory_belongs_to_one_wal() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("volume").join("bases");
        for wal in [WalState::WithoutLineage, WalState::WithLineage] {
            let error = BaseDir::open(&dir, wal).err().unwrap();
            assert!(error.to_string().contains(dir.to_str().unwrap()));
            assert!(!dir.exists());
        }
        for wal in [
            WalState::New,
            WalState::New,
            WalState::WithoutLineage,
            WalState::WithLineage,
        ] {
            BaseDir::open(&dir, wal).unwrap();
        }
        // also the files that a start removes stay when it is refused
        for name in ["00000000000000000004.vrbase", TAKE_NAME, REFUSED_NAME] {
            fs::write(dir.join(name), b"x").unwrap();
            for wal in [WalState::New, WalState::WithoutLineage] {
                let error = BaseDir::open(&dir, wal).err().unwrap();
                assert!(error.to_string().contains(dir.to_str().unwrap()));
                assert_eq!(fs::read(dir.join(name)).unwrap(), b"x");
            }
            fs::remove_file(dir.join(name)).unwrap();
        }
    }

    #[test]
    fn a_scrub_sets_damaged_files_aside_and_refuses_no_value() {
        let fixture = Fixture::new();
        for next in [4, 5, 6] {
            fixture.publish(next, "data");
        }
        assert!(fixture.dir.scrub(&expected()).unwrap().is_empty());
        let good = fs::read(fixture.base(4)).unwrap();
        // in the RDB of one, in the tail of the other
        flip(&fixture.base(4), 18);
        flip(&fixture.base(5), good.len() as u64 - 1);
        let found = fixture.dir.scrub(&expected()).unwrap();
        let paths: Vec<_> = found.iter().map(|(path, _)| path.clone()).collect();
        assert_eq!(paths, [fixture.base(4), fixture.base(5)]);
        assert_eq!(
            fixture.files(),
            ["00000000000000000005.bad", "00000000000000000006.vrbase"]
        );
        assert!(fixture.dir.refused().unwrap().is_empty());
        fs::write(fixture.base(4), good).unwrap();
        assert_eq!(fixture.list(0, 9)[0], [4, 6]);

        // the check before a use does the same
        let file = BaseFile::open(&fixture.base(6)).unwrap();
        flip(&fixture.base(6), 18);
        assert!(fixture.dir.verify(file, &expected()).is_err());
        assert_eq!(
            fixture.files(),
            ["00000000000000000004.vrbase", "00000000000000000006.bad"]
        );
    }
}
