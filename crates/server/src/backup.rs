//! the backup of an operator (decisions C14): what a take and its end tell each other, the answer,
//! the temporary file, the room that stays free, and the check of a file without a cluster

use std::fmt::{Display, Write as _};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use valkeyraft_backend::UNIX_PREFIX;
use valkeyraft_proto::Slot;
use valkeyraft_resp::encode;

use crate::basefile::{self, BaseFile, BaseMeta, Ready, Refusal, Sha256Value, hex};
use crate::config::Config;
use crate::failpoints::{Failpoint, Failpoints};
use crate::status::Status;

/// what the writer of a take and the one who ends it tell each other. both sides hold `Status::naming`
#[derive(Default)]
pub(crate) struct Told {
    /// the take was given up: its backup gets no name any more
    given_up: AtomicBool,
    /// the reply for a backup that has its name, durably
    answer: OnceLock<Bytes>,
}

impl Told {
    /// the end of a take, after which no name is given. some: the reply for a backup that has its name
    pub(crate) fn end(&self, status: &Status) -> Option<Bytes> {
        let _naming = status.naming();
        self.given_up.store(true, Relaxed);
        self.answer.get().cloned()
    }

    /// whether a backup has its name
    pub(crate) fn named(&self) -> bool {
        self.answer.get().is_some()
    }

    /// gives the file of a backup its name, unless its take was given up or the log has ended, and tells of it
    /// under the same lock
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn name(
        &self,
        status: &Status,
        points: &Failpoints,
        ready: &Ready,
        part: &Path,
        to: &Path,
        room: impl Fn(u64) -> io::Result<()>,
        answer: Bytes,
        file: (Slot, u64),
    ) -> Result<(), Refusal> {
        let decide = || {
            points.hit(Failpoint::AfterBackupCopy);
            let naming = status.naming();
            match self.given_up.load(Relaxed) || status.ended.get().is_some() {
                true => Err(Refusal::Unusable(
                    "the take was given up, or the log of this node has ended".into(),
                )),
                false => Ok(naming),
            }
        };
        let naming = basefile::copy_out(ready, part, to, room, decide)?;
        let _ = self.answer.set(answer);
        status.takes.backup_ends(Some(file));
        drop(naming);
        Ok(())
    }
}

/// `slot` is the first one that the file does not hold, and `sha256` the one of its tail
pub(crate) fn answer(name: &str, slot: Slot, t_eff: u64, size: u64, sha256: &Sha256Value) -> Bytes {
    let body = format!(
        "name:{name}\r\nslot:{slot}\r\nt_eff:{t_eff}\r\nsize:{size}\r\nsha256:{}\r\n",
        hex(sha256)
    );
    let mut reply = BytesMut::new();
    encode::bulk(&mut reply, body.as_bytes());
    reply.freeze()
}

/// the end of the name of a file under construction in `backup_dir`
const PART: &str = ".vrbackup.part";

/// no other node, and no other cluster, has names that begin like this and go on with digits
fn part_prefix(config: &Config) -> String {
    format!("{}-n{}-", config.cluster_name, config.node_id)
}

/// a name that no other take has, also none of an earlier life of this node
pub(crate) fn part_name(config: &Config) -> String {
    let at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let (prefix, pid) = (part_prefix(config), std::process::id());
    format!("{prefix}{pid}-{}{PART}", at.as_nanos())
}

fn is_part_of(name: &str, prefix: &str) -> bool {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    name.strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(PART))
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(pid, at)| digits(pid) && digits(at))
}

/// takes away what a stop left of the backups of this node, and nothing else. a failure is no matter of the start,
/// which waits for it: the check of `backup_dir` has waited for the same volume, and beside the start this could
/// take the file of a backup of this life
pub(crate) fn remove_parts(config: &Config) {
    let Some(dir) = &config.lifecycle.backup_dir else {
        return;
    };
    let prefix = part_prefix(config);
    let remove = || -> io::Result<()> {
        for file in fs::read_dir(dir)? {
            let file = file?;
            if file
                .file_name()
                .to_str()
                .is_some_and(|name| is_part_of(name, &prefix))
            {
                fs::remove_file(file.path())?;
            }
        }
        Ok(())
    };
    if let Err(error) = remove() {
        tracing::warn!(dir = %dir.display(), %error, "the temporary files of backups stay");
    }
}

/// whether `backup_reserve_mb` stays free on the volume of `dir` when it takes `more` bytes
pub(crate) fn room(status: &Status, config: &Config, dir: &Path, more: u64) -> io::Result<()> {
    let reserve = config.lifecycle.backup_reserve_mb << 20;
    keeps(status, dir, more, reserve, ["backup", "backup_reserve_mb"])
}

/// whether `reserve` bytes stay free there. `what` needs the others, and `by` keeps the reserve
pub(crate) fn keeps(
    status: &Status,
    dir: &Path,
    more: u64,
    reserve: u64,
    [what, by]: [&str; 2],
) -> io::Result<()> {
    let at = dir.display();
    let free = status.bases.free_in(dir);
    let free = free.map_err(|error| io::Error::new(error.kind(), format!("{at}: {error}")))?;
    if free >= reserve.saturating_add(more) {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "no room: {free} bytes are free in {at}, the {what} can need {more} more, and {by} keeps {reserve}"
    )))
}

/// a text of the log for a client: the key of the node file in the place of each path
pub(crate) fn without_paths(config: &Config, text: &str) -> String {
    let path = |path: &Path| path.display().to_string();
    let backend = config.backend_addr.trim_start_matches(UNIX_PREFIX);
    let mut keys = vec![
        (path(&config.base_dir()), "base_dir"),
        (path(&config.wal_dir), "wal_dir"),
        (backend.to_owned(), "backend_addr"),
    ];
    let backups = config.lifecycle.backup_dir.as_deref();
    keys.extend(backups.map(|dir| (path(dir), "backup_dir")));
    // one can lie in another
    keys.sort_by_key(|(path, _)| std::cmp::Reverse(path.len()));
    keys.iter().fold(text.to_owned(), |text, (path, key)| {
        with_key(&text, path.trim_end_matches('/'), key)
    })
}

/// `path` can be as short as a word, so it counts only where no longer name has it as a part
fn with_key(text: &str, path: &str, key: &str) -> String {
    let named = |c: char| c.is_alphanumeric() || matches!(c, '_' | '-' | '.');
    let (mut out, mut from) = (String::new(), 0);
    for (at, _) in text.match_indices(path).filter(|_| !path.is_empty()) {
        let end = at + path.len();
        let before = text[..at].ends_with(|c| named(c) || c == '/');
        if at >= from && !before && !text[end..].starts_with(named) {
            out.push_str(&text[from..at]);
            out.push_str(key);
            from = end;
        }
    }
    out + &text[from..]
}

/// each string that `verify` prints goes through this. a control character of a file or of its name would write a
/// line of its own, and the checksums of a forged file are right
pub fn shown(value: impl Display) -> String {
    value.to_string().replace(char::is_control, "?")
}

/// `valkeyraft backup-verify`: what the file says, and whether it is whole and this build can import it. it reads
/// the file and writes nothing. `wal`: a stopped one, and the `base_dir` of its node if it has its own
pub fn verify(path: &Path, wal: Option<(&Path, Option<&Path>)>) -> (String, bool) {
    // an open of a pipe would wait for ever
    let found = match fs::metadata(path) {
        Ok(found) if found.is_file() => BaseFile::open_with_table(path).map_err(|e| e.to_string()),
        Ok(_) => Err("no regular file".into()),
        Err(error) => Err(error.to_string()),
    };
    let (file, table) = match found {
        Ok(found) => found,
        Err(why) => {
            let mut text = format!("{}: {}\n", shown(path.display()), shown(why));
            if wal.is_some() {
                text.push_str("base: no, this file: it cannot be read\n");
            }
            return (text, false);
        }
    };
    let meta = file.meta();
    let import = basefile::restore_level(meta);
    let mut text = describe(path, meta);
    let touched = table.buckets.iter().filter(|&&slot| slot != 0).count();
    writeln!(
        text,
        "size: {}\nsha256: {}\nchecksum: ok\ntable: ok, {touched} touched buckets\nimport: {}\n\
         the marker in the RDB is proven only by a load of the file",
        file.file_len(),
        hex(&file.sha256()),
        match &import {
            Ok(level) => format!("yes, this build can import it at level {level}"),
            Err(why) => format!("no: {}", shown(why)),
        }
    )
    .expect("format into a String");
    let mut ok = import.is_ok();
    if let Some(wal) = wal {
        let (covers, base) = crate::node::wal::check_backup(wal, Some((meta, file.sha256())));
        match covers {
            Ok((report, covered)) => {
                text.push_str(&report);
                ok &= covered;
            }
            Err(error) => {
                writeln!(text, "wal: unknown, {}", shown(format_args!("{error:#}"))).unwrap();
                ok = false;
            }
        }
        // no part of the exit code: a base file lacks the writes above it
        writeln!(text, "base: {}", shown(base)).unwrap();
    }
    (text, ok)
}

/// `verify` without a file: whether the log alone can build a backend
pub fn verify_log(wal: (&Path, Option<&Path>)) -> (String, bool) {
    let (can, base) = crate::node::wal::check_backup(wal, None);
    (
        format!("base: {}\n", shown(base)),
        matches!(can, Ok((_, true))),
    )
}

fn describe(path: &Path, meta: &BaseMeta) -> String {
    let slot = |slot: Option<Slot>| slot.map_or("none".into(), |slot| slot.to_string());
    let marker = meta
        .marker
        .map_or("none".into(), |(slot, t_eff)| format!("{slot} {t_eff}"));
    let mut text = format!(
        "file: {}\ncluster: {}\nlineage: {}\nlevel: {}\nprofile: {}\nbackend_version: {}\nrdb_version: {}\n\
         slot: {}\nmarker: {marker}\nt_eff: {}\nneeded_from: {}\norigin: {:?}\ntaken_by: {}\ntaken_ms: {}\n",
        shown(path.display()),
        shown(&meta.cluster_name),
        hex(&meta.lineage),
        meta.level,
        shown(&meta.profile),
        shown(&meta.backend_version),
        meta.rdb_version,
        meta.next,
        meta.t_eff,
        slot(meta.needed_from),
        meta.origin,
        meta.taken_by,
        meta.taken_ms,
    );
    if let Some(source) = &meta.source {
        writeln!(
            text,
            "source: lineage {}, profile {}, level {}",
            hex(&source.lineage),
            shown(&source.profile),
            source.level
        )
        .expect("format into a String");
    }
    let states = [Some(&meta.config.current), meta.config.pending.as_ref()];
    for (word, state) in ["member", "pending member"].into_iter().zip(states) {
        for member in state.into_iter().flat_map(|state| &state.members) {
            writeln!(
                text,
                "{word}: {} {:?} voting={} {}",
                member.id,
                member.kind,
                member.voting,
                shown(&member.addr)
            )
            .expect("format into a String");
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::basefile::Source;
    use crate::basefile::tests::{encode_meta, meta};

    #[test]
    fn only_the_temporary_files_of_this_node_match() {
        let prefix = "c-n1-";
        assert!(is_part_of("c-n1-12-34.vrbackup.part", prefix));
        for other in [
            // another node, and a cluster whose name continues the prefix
            "c-n2-12-34.vrbackup.part",
            "c-n1-n2-12-34.vrbackup.part",
            // a finished backup, and files of an operator
            "c-n1-12-34.vrbackup",
            "c-12-label.vrbackup.part",
            "c-n1-12-label.vrbackup.part",
            "c-n1-.vrbackup.part",
        ] {
            assert!(!is_part_of(other, prefix), "{other}");
        }
    }

    /// a forged file has right checksums. neither its strings nor its name write a line or move the cursor
    #[test]
    fn no_string_of_a_file_makes_a_line_of_the_answer() {
        const FORGED: &str = "shop\nsha256: 00\r\u{1b}[2K\u{9b}1A";
        let root = tempfile::tempdir().unwrap();
        let mut meta = meta(4);
        meta.config.current.members[0].addr = FORGED.into();
        meta.source = Some(Source {
            lineage: meta.lineage,
            profile: FORGED.into(),
            level: 1,
        });
        meta.cluster_name = FORGED.into();
        meta.profile = FORGED.into();
        meta.backend_version = FORGED.into();
        let bytes = encode_meta(&meta);
        for cut in [0, 1] {
            let path = root.path().join(FORGED);
            fs::write(&path, &bytes[cut..]).unwrap();
            let (text, _) = verify(&path, None);
            let sums = text.lines().filter(|line| line.starts_with("sha256: "));
            assert_eq!(sums.count(), 1 - cut, "{text:?}");
            let (told, _) = verify(&path, Some((root.path(), None)));
            let word = ["no, the log: ", "no, this file: "][cut];
            assert!(told.contains(&format!("\nbase: {word}")), "{told:?}");
            let control = |c: char| c.is_control() && c != '\n';
            assert!(!text.contains(control), "{text:?}");
        }
    }

    #[test]
    fn a_client_gets_the_keys_and_no_path() {
        let mut config = crate::config::tests::config("").unwrap();
        config.wal_dir = "/d/wal".into();
        config.lifecycle.backup_dir = Some("/d/wal/my backups/".into());
        config.backend_addr = "unix:/run/v.sock".into();
        for (log, told) in [
            (
                "/d/wal/my backups/c-1-a is there",
                "backup_dir/c-1-a is there",
            ),
            (
                "in /d/wal/bases, /d/wal: gone",
                "in base_dir, wal_dir: gone",
            ),
            ("/run/v.sock: refused", "backend_addr: refused"),
            ("/d/wal2 /x/d/wal", "/d/wal2 /x/d/wal"),
        ] {
            assert_eq!(without_paths(&config, log), told);
        }
        // a relative path can be a part of any word
        config.lifecycle.backup_dir = Some("b".into());
        assert_eq!(without_paths(&config, "no b/b.x"), "no backup_dir/b.x");
    }
}
