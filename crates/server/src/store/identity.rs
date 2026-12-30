//! what a node knows of its backend beside the WAL, each in a small file of `wal_dir` that is replaced
//! durably, whatever `fsync` is (decisions A9, C9, C10): the record of the process whose dataset this node
//! built, the verdict on one that the log contradicts, and the proof that a load has worked.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use valkeyraft_proto::{Lineage, Slot};

use super::open::Instead;
use crate::config::{Config, Fsync};
use crate::wal::{beside_the_runtime, create_directory, private_file};

pub(crate) const RECORD: &str = "backend.run_id";
pub(crate) const TEMP: &str = "backend.run_id.tmp";
const VERDICT: &str = "backend.verdict";
const FEED: &str = "feed.proof";

/// the backend process that this node found empty or was allowed to flush
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) run_id: String,
    pub(crate) lineage: Option<Lineage>,
    /// its dataset may not be resumed: a build of it did not end, or was asked for
    pub(crate) rebuild: bool,
    /// the first slot from which the dataset could pass a window without a reap (decisions A9b)
    pub(crate) needed_from: Option<Slot>,
}

impl Record {
    /// one form only, so a damaged field makes it no record. the run id is the last line, and with its
    /// end, so what is left of a cut file is not the record of an earlier build
    fn text(&self) -> String {
        let needed = self.needed_from.map_or("none".into(), |s| s.to_string());
        let Self {
            run_id, rebuild, ..
        } = self;
        let lineage = self.lineage.map_or_else(String::new, |id| {
            format!("lineage {:032x}\n", u128::from_be_bytes(id))
        });
        format!("{lineage}rebuild {rebuild}\nneeded_from {needed}\nrun_id {run_id}\n")
    }

    fn parse(text: &str) -> Option<Self> {
        let is_run_id = |id: &str| id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit());
        // that of an earlier build is the run id alone. none of them left out a reap
        if is_run_id(text) {
            return Some(Self {
                run_id: text.into(),
                lineage: None,
                rebuild: false,
                needed_from: None,
            });
        }
        let (lineage, rest) = match text.strip_prefix("lineage ") {
            Some(prefix) => {
                let (id, rest) = prefix.split_once('\n')?;
                (Some(u128::from_str_radix(id, 16).ok()?.to_be_bytes()), rest)
            }
            None => (None, text),
        };
        let mut lines = rest.lines();
        let mut field = |name| lines.next()?.strip_prefix(name)?.strip_prefix(' ');
        let rebuild = field("rebuild")?.parse().ok()?;
        let needed_from = match field("needed_from")? {
            "none" => None,
            slot => Some(slot.parse().ok()?),
        };
        let run_id = field("run_id").filter(|id| is_run_id(id))?.into();
        let record = Self {
            run_id,
            lineage,
            rebuild,
            needed_from,
        };
        (record.text() == text).then_some(record)
    }

    /// none when there is none, or it is damaged. a read that fails says neither, and is an error
    pub(crate) fn load(dir: &Path) -> io::Result<Option<Self>> {
        let text = fs::read_to_string(dir.join(RECORD));
        #[cfg(test)]
        let text = tests::before_read(dir).and(text);
        match text {
            Ok(text) => Ok(Self::parse(&text)),
            Err(error) => match error.kind() {
                io::ErrorKind::NotFound => Ok(None),
                // it is not text
                io::ErrorKind::InvalidData => {
                    tracing::warn!(file = RECORD, %error, "damaged backend identity");
                    Ok(None)
                }
                kind => {
                    let why = format!("read backend identity in wal_dir: {error}");
                    Err(io::Error::new(kind, why))
                }
            },
        }
    }

    /// also over an equal one: the attempt that made that can have failed before it was durable
    pub(crate) fn write(&self, dir: &Path) -> io::Result<()> {
        put(dir, RECORD, &self.text()).map_err(|e| {
            io::Error::new(e.kind(), format!("record backend identity in wal_dir: {e}"))
        })
    }
}

/// nothing resumes any more in the process of the record, also after a restart of the node. the run id
/// stays, because another process can answer at the address by now
pub(super) fn ask_for_a_rebuild(dir: &Path) -> io::Result<()> {
    match Record::load(dir)? {
        Some(record) => Record {
            rebuild: true,
            ..record
        }
        .write(dir),
        // nothing resumes without a record either
        None => Ok(()),
    }
}

fn verdict_head(run_id: &str, (slot, t_eff): (Slot, u64)) -> String {
    format!("run_id {run_id}\nmarker {slot} {t_eff}\nlog ")
}

/// what the log held at this marker of this process, when that was noted
pub(super) fn noted_verdict(dir: &Path, run_id: &str, marker: (Slot, u64)) -> Option<String> {
    let text = fs::read_to_string(dir.join(VERDICT)).ok()?;
    let held = text.strip_prefix(&verdict_head(run_id, marker))?;
    Some(held.trim_end().to_owned())
}

/// what the log holds at the marker of a backend that it contradicts. for the operator, nothing in the node
/// reads it to decide. false: it is not durable
pub(super) fn note_verdict(
    dir: &Path,
    run_id: &str,
    marker: (Slot, u64),
    instead: Instead,
) -> bool {
    let held = match instead {
        Instead::Noop => "noop".into(),
        Instead::Entry(t_eff) => format!("entry {t_eff}"),
    };
    let text = format!("{}{held}\n", verdict_head(run_id, marker));
    let noted = put(dir, VERDICT, &text);
    if let Err(error) = &noted {
        tracing::warn!(file = VERDICT, %error, "the verdict on the backend is not noted");
    }
    noted.is_ok()
}

fn feed(config: &Config) -> String {
    format!(
        "backend_addr {}\nfeed_listen {}\nfeed_advertise {}\n",
        config.backend_addr,
        config.lifecycle.feed_listen,
        config.lifecycle.feed_advertise(),
    )
}

/// after a complete load
pub(super) fn prove_feed(config: &Config) -> io::Result<()> {
    put(&config.wal_dir, FEED, &feed(config))
        .map_err(|e| io::Error::new(e.kind(), format!("write {FEED} in wal_dir: {e}")))
}

/// a load has worked with the present settings
pub(super) fn feed_proven(config: &Config) -> bool {
    fs::read_to_string(config.wal_dir.join(FEED)).is_ok_and(|text| text == feed(config))
}

/// replaces the file, durably before it returns
fn put(dir: &Path, name: &str, text: &str) -> io::Result<()> {
    beside_the_runtime(|| {
        create_directory(dir, Fsync::Always)?;
        let path = dir.join(name);
        let temp = dir.join(format!("{name}.tmp"));
        // a temporary file left by an older release can have a wider mode.
        if temp.try_exists()? {
            fs::remove_file(&temp)?;
        }
        let mut file = private_file().create_new(true).open(&temp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        fs::rename(&temp, &path)?;
        #[cfg(test)]
        tests::after_rename(dir, name, text)?;
        File::open(dir)?.sync_all()
    })
}

/// the record of an earlier build, for tests that begin with a process of this node
#[cfg(test)]
pub(super) fn record(dir: &Path, run_id: &str) -> io::Result<()> {
    put(dir, RECORD, run_id)
}

#[cfg(test)]
pub(super) mod tests {
    use std::cell::RefCell;
    use std::path::PathBuf;
    use std::time::Instant;

    use super::*;
    use crate::testing::WAIT;

    thread_local! {
        /// the next record in this directory with this text in it gets its name, and then its write fails
        static FAULTS: RefCell<Vec<(PathBuf, &'static str)>> = const { RefCell::new(Vec::new()) };
        /// after so many more reads of the record in this directory, one fails
        static READS: RefCell<Vec<(PathBuf, usize)>> = const { RefCell::new(Vec::new()) };
    }

    pub(crate) fn fail_read(dir: &Path, after: usize) {
        READS.with_borrow_mut(|reads| reads.push((dir.into(), after)));
    }

    pub(super) fn before_read(dir: &Path) -> io::Result<()> {
        READS.with_borrow_mut(|reads| {
            let Some(at) = reads.iter().position(|(path, _)| path == dir) else {
                return Ok(());
            };
            if reads[at].1 > 0 {
                reads[at].1 -= 1;
                return Ok(());
            }
            reads.remove(at);
            Err(io::Error::other("scripted: a read fails"))
        })
    }

    pub(crate) fn fail_after_rename(dir: &Path, text: &'static str) {
        FAULTS.with_borrow_mut(|faults| faults.push((dir.into(), text)));
    }

    pub(super) fn after_rename(dir: &Path, name: &str, text: &str) -> io::Result<()> {
        FAULTS.with_borrow_mut(|faults| {
            let hit = |(at, with): &mut (PathBuf, &str)| {
                name == RECORD && at == dir && text.contains(*with)
            };
            match faults.extract_if(.., hit).next() {
                Some(_) => Err(io::Error::other("scripted: the directory is not synced")),
                None => Ok(()),
            }
        })
    }

    /// a node with one worker opens a new backend. the node actor must not wait for the two syncs of the record
    /// on top of its own
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn the_worker_serves_other_tasks_while_an_identity_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let (served, mut actor) = tokio::sync::oneshot::channel();
        let store = tokio::spawn(async move {
            tokio::spawn(async move { served.send(()) });
            let started = Instant::now();
            while actor.try_recv().is_err() {
                assert!(started.elapsed() < WAIT, "it waits for the end of the step");
                record(dir.path(), "id").unwrap();
            }
        });
        store.await.unwrap();
    }

    #[test]
    fn a_stale_temporary_file_cannot_give_its_mode_to_a_new_record() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        for name in [RECORD, VERDICT, FEED] {
            let temp = dir.path().join(format!("{name}.tmp"));
            fs::write(&temp, "old").unwrap();
            fs::set_permissions(&temp, fs::Permissions::from_mode(0o644)).unwrap();
            put(dir.path(), name, "new").unwrap();
            let file = dir.path().join(name);
            assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
            assert_eq!(fs::read_to_string(file).unwrap(), "new");
        }
    }

    #[test]
    fn a_record_is_read_as_it_was_written_or_not_at_all() {
        let run_id = "0123456789abcdef0123456789abcdef01234567";
        for (rebuild, needed_from) in [(false, None), (true, Some(0)), (false, Some(712))] {
            let record = Record {
                run_id: run_id.into(),
                lineage: None,
                rebuild,
                needed_from,
            };
            let text = record.text();
            assert_eq!(Record::parse(&text), Some(record));
            // what a cut leaves is no record, and never the one of an earlier build
            for end in 0..text.len() {
                assert_eq!(Record::parse(&text[..end]), None, "{:?}", &text[..end]);
            }
            for line in text.lines() {
                let without = text.replace(&format!("{line}\n"), "");
                assert_eq!(Record::parse(&without), None, "{without:?}");
            }
            for (from, to) in [
                ("rebuild ", "rebuild x"),
                ("needed_from ", "needed_from -"),
                ("needed_from ", "needed_from 0"),
                ("run_id 0", "run_id z"),
                ("run_id 0", "run_id "),
                ("\n", "\r\n"),
            ] {
                let damaged = text.replacen(from, to, 1);
                assert_ne!(damaged, text);
                assert_eq!(Record::parse(&damaged), None, "{damaged:?}");
            }
            assert_eq!(Record::parse(&format!("{text}{text}")), None);
        }
        let today = Record::parse(run_id).unwrap();
        assert_eq!((today.rebuild, today.needed_from), (false, None));
        for other in ["", "0000", &run_id[1..], &format!("{run_id}\n")] {
            assert_eq!(Record::parse(other), None, "{other:?}");
        }
    }

    #[test]
    fn a_request_for_a_rebuild_keeps_the_process_and_the_slot() {
        let dir = tempfile::tempdir().unwrap();
        ask_for_a_rebuild(dir.path()).unwrap();
        assert_eq!(Record::load(dir.path()).unwrap(), None);
        let record = Record {
            run_id: "a".repeat(40),
            lineage: Some([0xab; 16]),
            rebuild: false,
            needed_from: Some(7),
        };
        record.write(dir.path()).unwrap();
        for _ in 0..2 {
            ask_for_a_rebuild(dir.path()).unwrap();
            let asked = Record::load(dir.path()).unwrap().unwrap();
            assert_eq!(
                asked,
                Record {
                    rebuild: true,
                    ..record.clone()
                }
            );
        }
    }
}
