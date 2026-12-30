//! what a node asks its own backend process and tells it as a whole: whether it is empty, whose replica
//! it is, and to forget everything (docs/decisions.md C9). each of the three stands here once.

use std::fmt;

use bytes::Bytes;
use valkeyraft_proto::{MARKER_KEY, STATE_DB, Slot, VERIFIED_KEY};
use valkeyraft_resp::{parse_bulk, split_array};

use super::{Applier, Checked, NIL, OK};
use crate::{
    Error, Result,
    conn::{Conn, check, demands_password, describe, error_code, info_field, run_id_of},
};

/// what a backend holds, all of one moment: the reading that decides the word *empty* of C9
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contents {
    /// it loads a dataset, and the rest is what is there so far
    pub loading: bool,
    /// its role is that of a primary
    pub primary: bool,
    pub libraries: u64,
    /// each database with a key, and how many it has. a key past its deadline counts
    pub databases: Vec<(u32, u64)>,
}

impl Contents {
    pub fn is_empty(&self) -> bool {
        !self.loading && self.primary && self.libraries == 0 && self.databases.is_empty()
    }

    /// a line that is missing is an error and never a zero
    fn read(info: &[u8]) -> Result<Contents> {
        let field = |name: &str| {
            info_field(info, name)
                .ok_or_else(|| Error::Backend(format!("INFO without a line for {name}")))
        };
        let unclear = |line: &str| Error::Backend(format!("INFO with the line {line:?}"));
        let libraries = field("number_of_libraries")?;
        let text = parse_bulk(info).and_then(|text| std::str::from_utf8(text).ok());
        let mut databases = Vec::new();
        for line in text.unwrap_or_default().lines() {
            let Some((db, rest)) = line.strip_prefix("db").and_then(|l| l.split_once(':')) else {
                continue;
            };
            let Ok(db) = db.parse() else { continue };
            let keys = rest
                .strip_prefix("keys=")
                .and_then(|rest| rest.split(',').next()?.parse().ok())
                .ok_or_else(|| unclear(line))?;
            databases.push((db, keys));
        }
        Ok(Contents {
            loading: field("loading")? != "0",
            primary: field("role")? == "master",
            libraries: libraries.parse().map_err(|_| unclear(libraries))?,
            databases,
        })
    }
}

impl fmt::Display for Contents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.loading {
            f.write_str("a load under way, ")?;
        }
        if !self.primary {
            f.write_str("the role of a replica, ")?;
        }
        write!(f, "function libraries: {}, keys:", self.libraries)?;
        if self.databases.is_empty() {
            f.write_str(" 0")?;
        }
        for (db, keys) in &self.databases {
            write!(f, " {keys} in db {db}")?;
        }
        Ok(())
    }
}

pub(crate) async fn contents(conn: &mut Conn) -> Result<Contents> {
    let question = ["INFO", "persistence", "replication", "memory", "keyspace"];
    Contents::read(&conn.ask(&question).await?)
}

/// the same of a process that does not load. while one does, a part of a dataset is there, and the marker can
/// have been read before it began
async fn loaded_contents(conn: &mut Conn) -> Result<Contents> {
    let found = contents(conn).await?;
    match found.loading {
        true => Err(Error::Loading),
        false => Ok(found),
    }
}

/// the reading on a connection of its own, which changes nothing and cuts nobody off
pub async fn backend_contents(addr: &str) -> Result<Contents> {
    let found = contents(&mut Conn::connect(addr).await?).await;
    found.map_err(demands_password)
}

/// the names of the function libraries, for a person. none when the backend refuses to tell, or its answer
/// is longer than one about the backend itself may be: that has to stop no node
async fn library_names(conn: &mut Conn) -> Result<Vec<String>> {
    let reply = match conn.ask(&["FUNCTION", "LIST"]).await {
        Err(Error::Backend(error)) => {
            // a node that waits asks each half second, and it shows how many there are anyway
            tracing::debug!(error, "the names of the function libraries are not known");
            return Ok(Vec::new());
        }
        reply => reply?,
    };
    let name = |library: &&[u8]| {
        let fields = split_array(library).ok()?;
        let mut pairs = fields.as_chunks().0.iter();
        let [_, name] = pairs.find(|[key, _]| parse_bulk(key) == Some(b"library_name"))?;
        Some(String::from_utf8_lossy(parse_bulk(name)?).into_owned())
    };
    Ok(split_array(&reply)?.iter().filter_map(name).collect())
}

fn parse_marker(raw: &[u8]) -> Option<(Slot, u64)> {
    let (slot, t_eff) = std::str::from_utf8(raw).ok()?.split_once(' ')?;
    Some((slot.parse().ok()?, t_eff.parse().ok()?))
}

/// what the replies for the marker and its verifier say together: the marker, None without both, or why it
/// proves nothing
fn agreed(marker: &[u8], verifier: &[u8]) -> std::result::Result<Option<(Slot, u64)>, String> {
    let published = match marker {
        NIL => None,
        saved => Some(
            parse_bulk(saved)
                .and_then(parse_marker)
                .ok_or_else(|| format!("backend marker is {}", describe(saved)))?,
        ),
    };
    // older appliers wrote numeric markers before validating EXEC replies
    if marker != verifier {
        return Err("backend marker is unverified".into());
    }
    Ok(published)
}

/// the marker of a backend whose state is verified, None for an empty one
pub(crate) async fn verified_marker(conn: &mut Conn) -> Result<Option<(Slot, u64)>> {
    let [marker, verifier] = marker_keys(conn).await?;
    let marker = agreed(&marker, &verifier).map_err(Error::NeedsRebuild)?;
    if marker.is_none() {
        let found = loaded_contents(conn).await?;
        if !found.is_empty() {
            return Err(Error::NeedsRebuild(format!(
                "backend has no marker for what it holds, {found}"
            )));
        }
    }
    Ok(marker)
}

/// both keys of one moment, on a connection that only reads
async fn published(conn: &mut Conn) -> Result<std::result::Result<Option<(Slot, u64)>, String>> {
    conn.expect(&["SELECT", &STATE_DB.to_string()], OK).await?;
    let reply = conn.call(&["MGET", MARKER_KEY, VERIFIED_KEY]).await?;
    match split_array(&reply)?[..] {
        [marker, verifier] => Ok(agreed(marker, verifier)),
        _ => Err(Error::Backend(describe(&reply))),
    }
}

/// the verified marker that the process at `addr` publishes, None when it publishes none. reads only
/// and leaves other appliers alone, unlike `Applier::inspect`, which decides what to do with a
/// backend. an unverified marker is an error: `pending` means that an applier writes there now
pub async fn published_marker(addr: &str) -> Result<Option<(Slot, u64)>> {
    let published = published(&mut Conn::connect(addr).await?).await?;
    published.map_err(Error::Backend)
}

/// what a node sees that waits beside a backend, and the connection to the process that it saw
pub struct Look {
    conn: Conn,
    /// as in `published_marker`, and why the keys there prove nothing
    pub marker: std::result::Result<Option<(Slot, u64)>, String>,
    /// without a verified marker: what the backend holds, and the names of its function libraries
    pub contents: Option<Contents>,
    pub libraries: Vec<String>,
}

impl Look {
    pub async fn run_id(&mut self) -> Result<String> {
        self.conn.run_id().await
    }
}

/// all of it from one process, by reading only
pub async fn look(addr: &str) -> Result<Look> {
    let mut conn = Conn::connect(addr).await?;
    let marker = published(&mut conn).await?;
    let (mut found, mut libraries) = (None, Vec::new());
    if !matches!(marker, Ok(Some(_))) {
        let contents = loaded_contents(&mut conn).await?;
        if contents.libraries > 0 {
            libraries = library_names(&mut conn).await?;
        }
        found = Some(contents);
    }
    Ok(Look {
        conn,
        marker,
        contents: found,
        libraries,
    })
}

/// step 4 of a build
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clear {
    /// with the keys
    All,
    /// of a backend that the reading found empty (row 7 of C9): all but `FLUSHALL`
    BesideKeys,
}

/// `FLUSHALL` is the first, because it takes the marker: after a stop behind it nothing resumes
const CLEAR: [&[&str]; 7] = [
    &["FLUSHALL", "SYNC"],
    &["FUNCTION", "FLUSH", "SYNC"],
    &["SCRIPT", "FLUSH", "SYNC"],
    &["SLOWLOG", "RESET"],
    &["COMMANDLOG", "RESET", "large-request"],
    &["COMMANDLOG", "RESET", "large-reply"],
    &["HOTKEYS", "RESET"],
];

pub(crate) async fn clear(conn: &mut Conn, what: Clear) -> Result<()> {
    let from = usize::from(what == Clear::BesideKeys);
    for command in &CLEAR[from..] {
        conn.expect(command, OK).await?;
    }
    Ok(())
}

/// ends the replica role and takes back the password of the load that it was for. `Error::Loading`
/// while the backend loads, and then nothing has changed
pub(crate) async fn leave_primary(conn: &mut Conn) -> Result<()> {
    conn.expect(&["REPLICAOF", "NO", "ONE"], OK).await?;
    conn.expect(&["CONFIG", "SET", "primaryauth", ""], OK).await
}

/// the replies for the marker and its verifier; for a key of another type that is its error. MGET would
/// say that such a key is absent
pub(crate) async fn marker_keys(conn: &mut Conn) -> Result<[Bytes; 2]> {
    let mut replies = [Bytes::new(), Bytes::new()];
    for (key, reply) in [MARKER_KEY, VERIFIED_KEY].into_iter().zip(&mut replies) {
        conn.send(&["GET", key]).await?;
        *reply = conn.read_frame().await?;
        if error_code(reply) != Some(b"WRONGTYPE") {
            check(reply)?;
        }
    }
    Ok(replies)
}

impl Checked {
    /// read the target process and its contents before an offline build takes the applier connection
    pub async fn restore_target(&mut self) -> Result<(String, Contents, Vec<String>)> {
        let run_id = self.conn.run_id().await?;
        let found = loaded_contents(&mut self.conn).await?;
        let names = if found.libraries == 0 {
            Vec::new()
        } else {
            library_names(&mut self.conn).await?
        };
        Ok((run_id, found, names))
    }

    /// judges the role by the run id that `backend.run_id` holds, after the settings and before anything
    /// else (C9). a replica was left by a cut load of this node when the record names its process, and is
    /// taken back; any other one belongs to somebody else and gets no command that changes it. it takes the
    /// connection, so one that is given up half way is closed and its late reply answers no other question
    pub async fn judge_role(mut self, recorded: Option<&str>) -> Result<Checked> {
        let info = self.conn.ask(&["INFO", "server", "replication"]).await?;
        let run_id = run_id_of(&info)?;
        match info_field(&info, "role") {
            Some("master") => {
                self.forget_password(recorded == Some(&run_id)).await?;
                return Ok(self);
            }
            Some("slave") => {}
            role => return Err(Error::Backend(format!("INFO with the role {role:?}"))),
        }
        let named = |name| info_field(&info, name).unwrap_or("?");
        let primary = format!("{}:{}", named("master_host"), named("master_port"));
        let addr = &self.addr;
        if recorded != Some(&run_id) {
            return Err(Error::ForeignReplica {
                addr: addr.clone(),
                primary,
            });
        }
        tracing::warn!(addr, run_id, primary, "ending a load that was cut");
        leave_primary(&mut self.conn).await?;
        Ok(self)
    }

    /// a load that stopped between two commands leaves a primary with the password of its feed. only this
    /// node's own process gets a command for it. the value is a secret: no line shows it
    async fn forget_password(&mut self, own: bool) -> Result<()> {
        let reply = self.conn.ask(&["CONFIG", "GET", "primaryauth"]).await?;
        let password = split_array(&reply)?.get(1).copied().and_then(parse_bulk);
        if password.is_none_or(<[u8]>::is_empty) {
            return Ok(());
        }
        let addr = &self.addr;
        if !own {
            tracing::warn!(
                addr,
                "the backend has a primaryauth that no load of this node left there, it stays"
            );
            return Ok(());
        }
        tracing::warn!(addr, "taking back the primaryauth of a load that was cut");
        let forget = ["CONFIG", "SET", "primaryauth", ""];
        self.conn.expect(&forget, OK).await
    }
}

impl Applier {
    /// what the backend holds, once it has loaded. poisons like `apply`
    pub async fn contents(&mut self) -> Result<Contents> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        let out = loaded_contents(&mut self.conn).await;
        self.poisoned = out.is_err();
        out
    }

    /// the names of the function libraries of the backend. poisons like `apply`
    pub async fn library_names(&mut self) -> Result<Vec<String>> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        let out = library_names(&mut self.conn).await;
        self.poisoned = out.is_err();
        out
    }

    /// step 4 of a build: the backend forgets what C9 lists, on this connection, so a flush reaches the
    /// process whose marker was read. poisons like `apply`
    pub async fn clear(&mut self, what: Clear) -> Result<()> {
        clear(self.lend()?, what).await?;
        self.settle(None);
        if what == Clear::All {
            tracing::warn!("backend flushed, replay from slot 0");
        }
        Ok(())
    }

    /// `clear` with the keys; the caller replays from the start of its log
    pub async fn rebuild_backend(&mut self) -> Result<()> {
        self.clear(Clear::All).await
    }

    /// confirms that the backend behind this connection still holds the state this applier
    /// published, so a connection opened to its address before this call reads a verified backend
    /// (decisions B8)
    pub async fn verify(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let published = self.marker.map(|(slot, t_eff)| format!("{slot} {t_eff}"));
        let saved = marker_keys(&mut self.conn).await?;
        for (key, saved) in [MARKER_KEY, VERIFIED_KEY].into_iter().zip(&saved) {
            if &saved[..] == NIL && published.is_none()
                || published.is_some()
                    && parse_bulk(saved) == published.as_deref().map(str::as_bytes)
            {
                continue;
            }
            return Err(Error::NeedsRebuild(format!(
                "backend {key} is {}, published {published:?}",
                describe(saved)
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(lines: &str) -> Result<Contents> {
        Contents::read(format!("${}\r\n{lines}\r\n", lines.len()).as_bytes())
    }

    const NEW: &str = "# Persistence\r\nloading:0\r\n\r\n# Replication\r\nrole:master\r\n\r\n\
                       # Memory\r\nnumber_of_libraries:0\r\n\r\n# Keyspace\r\n";

    #[test]
    fn one_sign_of_use_is_enough() {
        assert!(read(NEW).unwrap().is_empty());
        let db = |line: &str| format!("{NEW}{line}\r\n");
        for (used, says) in [
            (NEW.replace("loading:0", "loading:1"), "a load under way"),
            (NEW.replace("master", "slave"), "the role of a replica"),
            (
                NEW.replace("libraries:0", "libraries:1"),
                "function libraries: 1",
            ),
            (db("db0:keys=3,expires=0,avg_ttl=0"), "3 in db 0"),
            (db("db20:keys=1,expires=1,avg_ttl=0"), "1 in db 20"),
        ] {
            let found = read(&used).unwrap();
            assert!(!found.is_empty(), "{used}");
            assert!(found.to_string().contains(says), "{found}");
        }
    }

    #[test]
    fn marker_parsing() {
        assert_eq!(parse_marker(b"12 345"), Some((12, 345)));
        for text in ["gap 12 345", "pending", "12", "12 3 4", ""] {
            assert_eq!(parse_marker(text.as_bytes()), None, "{text}");
        }
        let marker = b"$4\r\n12 3\r\n";
        assert_eq!(agreed(marker, marker), Ok(Some((12, 3))));
        assert_eq!(agreed(NIL, NIL), Ok(None));
        let wrong_type = b"-WRONGTYPE no\r\n";
        for (saved, verifier) in [
            (&marker[..], NIL),
            (NIL, marker),
            (marker, b"$4\r\n12 4\r\n"),
            (wrong_type, wrong_type),
            (b"$7\r\npending\r\n", marker),
        ] {
            assert!(agreed(saved, verifier).is_err(), "{saved:?} {verifier:?}");
        }
    }

    #[test]
    fn a_line_that_is_missing_is_no_sign_of_an_empty_backend() {
        for name in ["loading:0", "role:master", "number_of_libraries:0"] {
            let without = NEW.replace(name, "");
            assert_ne!(without, NEW);
            assert!(matches!(read(&without), Err(Error::Backend(_))), "{name}");
        }
        for odd in ["number_of_libraries:some", "db3:no"] {
            let odd = NEW.replace("number_of_libraries:0", odd);
            assert!(matches!(read(&odd), Err(Error::Backend(_))), "{odd}");
        }
        let error = Contents::read(b"-ERR no\r\n");
        assert!(matches!(error, Err(Error::Backend(_))), "{error:?}");
    }
}
