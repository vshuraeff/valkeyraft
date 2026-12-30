use bytes::{Bytes, BytesMut};
use valkeyraft_proto::STATE_DB;
use valkeyraft_resp::{encode, parse_bulk, parse_int, split_array};

use crate::{
    Error, Result,
    conn::{Conn, check, describe, run_id_of},
};

/// sees keys past their deadline without changing the keyspace: the commands of `Read` are all it
/// can send after the flag is set, and it reads client databases only
pub struct FlaggedReader(Conn);

/// the whole command set of a flagged reader, reads only (decisions B8)
enum Read<'a> {
    Select(u8),
    Scan { cursor: u64, count: u32 },
    Deadline(&'a [u8]),
    Keyspace,
    Server,
}

impl Read<'_> {
    fn encode(&self, buf: &mut BytesMut) -> Result<()> {
        match self {
            Read::Select(db) if *db >= STATE_DB => {
                return Err(Error::Backend(format!("db {db} is not a client database")));
            }
            Read::Select(db) => encode::command(buf, &["SELECT", &db.to_string()]),
            Read::Scan { cursor, count } => encode::command(
                buf,
                &["SCAN", &cursor.to_string(), "COUNT", &count.to_string()],
            ),
            Read::Deadline(key) => encode::command(buf, &[b"PEXPIRETIME".as_slice(), key]),
            Read::Keyspace => encode::command(buf, &["INFO", "keyspace"]),
            Read::Server => encode::command(buf, &["INFO", "server"]),
        }
        Ok(())
    }
}

impl FlaggedReader {
    pub async fn connect(addr: &str) -> Result<Self> {
        let mut conn = Conn::connect(addr).await?;
        conn.expect(&["CLIENT", "IMPORT-SOURCE", "ON"], b"+OK\r\n")
            .await?;
        Ok(Self(conn))
    }

    /// the run id of the server process this connection reached, for the caller to compare with the
    /// backend it verified
    pub async fn run_id(&mut self) -> Result<String> {
        let reply = self.ask(&[Read::Server]).await?.remove(0);
        check(&reply)?;
        run_id_of(&reply)
    }

    /// PEXPIRETIME of each key of client database `db`: -1 without a deadline, -2 without the key
    pub async fn deadlines(&mut self, db: u8, keys: &[Bytes]) -> Result<Vec<i64>> {
        let mut reads = vec![Read::Select(db)];
        reads.extend(keys.iter().map(|key| Read::Deadline(key)));
        self.ask(&reads)
            .await?
            .iter()
            .map(|frame| {
                parse_int(frame)
                    .filter(|&n| n >= -2)
                    .ok_or_else(|| Error::Backend(describe(frame)))
            })
            .collect()
    }

    /// one SCAN step over client database `db` from `cursor`: the next cursor (0 at the end) and the
    /// keys with their deadlines. keys past their deadline are listed (probe C7)
    pub async fn scan(
        &mut self,
        db: u8,
        cursor: u64,
        count: u32,
    ) -> Result<(u64, Vec<(Bytes, i64)>)> {
        let reads = [Read::Select(db), Read::Scan { cursor, count }];
        let reply = self.ask(&reads).await?.remove(0);
        check(&reply)?;
        let unexpected = || Error::Backend(describe(&reply));
        let [next, listed] = split_array(&reply)?[..] else {
            return Err(unexpected());
        };
        let next = parse_bulk(next)
            .and_then(|n| std::str::from_utf8(n).ok()?.parse().ok())
            .ok_or_else(unexpected)?;
        let keys = split_array(listed)?
            .into_iter()
            .map(|key| parse_bulk(key).map(|key| reply.slice_ref(key)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(unexpected)?;
        let deadlines = self.deadlines(db, &keys).await?;
        Ok((next, keys.into_iter().zip(deadlines).collect()))
    }

    /// the client databases that hold a key with a deadline, passed or not (INFO keyspace)
    pub async fn expiring_dbs(&mut self) -> Result<Vec<u8>> {
        let reply = self.ask(&[Read::Keyspace]).await?.remove(0);
        check(&reply)?;
        let text = parse_bulk(&reply)
            .and_then(|text| std::str::from_utf8(text).ok())
            .ok_or_else(|| Error::Backend(describe(&reply)))?;
        let mut dbs = Vec::new();
        for line in text.lines() {
            let Some((db, stats)) = line.strip_prefix("db").and_then(|l| l.split_once(':')) else {
                continue;
            };
            let client_db = db.parse::<u8>().ok().filter(|&db| db < STATE_DB);
            if let Some(db) = client_db
                && !stats.split(',').any(|stat| stat == "expires=0")
            {
                dbs.push(db);
            }
        }
        Ok(dbs)
    }

    /// the replies to `reads`, in one round trip
    async fn ask(&mut self, reads: &[Read<'_>]) -> Result<Vec<Bytes>> {
        let mut buf = BytesMut::new();
        for read in reads {
            read.encode(&mut buf)?;
        }
        self.0.write(&buf).await?;
        let mut replies = Vec::with_capacity(reads.len());
        for read in reads {
            let reply = self.0.read_frame().await?;
            match read {
                Read::Select(_) => check(&reply)?,
                _ => replies.push(reply),
            }
        }
        Ok(replies)
    }
}
