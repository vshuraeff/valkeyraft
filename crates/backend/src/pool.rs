//! read pool: unflagged connections, separate RESP2 and RESP3 sub-pools, lazy SELECT.

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::{Bytes, BytesMut};
use tokio::sync::Mutex;
use valkeyraft_resp::encode;

use crate::{
    Error, Result,
    conn::{Conn, check, run_id_of},
};

struct Slot {
    /// None after a failure or a cancelled request; reopened on the next use
    conn: Option<Conn>,
    db: u8,
}

pub struct ReadPool {
    addr: String,
    resp2: Vec<Mutex<Slot>>,
    resp3: Vec<Mutex<Slot>>,
    next: AtomicUsize,
    guard: Option<fn(&[Bytes]) -> bool>,
    run_ids: Vec<String>,
}

impl ReadPool {
    /// opens `size` connections per protocol (at least one)
    pub async fn connect(addr: &str, size: usize) -> Result<ReadPool> {
        let size = size.max(1);
        let mut pool = ReadPool {
            addr: addr.to_string(),
            resp2: Vec::with_capacity(size),
            resp3: Vec::with_capacity(size),
            next: AtomicUsize::new(0),
            guard: None,
            run_ids: Vec::with_capacity(2 * size),
        };
        // all are asked before the first answer is read: a slow backend costs the open one wait for them
        // and not one for each
        let mut opened = Vec::with_capacity(2 * size);
        for resp3 in [false, true] {
            for _ in 0..size {
                let mut conn = Conn::connect(addr).await?;
                let mut buf = BytesMut::new();
                // in front of HELLO: `run_id_of` reads the form of RESP2
                encode::command(&mut buf, &["INFO", "server"]);
                if resp3 {
                    encode::command(&mut buf, &["HELLO", "3"]);
                }
                conn.write(&buf).await?;
                opened.push((conn, resp3));
            }
        }
        for (mut conn, resp3) in opened {
            let info = conn.read_frame().await?;
            check(&info)?;
            pool.run_ids.push(run_id_of(&info)?);
            if resp3 {
                check(&conn.read_frame().await?)?;
            }
            let slot = Mutex::new(Slot {
                conn: Some(conn),
                db: 0,
            });
            if resp3 {
                pool.resp3.push(slot)
            } else {
                pool.resp2.push(slot)
            }
        }
        Ok(pool)
    }

    /// the run ids of the server processes that the connections of `connect` reached, one for each, for
    /// the caller to compare with the backend it verified. a connection that is opened again later is not
    /// among them
    pub fn run_ids(&self) -> &[String] {
        &self.run_ids
    }

    /// hook point: in debug builds `exec` asserts that `is_read` accepts every argv
    /// (the caller passes the route table's read check)
    pub fn with_read_guard(mut self, is_read: fn(&[Bytes]) -> bool) -> Self {
        self.guard = Some(is_read);
        self
    }

    /// runs one read command on database `db` and returns the raw reply frame (error replies included).
    /// never for write commands: the caller guarantees it.
    pub async fn exec(&self, db: u8, resp3: bool, argv: &[Bytes]) -> Result<Bytes> {
        let mut replies = self.exec_all(db, resp3, &[argv]).await?;
        Ok(replies.pop().expect("one reply per command"))
    }

    /// like exec, for several commands in one round trip: one reply each
    pub async fn exec_all<C: AsRef<[Bytes]>>(
        &self,
        db: u8,
        resp3: bool,
        cmds: &[C],
    ) -> Result<Vec<Bytes>> {
        debug_assert!(
            cmds.iter()
                .all(|argv| self.guard.is_none_or(|g| g(argv.as_ref()))),
            "write command sent to the read pool"
        );
        let pool = if resp3 { &self.resp3 } else { &self.resp2 };
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        let free = (0..pool.len()).find_map(|i| pool[(start + i) % pool.len()].try_lock().ok());
        let mut slot = match free {
            Some(g) => g,
            None => pool[start % pool.len()].lock().await,
        };
        // the connection leaves the slot while a request is in flight: if this future is dropped
        // between the write and the complete reply, it is dropped with it and reopened on next use
        let mut conn = match slot.conn.take() {
            Some(c) => c,
            None => {
                slot.db = 0;
                open(&self.addr, resp3, &self.run_ids[0]).await?
            }
        };
        let replies = run(&mut conn, slot.db, db, cmds).await?;
        slot.conn = Some(conn);
        slot.db = db;
        Ok(replies)
    }
}

/// in the place of a connection that a dropped request took with it. another process than that one can hold
/// another dataset, and nobody has looked at it
async fn open(addr: &str, resp3: bool, run_id: &str) -> Result<Conn> {
    let mut conn = Conn::connect(addr).await?;
    let reached = run_id_of(&conn.call(&["INFO", "server"]).await?)?;
    if reached != run_id {
        return Err(Error::Backend(format!(
            "a read reached process {reached}, not {run_id}"
        )));
    }
    if resp3 {
        conn.call(&["HELLO", "3"]).await?;
    }
    Ok(conn)
}

/// sends [SELECT db] and the commands on a connection currently on database `cur`
async fn run<C: AsRef<[Bytes]>>(
    conn: &mut Conn,
    cur: u8,
    db: u8,
    cmds: &[C],
) -> Result<Vec<Bytes>> {
    let mut buf = BytesMut::new();
    let select = cur != db;
    if select {
        encode::command(&mut buf, &["SELECT", &db.to_string()]);
    }
    for argv in cmds {
        encode::command(&mut buf, argv.as_ref());
    }
    conn.write(&buf).await?;
    if select {
        check(&conn.read_frame().await?)?;
    }
    let mut replies = Vec::with_capacity(cmds.len());
    for _ in cmds {
        replies.push(conn.read_frame().await?);
    }
    Ok(replies)
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Buf;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use valkeyraft_resp::parse_request;

    use super::*;

    /// answers INFO with the run id `process`, a digit, HELLO with an empty map, SLOW after 3 s with +slow, anything else with
    /// +<name>
    async fn fake_server(accepts: Arc<AtomicUsize>, process: Arc<AtomicUsize>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                accepts.fetch_add(1, Ordering::Relaxed);
                let process = process.clone();
                tokio::spawn(async move {
                    let mut buf = BytesMut::new();
                    while s.read_buf(&mut buf).await.is_ok_and(|n| n > 0) {
                        while let Ok(Some((argv, used))) = parse_request(&buf) {
                            buf.advance(used);
                            let reply = match &argv[0][..] {
                                b"INFO" => {
                                    let process = process.load(Ordering::Relaxed);
                                    format!("$10\r\nrun_id:{process}\r\n\r\n").into()
                                }
                                b"HELLO" => b"%0\r\n".to_vec(),
                                b"SLOW" => {
                                    // far later than any test of this file gives it up
                                    tokio::time::sleep(Duration::from_secs(30)).await;
                                    b"+slow\r\n".to_vec()
                                }
                                name => [b"+", name, b"\r\n"].concat(),
                            };
                            if s.write_all(&reply).await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn exec_all_answers_every_command_in_order() {
        let addr = fake_server(Arc::default(), Arc::default()).await;
        let pool = ReadPool::connect(&addr, 1).await.unwrap();
        let cmds = ["A", "B", "C"].map(|name| [Bytes::from(name)]);
        for db in [0, 1, 1] {
            let replies = pool.exec_all(db, true, &cmds).await.unwrap();
            assert_eq!(replies, ["+A\r\n", "+B\r\n", "+C\r\n"], "db {db}");
        }
    }

    #[tokio::test]
    async fn cancelled_exec_drops_its_connection() {
        let accepts = Arc::new(AtomicUsize::new(0));
        let process = Arc::new(AtomicUsize::new(1));
        let addr = fake_server(accepts.clone(), process.clone()).await;
        let pool = ReadPool::connect(&addr, 1).await.unwrap();
        assert_eq!(accepts.load(Ordering::Relaxed), 2);

        let slow = [Bytes::from_static(b"SLOW")];
        let cancelled = tokio::time::timeout(Duration::from_millis(50), pool.exec(0, false, &slow));
        assert!(cancelled.await.is_err(), "the slow read must be cancelled");

        // a reused connection would deliver the pending +slow here
        let fast = pool
            .exec(0, false, &[Bytes::from_static(b"FAST")])
            .await
            .unwrap();
        assert_eq!(&fast[..], b"+FAST\r\n");
        assert_eq!(accepts.load(Ordering::Relaxed), 3);
        let again = pool
            .exec(0, false, &[Bytes::from_static(b"PING")])
            .await
            .unwrap();
        assert_eq!(&again[..], b"+PING\r\n");
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            3,
            "a completed request keeps its connection"
        );

        // the next one that is dropped is not replaced by a connection to another process
        let cancelled = tokio::time::timeout(Duration::from_millis(50), pool.exec(0, false, &slow));
        assert!(cancelled.await.is_err());
        process.store(2, Ordering::Relaxed);
        let fast = pool.exec(0, false, &[Bytes::from_static(b"FAST")]).await;
        assert!(matches!(fast, Err(Error::Backend(_))), "{fast:?}");
    }
}
