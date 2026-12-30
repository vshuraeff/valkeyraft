//! the admin listener: /livez, /readyz, /rollout, /status and /metrics over HTTP/1.1.
//! whoever reaches the port gets an answer, so it changes nothing, it shows nothing of a client, and it bounds
//! the size, the number and the time of the requests. it runs on a thread with a runtime of its own and reads
//! `Status` only: it answers while the runtime of the node replays a log or waits for a disk, and nobody
//! who asks can hold the node up. nothing on that thread waits for a file, a pipe or a lock that somebody
//! else holds: the log lines and the walk over the open files belong to a second thread, `watch`

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, ToSocketAddrs};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::str;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{sleep, timeout};
use valkeyraft_proto::NodeId;

use crate::config::Question;
use crate::status::{Status, Teller};
use crate::{metrics, rollout};

/// open connections. each one costs a socket, a task and a buffer
pub(crate) const MAX_CONNECTIONS: usize = 256;
const MAX_REQUEST: usize = 8 * 1024;
/// what is read and thrown away after the reply, so that a close does not cut the reply off
const MAX_UNREAD: usize = 64 * 1024;
/// for a request with its reply and the end of the connection
const TIME: Duration = Duration::from_secs(2);
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// between two rounds of `watch`
const LOOK: Duration = Duration::from_secs(1);
/// for one address, from the connection to the end of the answer
const ASK_TIME: Duration = Duration::from_secs(5);
/// of an answer to `ask`
const MAX_ANSWER: u64 = 64 * 1024;

/// dropping it tells both threads to end. they do so on their own, so the port is free some time after the
/// drop and not with it
pub(crate) struct Admin {
    _stop: Option<oneshot::Sender<()>>,
    _troubles: SyncSender<io::Error>,
}

/// opens the listener, if the configuration names one, and starts its thread and the one of `watch`
pub(crate) async fn start(addr: Option<&str>, status: Arc<Status>) -> Result<Admin> {
    let (troubles, heard) = sync_channel(1);
    let stop = match addr {
        Some(addr) => {
            let listener = TcpListener::bind(addr).await.context("bind admin_addr")?;
            let stop = spawn(listener.into_std()?, status.clone(), troubles.clone());
            Some(stop.context("start the admin thread")?)
        }
        None => None,
    };
    let measures = stop.is_some();
    std::thread::Builder::new()
        .name("watch".into())
        .spawn(move || watch(&status, &heard, measures))
        .context("start the watch thread")?;
    Ok(Admin {
        _stop: stop,
        _troubles: troubles,
    })
}

fn spawn(
    listener: std::net::TcpListener,
    status: Arc<Status>,
    troubles: SyncSender<io::Error>,
) -> io::Result<oneshot::Sender<()>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let listener = {
        let _context = runtime.enter();
        TcpListener::from_std(listener)?
    };
    let (stop, stopped) = oneshot::channel();
    std::thread::Builder::new()
        .name("admin".into())
        .spawn(move || runtime.block_on(serve(listener, status, stopped, troubles)))?;
    Ok(stop)
}

/// keeps the walk over the open files off the listener. ends with the listener and `Admin`
fn watch(status: &Status, troubles: &Receiver<io::Error>, measures: bool) {
    let mut teller = Teller::default();
    let mut trouble = None;
    loop {
        // a library user can install a subscriber that panics
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if measures {
                status.process.measure();
                if let Some(acl) = status.acl.get() {
                    status.subscriber_count.set(acl.subscribers.count() as u64);
                    status.subscriber_bytes.set(acl.subscribers.bytes() as u64);
                }
            }
            if let Some(error) = trouble.take() {
                crate::log::limited!(warn, None, %error, "admin listener cannot accept");
            }
            teller.watch(status);
        }));
        trouble = match troubles.recv_timeout(LOOK) {
            Ok(error) => Some(error),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return,
        };
    }
}

/// the connections that a new one may push out, by age: all but those between their full request and the
/// end of its reply, which takes no longer than a write into the buffer of the socket
type Evictable = Arc<Mutex<BTreeMap<u64, AbortHandle>>>;

async fn serve(
    listener: TcpListener,
    status: Arc<Status>,
    mut stopped: oneshot::Receiver<()>,
    troubles: SyncSender<io::Error>,
) {
    let mut connections = JoinSet::new();
    let evictable = Evictable::default();
    let mut accepting = true;
    let mut id = 0;
    loop {
        let accepted = tokio::select! {
            _ = &mut stopped => return,
            Some(_) = connections.join_next() => continue,
            accepted = listener.accept() => accepted,
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(error) => {
                if std::mem::take(&mut accepting) {
                    // a full channel means that a line waits already
                    let _ = troubles.try_send(error);
                }
                sleep(ACCEPT_RETRY).await;
                continue;
            }
        };
        accepting = true;
        while connections.len() >= MAX_CONNECTIONS {
            let Some((_, oldest)) = evictable.lock().expect("no panic").pop_first() else {
                break;
            };
            oldest.abort();
            connections.join_next().await;
        }
        if connections.len() >= MAX_CONNECTIONS {
            continue;
        }
        id += 1;
        let connection = Connection {
            id,
            evictable: evictable.clone(),
            status: status.clone(),
        };
        let task = connections.spawn(connection.run(stream));
        // it has not run yet: there is one thread
        evictable.lock().expect("no panic").insert(id, task);
    }
}

struct Connection {
    id: u64,
    evictable: Evictable,
    status: Arc<Status>,
}

impl Connection {
    async fn run(self, stream: TcpStream) {
        // who asks is told nothing about a request that came too slowly
        let _ = timeout(TIME, self.answer(stream)).await;
        self.take_place();
    }

    fn take_place(&self) -> Option<AbortHandle> {
        self.evictable.lock().expect("no panic").remove(&self.id)
    }

    async fn answer(&self, mut stream: TcpStream) -> io::Result<()> {
        let mut buffer = vec![0; MAX_REQUEST];
        let mut len = 0;
        let reply = loop {
            if len == buffer.len() {
                break Reply::text(431, "the request is too long");
            }
            let read = stream.read(&mut buffer[len..]).await?;
            if read == 0 {
                return Ok(());
            }
            let from = len.saturating_sub(HEAD_END.len() - 1);
            len += read;
            let end = buffer[from..len]
                .windows(HEAD_END.len())
                .position(|bytes| bytes == HEAD_END);
            if let Some(end) = end {
                break reply(&buffer[..from + end], &self.status);
            }
        };
        let place = self.take_place();
        stream.write_all(&reply.bytes()).await?;
        stream.shutdown().await?;
        if let Some(place) = place {
            self.evictable
                .lock()
                .expect("no panic")
                .insert(self.id, place);
        }
        // a close with input that nobody read is a reset, which can overtake the reply
        let mut unread = 0;
        while unread < MAX_UNREAD {
            match stream.read(&mut buffer).await? {
                0 => break,
                read => unread += read,
            }
        }
        Ok(())
    }
}

const HEAD_END: &[u8] = b"\r\n\r\n";

/// it repeats nothing of the request
struct Reply {
    code: u16,
    kind: &'static str,
    body: String,
}

impl Reply {
    fn text(code: u16, body: &str) -> Self {
        Self {
            code,
            kind: "text/plain; charset=utf-8",
            body: format!("{body}\n"),
        }
    }

    fn bytes(&self) -> Vec<u8> {
        let Self { code, kind, body } = self;
        let phrase = match code {
            200 => "OK",
            400 => "Bad Request",
            404 => "Not Found",
            405 => "Method Not Allowed",
            431 => "Request Header Fields Too Large",
            _ => "Service Unavailable",
        };
        let allow = if *code == 405 { "Allow: GET\r\n" } else { "" };
        let len = body.len();
        format!(
            "HTTP/1.1 {code} {phrase}\r\nContent-Type: {kind}\r\nContent-Length: {len}\r\n{allow}\
             Cache-Control: no-store\r\nConnection: close\r\n\r\n{body}"
        )
        .into_bytes()
    }
}

/// the answer to a request whose head ends here
fn reply(head: &[u8], status: &Status) -> Reply {
    let mut lines = head
        .split(|&byte| byte == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line));
    let words: Vec<_> = lines
        .next()
        .unwrap_or_default()
        .splitn(4, |&byte| byte == b' ')
        .collect();
    let [method, target, version] = words[..] else {
        return Reply::text(400, "not an HTTP request");
    };
    if !matches!(version, [b'H', b'T', b'T', b'P', b'/', b'1', b'.', minor] if minor.is_ascii_digit())
    {
        return Reply::text(400, "not an HTTP/1 request");
    }
    if method != b"GET" {
        return Reply::text(405, "only GET");
    }
    if lines.any(announces_body) {
        return Reply::text(400, "a request has no body here");
    }
    let mut parts = target.splitn(2, |&byte| byte == b'?');
    let path = parts.next().unwrap_or_default();
    match path {
        b"/livez" if status.look().alive => Reply::text(200, "alive"),
        b"/livez" => Reply::text(503, "the node does nothing"),
        b"/readyz" => match status.look().reason {
            None => Reply::text(200, "ready"),
            Some(reason) => Reply::text(503, reason.word()),
        },
        b"/rollout" => {
            // a query that is read as another question would get the answer to that one
            let query = parts
                .next()
                .map(|query| str::from_utf8(query).ok().and_then(rollout::list));
            let without = match query {
                None => None,
                Some(ids @ Some(_)) => ids,
                Some(None) => return Reply::text(400, "only without=, with ids and commas"),
            };
            match status.rollout(without.as_ref()) {
                Ok(()) => Reply::text(200, "yes"),
                Err(missing) => Reply::text(503, &missing),
            }
        }
        b"/status" => Reply {
            code: 200,
            kind: "application/json",
            body: status.json(),
        },
        b"/metrics" => Reply {
            code: 200,
            kind: "text/plain; version=0.0.4; charset=utf-8",
            body: metrics::text(status),
        },
        _ => Reply::text(404, "one of /livez, /readyz, /rollout, /status, /metrics"),
    }
}

/// any number of zeros is a length of 0
fn announces_body(header: &[u8]) -> bool {
    let colon = header.iter().position(|&byte| byte == b':');
    let (name, value) = header.split_at(colon.unwrap_or(header.len()));
    let value = value.strip_prefix(b":").unwrap_or_default().trim_ascii();
    name.eq_ignore_ascii_case(b"transfer-encoding")
        || (name.eq_ignore_ascii_case(b"content-length")
            && (value.is_empty() || value.iter().any(|&digit| digit != b'0')))
}

/// gives each read only what is left until the deadline, so an answer in small pieces takes no longer
struct Until {
    stream: std::net::TcpStream,
    deadline: Instant,
}

impl Read for Until {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.stream.set_read_timeout(Some(left))?;
        self.stream.read(buffer)
    }
}

/// asks the node with this `admin_addr` for the `probe` command. whether it said yes, and what it said. who
/// answers there can be somebody else, so the text can hold anything
pub fn ask(admin_addr: &str, question: Question, without: &[NodeId]) -> Result<(bool, String)> {
    let path = match question {
        Question::Live => "/livez".into(),
        Question::Ready => "/readyz".into(),
        Question::Rollout if without.is_empty() => "/rollout".into(),
        Question::Rollout => {
            let ids: Vec<_> = without.iter().map(NodeId::to_string).collect();
            format!("/rollout?without={}", ids.join(","))
        }
        Question::Status => "/status".into(),
    };
    ask_within(admin_addr, &path, ASK_TIME)
}

fn ask_within(admin_addr: &str, path: &str, time: Duration) -> Result<(bool, String)> {
    let mut answer = Vec::new();
    let mut last = io::Error::other("admin_addr names no address");
    for mut addr in admin_addr.to_socket_addrs().context("resolve admin_addr")? {
        // a listener on every address of the host is asked on this host
        match addr.ip() {
            IpAddr::V4(ip) if ip.is_unspecified() => addr.set_ip(Ipv4Addr::LOCALHOST.into()),
            IpAddr::V6(ip) if ip.is_unspecified() => addr.set_ip(Ipv6Addr::LOCALHOST.into()),
            _ => {}
        }
        let deadline = Instant::now() + time;
        let asked = std::net::TcpStream::connect_timeout(&addr, time).and_then(|mut stream| {
            // the empty buffer of a new connection takes the request at once
            stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: node\r\n\r\n").as_bytes())?;
            let node = Until { stream, deadline };
            node.take(MAX_ANSWER).read_to_end(&mut answer)
        });
        match asked {
            Ok(_) => {
                let answer = String::from_utf8_lossy(&answer);
                let (head, body) = answer
                    .split_once("\r\n\r\n")
                    .context("no HTTP answer at admin_addr")?;
                let yes = head.starts_with("HTTP/1.1 200 ");
                return Ok((yes, body.trim_end().to_owned()));
            }
            Err(error) => last = error,
        }
        answer.clear();
    }
    Err(last).context("no answer at admin_addr")
}

#[cfg(test)]
mod tests;
