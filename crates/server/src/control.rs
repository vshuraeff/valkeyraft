//! the control socket (decisions B6): the way back into a cluster whose administrators
//! cannot sign in. `recover-access` asks the running node of its host for one ordered ACL write, which gives
//! the user `default` its initial rights again. nobody signs in here, so only the user of the node and root
//! get through: by the directory, by the mode of the socket and by the uid of the caller

use std::fs::{self, DirBuilder, File, FileType};
use std::io::{self, ErrorKind, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use rustix::fs::{FlockOperation, OFlags, flock};
use rustix::io::Errno;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixListener;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};
use valkeyraft_backend::UNIX_PREFIX;
use valkeyraft_cmd::Command;
use valkeyraft_cmd::acl::recovery;
use valkeyraft_cmd::spop::Candidates;
use valkeyraft_proto::{EntryKind, Mode};

use crate::api::{Clients, Reply, Request, never_proposed};
use crate::auth::Acl;
use crate::config::{Config, SOCKET_PATH, hash_of_file};
use crate::status::Status;

const MAX_REQUEST: u64 = 1024;
const REQUEST_TIME: Duration = Duration::from_secs(2);
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// how long the command waits. the requests of others can come first, and a write has no time limit
const ANSWER_TIME: Duration = Duration::from_secs(30);
const OK: &[u8] = b"+OK\r\n";
const NO_SOCKET: &str = "control_socket names a file that is no socket";
const NO_LOCK: &str = "the lock file of control_socket is no plain file";
const ASKS: &str = "recover-access";

/// the new password of `default`, as its SHA-256 in hex. it has no Debug, so nothing prints it
#[derive(Clone, PartialEq, Eq)]
pub enum Password {
    /// that of the node file
    File(String),
    /// that of --password-file
    Option(String),
    None,
}

impl Password {
    pub fn choose(config: &Config, file: Option<&Path>, nopass: bool) -> Result<Self> {
        if nopass {
            return Ok(Self::None);
        }
        if let Some(file) = file {
            return hash_of_file(file)
                .context("read the file of --password-file")
                .map(Self::Option);
        }
        let hash = config.password_hash()?;
        hash.map(Self::File).context(
            "the node file has no password, so everybody could sign in: name one with --password-file, or \
             say --nopass",
        )
    }

    /// what the log says of it
    fn source(&self) -> &'static str {
        match self {
            Self::File(_) => "file",
            Self::Option(_) => "option",
            Self::None => "none",
        }
    }

    fn hash(&self) -> Option<&str> {
        match self {
            Self::File(hash) | Self::Option(hash) => Some(hash),
            Self::None => None,
        }
    }

    fn request(&self) -> String {
        let (source, hash) = (self.source(), self.hash().unwrap_or("-"));
        format!("{ASKS} {source} {hash}\n")
    }

    /// what `request` writes and nothing else
    fn read(request: &[u8]) -> Option<Self> {
        let request = str::from_utf8(request).ok()?;
        let hash = request.strip_suffix('\n')?.rsplit(' ').next()?;
        let digits =
            hash.len() == 64 && hash.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
        let password = match request.split(' ').nth(1)? {
            "file" if digits => Self::File(hash.into()),
            "option" if digits => Self::Option(hash.into()),
            "none" => Self::None,
            _ => return None,
        };
        (password.request() == request).then_some(password)
    }
}

/// where the socket stands, without links
#[derive(Debug)]
pub(crate) struct Place {
    dir: PathBuf,
    socket: PathBuf,
    /// a start creates `dir`
    missing: bool,
    /// the user of the node
    uid: u32,
}

/// the rules of control_socket for a node of this uid. changes nothing
pub(crate) fn place(control_socket: &Path, backend_addr: &str, uid: u32) -> Result<Place> {
    let parts = control_socket.parent().zip(control_socket.file_name());
    let (dir, name) = parts.context("control_socket names no file")?;
    let dir = resolve(dir).context("the directory of control_socket")?;
    let missing = !dir
        .try_exists()
        .context("the directory of control_socket")?;
    ensure!(
        !missing || dir.parent().is_some_and(Path::is_dir),
        "the directory of control_socket does not exist, and neither does the one above it: a start \
         creates one level only"
    );
    if let Some(backend) = backend_addr.strip_prefix(UNIX_PREFIX) {
        let backend = resolve(Path::new(backend)).context("the socket of backend_addr")?;
        let shared = backend.parent().context("backend_addr names no file")?;
        ensure!(
            !dir.ancestors().any(|above| same(above, shared)),
            "control_socket must not stand in the directory of the backend socket or below it: the \
             backend can have the uid of the node, and then nothing else keeps it out"
        );
    }
    if !missing {
        ensure_private(&dir, uid)?;
    }
    let socket = dir.join(name);
    ensure!(
        socket.as_os_str().len() <= SOCKET_PATH,
        "the path of control_socket has more than {SOCKET_PATH} bytes without its links"
    );
    taken(&socket, FileTypeExt::is_socket, NO_SOCKET)?;
    taken(&lock_of(&socket), FileType::is_file, NO_LOCK)?;
    Ok(Place {
        dir,
        socket,
        missing,
        uid,
    })
}

/// the path without links. what does not exist at its end stays as it is written
fn resolve(path: &Path) -> io::Result<PathBuf> {
    match path.canonicalize() {
        Err(error) if error.kind() == ErrorKind::NotFound => {
            // nobody knows yet where a link to nothing will lead
            let parts = path.parent().zip(path.file_name());
            match parts.filter(|_| path.symlink_metadata().is_err()) {
                Some((above, name)) => Ok(resolve(above)?.join(name)),
                None => Err(error),
            }
        }
        resolved => resolved,
    }
}

/// one directory, also when it is mounted at two places
fn same(one: &Path, other: &Path) -> bool {
    let id = |path: &Path| fs::metadata(path).map(|dir| (dir.dev(), dir.ino())).ok();
    one == other || id(one).is_some_and(|one| Some(one) == id(other))
}

fn ensure_private(dir: &Path, uid: u32) -> Result<()> {
    let found = fs::symlink_metadata(dir).context("the directory of control_socket")?;
    ensure!(
        found.is_dir() && found.uid() == uid && found.mode() & 0o777 == 0o700,
        "the directory of control_socket must belong to the user of the node (uid {uid}) and have the mode \
         0700; it stays as it is"
    );
    Ok(())
}

/// whether a file of this kind stands there. any other one is an error
fn taken(path: &Path, kind: fn(&FileType) -> bool, other: &'static str) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(file) => {
            ensure!(kind(&file.file_type()), other);
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context("control_socket"),
    }
}

fn lock_of(socket: &Path) -> PathBuf {
    let mut lock = socket.as_os_str().to_owned();
    lock.push(".lock");
    lock.into()
}

/// makes this process the owner of the name of the socket, or ends at once when another one is. a connect
/// does not tell a living owner from a dead one: a full queue refuses too. the file stays for ever: when it
/// is removed, two starts can each lock a file of their own
fn own(socket: &Path) -> Result<File> {
    let lock = crate::wal::private_file()
        .read(true)
        .create(true)
        .truncate(false)
        .custom_flags(OFlags::NOFOLLOW.bits() as i32)
        .open(lock_of(socket))
        .context("open the lock file of control_socket")?;
    ensure!(lock.metadata()?.is_file(), NO_LOCK);
    match flock(&lock, FlockOperation::NonBlockingLockExclusive) {
        Err(Errno::WOULDBLOCK) => bail!("another node holds control_socket {}", socket.display()),
        locked => locked.context("lock the name of control_socket")?,
    }
    Ok(lock)
}

/// the listener and its name, which the kernel frees when the process ends in any way
#[derive(Debug)]
pub(crate) struct Socket {
    // dropped in this order: nobody gets the name before the listener is closed
    listener: UnixListener,
    _lock: File,
}

/// opens the socket. one that a dead node left is replaced
pub(crate) fn listen(place: &Place) -> Result<Socket> {
    if place.missing {
        let created = DirBuilder::new().mode(0o700).create(&place.dir);
        created.context("create the directory of control_socket")?;
    }
    ensure_private(&place.dir, place.uid)?;
    let lock = own(&place.socket)?;
    if taken(&place.socket, FileTypeExt::is_socket, NO_SOCKET)? {
        fs::remove_file(&place.socket).context("remove the old control_socket")?;
    }
    let listener = UnixListener::bind(&place.socket).context("bind control_socket")?;
    let mode = fs::Permissions::from_mode(0o600);
    fs::set_permissions(&place.socket, mode).context("the mode of control_socket")?;
    Ok(Socket {
        listener,
        _lock: lock,
    })
}

struct Caller {
    uid: u32,
    pid: Option<i32>,
}

pub(crate) struct Control {
    clients: Clients,
    acl: Arc<Acl>,
    status: Arc<Status>,
    uid: u32,
    /// as valkey names a client of a unix socket in MONITOR
    source: String,
}

impl Control {
    pub(crate) fn new(clients: Clients, acl: Arc<Acl>, status: Arc<Status>, place: &Place) -> Self {
        Self {
            clients,
            acl,
            status,
            uid: place.uid,
            source: format!("{UNIX_PREFIX}{}", place.socket.display()),
        }
    }

    /// one connection after the other. a node without its actor drops it (`crate::beside`)
    pub(crate) async fn serve(self, socket: Socket) -> Result<()> {
        loop {
            let stream = match socket.listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) => {
                    tracing::warn!(%error, "control_socket cannot accept");
                    sleep(ACCEPT_RETRY).await;
                    continue;
                }
            };
            match stream.peer_cred() {
                Ok(caller) => {
                    let (uid, pid) = (caller.uid(), caller.pid());
                    self.converse(stream, Caller { uid, pid }).await;
                }
                Err(error) => tracing::warn!(%error, "control_socket refused an unknown caller"),
            }
        }
    }

    async fn converse(&self, mut stream: impl AsyncRead + AsyncWrite + Unpin, caller: Caller) {
        let answer = self.answer(&mut stream, &caller).await;
        // what was ordered is ordered, whether or not the caller is still there
        let _ = timeout(REQUEST_TIME, stream.write_all(answer.as_bytes())).await;
    }

    async fn answer(&self, stream: impl AsyncRead + Unpin, caller: &Caller) -> String {
        let &Caller { uid, pid } = caller;
        if uid != self.uid && uid != 0 {
            tracing::warn!(uid, pid, "control_socket refused a caller with another uid");
            return refused("this user may not use control_socket");
        }
        let mut request = Vec::new();
        let mut stream = stream.take(MAX_REQUEST + 1);
        match timeout(REQUEST_TIME, stream.read_to_end(&mut request)).await {
            Err(_) => return refused("no whole request within 2 s"),
            Ok(Err(_)) => return refused("the request cannot be read"),
            Ok(Ok(_)) if request.len() as u64 > MAX_REQUEST => {
                return refused("the request has more than 1024 bytes");
            }
            Ok(Ok(_)) => {}
        }
        match Password::read(&request) {
            Some(password) => self.recover(caller, &password).await,
            None => refused("not a request of this build"),
        }
    }

    /// orders the write as a client's ACL SETUSER is ordered, and says how it ended
    async fn recover(&self, caller: &Caller, password: &Password) -> String {
        match self.ask(Request::Check).await {
            Some(reply) if reply == OK => {}
            Some(refusal) => return refused(&text(&refusal)),
            None => return refused("the node stops"),
        }
        let argv = recovery(password.hash());
        let (done, applied) = oneshot::channel();
        let command = Command::Plain(argv.clone());
        let reply = self
            .ask(|reply| Request::Submit {
                db: 0,
                resp3: false,
                mode: Mode::Quorum,
                kind: EntryKind::Cmd,
                commands: vec![command],
                watch: Vec::new(),
                reply,
                applied: done,
                early: Arc::new(AtomicBool::new(false)),
                retry_eval: None,
                boundary: None,
                candidates: Candidates::default(),
                registration: None,
                read_admission: None,
            })
            .await;
        let slot = applied.await.ok().flatten();
        let (said, answer) = match reply {
            Some(reply) if reply == OK => {
                self.monitor(&argv).await;
                let slot = slot.map_or_else(|| "-".into(), |slot| slot.to_string());
                (
                    "default has its initial rights again",
                    format!("done {slot}\n"),
                )
            }
            // the node also says that it has no quorum when it lost it behind a proposal, whose write can
            // still come. a refusal in the moment since the check looks the same
            None => ("the result is unknown", "unknown\n".into()),
            Some(reply) if reply.starts_with(b"-CLUSTERDOWN") && !never_proposed(&reply) => {
                ("the result is unknown", "unknown\n".into())
            }
            // the words of valkey repeat a rule, and one holds the hash
            Some(_) if slot.is_some() => {
                return "refused the backend took the write and refused its rules\n".into();
            }
            // the node refused it before it was proposed
            Some(refusal) => return refused(&text(&refusal)),
        };
        self.status.access_recoveries.add(1);
        tracing::warn!(
            event = "access_recovered",
            uid = caller.uid,
            pid = caller.pid,
            slot,
            password = password.source(),
            "recover-access ordered ACL SETUSER default: {said}"
        );
        answer
    }

    /// None when the node has stopped
    async fn ask(&self, make: impl FnOnce(Reply) -> Request) -> Option<Bytes> {
        let (reply, answer) = oneshot::channel();
        self.clients.send(make(reply)).await.ok()?;
        answer.await.ok()
    }

    /// the store shows the writes of other nodes only
    async fn monitor(&self, argv: &[Bytes]) {
        let subscribers = &self.acl.subscribers;
        let _permission = subscribers.monitor_gate.read().await;
        subscribers.monitor_line(0, &self.source, argv);
    }
}

fn refused(why: &str) -> String {
    format!("refused {why}; nothing was ordered\n")
}

/// an error reply of the node as text
fn text(reply: &[u8]) -> String {
    let reply = String::from_utf8_lossy(reply);
    reply.trim_start_matches('-').trim_end().to_owned()
}

/// asks the node behind this control_socket; the slot of the write
pub fn recover(control_socket: &Path, password: &Password) -> Result<String> {
    recover_within(control_socket, password, ANSWER_TIME)
}

fn recover_within(control_socket: &Path, password: &Password, time: Duration) -> Result<String> {
    let mut node = UnixStream::connect(control_socket).context(
        "nothing was ordered: no way to control_socket. the node has to run, started with this setting, and \
         only its own user and root get there",
    )?;
    node.set_read_timeout(Some(time))?;
    // a node that refuses without a look at the request ends the connection, and its answer is there
    let _ = node
        .write_all(password.request().as_bytes())
        .and_then(|()| node.shutdown(Shutdown::Write));
    let mut answer = Vec::new();
    let _ = node.take(MAX_REQUEST).read_to_end(&mut answer);
    // whoever answers does not write to the terminal
    let control = |c: char| c.is_control() && c != '\n';
    let answer = String::from_utf8_lossy(&answer).replace(control, "?");
    match answer
        .strip_suffix('\n')
        .and_then(|answer| answer.split_once(' '))
    {
        Some(("done", slot)) => Ok(slot.into()),
        Some(("refused", why)) => bail!("the node refused: {why}"),
        _ => bail!(
            "the result is unknown: the node did not say how the write ended. run the same command again; a \
             second time has the same effect"
        ),
    }
}

#[cfg(test)]
mod tests;
