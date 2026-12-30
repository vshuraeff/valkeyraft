use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    fs::{File, OpenOptions},
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process::Command,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::sleep,
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Context, Result, bail, ensure};
use redis::{Connection, RedisError, Value, cmd};
use rustix::{
    fs::{FlockOperation, OFlags, flock},
    io::Errno,
};
use sha2::{Digest, Sha256};

use crate::output;

/// on every container of the pool, with the hash of what it was created with. a container without it
/// is somebody else's and is never removed
pub const LABEL: &str = "valkeyraft.kept-backend";
/// a setting of valkey-server that tells whose process answers on a port: docker can report that it
/// publishes a port on which another server listens (seen on OrbStack). it has no effect, because
/// syslog is off, and valkey refuses to change it while it runs
pub const IDENTITY: &str = "syslog-ident";
const POOL: Pool = Pool {
    // not vr-e2e-, which the harness takes for what a killed run left
    name: "vr-kept-backend",
    // the ranges below belong to the lanes of the e2e harness
    first_port: 17300,
    backends: 100,
    // not TMPDIR, which can differ between the runs of one host
    lock_dir: "/tmp",
    docker: "docker",
};
/// as the image starts it, so with its user and umask. a process that fails is not started again
/// without a pause
const LOOP: &str = "while :; do find /data -mindepth 1 -delete; \
                    docker-entrypoint.sh valkey-server \"$@\" || sleep 1; done";
/// a new process answers after some 20 ms; one that takes longer than this gets a new container
const ANSWER: Duration = Duration::from_secs(3);
/// of a new container on a busy host
const START: Duration = Duration::from_secs(60);

/// name, port and lock of a backend follow from its number. a test has a pool of its own
#[derive(Clone, Copy)]
struct Pool<'a> {
    name: &'a str,
    /// of backend 0, on 127.0.0.1
    first_port: u16,
    backends: u16,
    lock_dir: &'a str,
    docker: &'a str,
}

/// something else than the backend has its port or its name. nothing is done to it
#[derive(Debug)]
struct Stranger(String);

impl fmt::Display for Stranger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Stranger {}

/// what a backend is started with
pub struct Profile<'a> {
    /// with its digest
    pub image: &'a str,
    pub platform: &'a str,
    /// lines NAME=value and comments, in the format of docker --env-file
    pub env_file: &'a Path,
    /// of valkey-server: `--name` and value in turn
    pub flags: Vec<String>,
}

impl Profile<'_> {
    /// the arguments of docker run after name, port and label. the environment by its content: the
    /// path of the file differs between the worktrees that share the containers
    fn args(&self) -> Result<Vec<String>> {
        let env = std::fs::read_to_string(self.env_file)
            .with_context(|| format!("read {}", self.env_file.display()))?;
        let mut args = vec![
            format!("--platform={}", self.platform),
            "--add-host=host.docker.internal:host-gateway".into(),
            // the loop is process 1 and ignores SIGTERM
            "--stop-signal=KILL".into(),
            // the only driver that bounds its files by default
            "--log-driver=local".into(),
        ];
        let env = env.lines().map(str::trim);
        for line in env.filter(|l| !l.is_empty() && !l.starts_with('#')) {
            // docker takes the value of a bare name from its own environment, which the hash misses
            ensure!(
                line.split_once('=')
                    .is_some_and(|(name, _)| !name.is_empty()),
                "{}: {line:?} is not NAME=value",
                self.env_file.display()
            );
            args.push(format!("--env={line}"));
        }
        args.extend([self.image, "sh", "-c", LOOP, "sh"].map(String::from));
        args.extend(self.flags.iter().cloned());
        Ok(args)
    }
}

/// a backend that this process has for itself: a new process without data when it is handed out. the
/// lease ends with its last holder (`share`), also when that is killed
pub struct Kept {
    addr: SocketAddr,
    container: String,
    /// value of IDENTITY in the process of this container
    identity: String,
    docker: String,
    /// locked; holds the hash of the container that was last started for this number
    file: File,
    args: Vec<String>,
    hash: String,
    /// the process on the port has shown the identity, and its container was not given up since
    proved: AtomicBool,
}

impl Kept {
    /// the first backend that nobody has. creates its container when there is none, or none that was
    /// created with this profile. a number whose port somebody else has is left out
    pub fn lease(profile: &Profile) -> Result<Kept> {
        Kept::lease_in(&POOL, profile)
    }

    fn lease_in(pool: &Pool, profile: &Profile) -> Result<Kept> {
        static TOLD: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
        let profile_args = profile.args()?;
        let hash = hash(&profile_args);
        let mut strangers = String::new();
        for number in 0..pool.backends {
            let Some(mut file) = try_lock(pool.lock_dir, number)? else {
                continue;
            };
            let mut known = String::new();
            file.read_to_string(&mut known)?;
            let container = format!("{}-{number}", pool.name);
            let identity = format!("{container}-{hash}");
            let mut args = profile_args.clone();
            args.extend([format!("--{IDENTITY}"), identity.clone()]);
            let port = pool.first_port + number;
            let kept = Kept {
                addr: SocketAddr::from(([127, 0, 0, 1], port)),
                container,
                identity,
                docker: pool.docker.into(),
                file,
                args,
                hash: hash.clone(),
                proved: AtomicBool::new(false),
            };
            let ready = if known == kept.hash {
                kept.renew()
            } else {
                kept.replace()
            };
            // a late answer on a busy host says nothing about the process, so it is asked once more
            let check = |c| ensure_new(c, &profile.flags);
            match ready.and_then(|c| check(c).or_else(|_| check(kept.connect()?))) {
                Ok(()) => return Ok(kept),
                Err(error) if error.is::<Stranger>() => {
                    if TOLD.lock().unwrap().insert(port) {
                        println!("backend {} is left out: {error}", kept.container);
                    }
                    strangers += &format!("\n{error}");
                }
                Err(error) => return Err(error.context(format!("backend {}", kept.container))),
            }
        }
        bail!(
            "all {} kept backends are taken: {}/valkeyraft-backend-*.lock{strangers}",
            pool.backends,
            pool.lock_dir
        )
    }

    pub fn addr(&self) -> String {
        self.addr.to_string()
    }

    pub fn container(&self) -> &str {
        &self.container
    }

    /// what the process of this backend answers to CONFIG GET with IDENTITY
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// a handle for another process that uses the backend, a node for example: the lease lasts until
    /// that is closed too. else a node that outlives a killed test would write to the backend of the
    /// next one
    pub fn share(&self) -> Result<File> {
        self.file.try_clone().context("share a lease")
    }

    /// ends the process and waits for the next one, which has no data. a container whose process does
    /// not end or that is gone is replaced
    pub fn restart(&self) -> Result<()> {
        self.renew().map(drop)
    }

    /// a connection to the new process
    fn renew(&self) -> Result<Connection> {
        self.next_process().or_else(|error| {
            println!("{} gets a new container: {error:#}", self.container);
            self.replace()
        })
    }

    fn next_process(&self) -> Result<Connection> {
        // the process of the lease before can still be on its way out
        let old = until(ANSWER, || self.end_process())?;
        until(ANSWER, || {
            let mut c = self.connect()?;
            ensure!(run_id(&mut c)? != old, "the process stays");
            Ok(c)
        })
    }

    /// the run id of the process that it has ended. nothing else here sends a command that hurts, and
    /// this one goes over the connection on which the process has just shown whose it is
    fn end_process(&self) -> Result<String> {
        let mut c = self.connect()?;
        let old = run_id(&mut c)?;
        match cmd("SHUTDOWN").arg("NOSAVE").query::<Value>(&mut c) {
            Err(e) if e.is_io_error() && !e.is_timeout() => Ok(old),
            other => bail!("SHUTDOWN NOSAVE: {other:?}"),
        }
    }

    /// a connection on which the process has shown the identity of this backend
    pub fn connect(&self) -> Result<Connection> {
        // a connection that breaks can be that of a process which starts or ends
        let failed = |e: RedisError| match e.is_io_error() {
            true => anyhow::Error::from(e),
            false => Stranger(format!("{} does not say whose it is: {e}", self.addr)).into(),
        };
        let client = redis::Client::open(format!("redis://{}", self.addr))?;
        let mut c = client.get_connection_with_timeout(ANSWER).map_err(failed)?;
        c.set_read_timeout(Some(ANSWER))?;
        c.set_write_timeout(Some(ANSWER))?;
        let found: HashMap<String, String> = cmd("CONFIG")
            .arg("GET")
            .arg(IDENTITY)
            .query(&mut c)
            .map_err(failed)?;
        let found = found.get(IDENTITY);
        if found != Some(&self.identity) {
            let (addr, own) = (self.addr, &self.identity);
            bail!(Stranger(format!(
                "{addr} is taken by a server with the {IDENTITY} {found:?}, not {own:?}"
            )));
        }
        self.proved.store(true, Ordering::Relaxed);
        Ok(c)
    }

    fn replace(&self) -> Result<Connection> {
        // nothing is known about the container until it answers
        self.proved.store(false, Ordering::Relaxed);
        self.file.set_len(0)?;
        let name = format!("name=^{}$", self.container);
        // both in one answer: the name can be another container's a moment later, the id cannot
        let format = format!("{{{{.ID}}}} {{{{.Label {LABEL:?}}}}}");
        let ps = ["ps", "-a", "--no-trunc", "--filter", &name, "--format"];
        let found = self.docker(ps.into_iter().chain([format.as_str()]))?;
        let own = found
            .lines()
            .next()
            .map(|l| l.split_once(' ').unwrap_or((l, "")));
        match own {
            None => {}
            Some((_, "")) => {
                bail!(Stranger(format!(
                    "the name is taken by a container without the label {LABEL}"
                )))
            }
            Some((id, _)) => drop(self.docker(["rm", "-f", "-v", id])?),
        }
        // not left to docker, see IDENTITY. the port of the container just removed can answer for a
        // moment longer
        let patience = own.map_or(Duration::ZERO, |_| ANSWER);
        until(patience, || self.ensure_free())
            .map_err(|e| Stranger(format!("{} is taken: {e}", self.addr)))?;
        let label = format!("{LABEL}={}", self.hash);
        let port = format!("{}:6379", self.addr);
        let options = ["run", "-d", "--name", &self.container, "--label", &label];
        let args = self.args.iter().map(String::as_str);
        // one that cannot start stays and has the label
        self.docker(options.into_iter().chain(["-p", &port]).chain(args))?;
        let c = until(START, || self.connect())?;
        (&self.file).write_all(self.hash.as_bytes())?;
        Ok(c)
    }

    /// nobody listens on the port. asked by a connection, as a bind to 127.0.0.1 can succeed beside a
    /// server that listens on all addresses
    fn ensure_free(&self) -> Result<()> {
        match TcpStream::connect_timeout(&self.addr, ANSWER) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => Ok(()),
            Err(e) => bail!("{e}"),
            Ok(_) => bail!("a server that is not ours accepts connections"),
        }
    }

    fn docker<'a>(&self, args: impl IntoIterator<Item = &'a str>) -> Result<String> {
        // keep the lease until docker exits, even if this process is killed
        output(Command::new(&self.docker).args(args).stdin(self.share()?))
    }
}

impl Drop for Kept {
    /// the container stays without the data of this lease. best effort: the next lease ends the
    /// process again. a backend that never proved to be one gets nothing
    fn drop(&mut self) {
        if *self.proved.get_mut() {
            let _ = self.end_process();
        }
    }
}

/// no key in any database, and the settings are those of the flags. the environment cannot be asked
/// for: the hash covers it
fn ensure_new(mut c: Connection, flags: &[String]) -> Result<()> {
    let keyspace: String = cmd("INFO").arg("keyspace").query(&mut c)?;
    ensure!(!keyspace.contains("db"), "a new process has {keyspace}");
    for flag in flags.chunks(2) {
        let [name, value] = flag else {
            bail!("{flag:?} is no flag with a value");
        };
        let name = name.trim_start_matches("--");
        let found: HashMap<String, String> = cmd("CONFIG").arg("GET").arg(name).query(&mut c)?;
        ensure!(found.get(name) == Some(value), "{name}: {found:?}");
    }
    Ok(())
}

fn hash(args: &[String]) -> String {
    format!("{:x}", Sha256::digest(args.join("\0")))
}

fn run_id(c: &mut Connection) -> Result<String> {
    let info: String = cmd("INFO").arg("server").query(c)?;
    let id = info.lines().find_map(|l| l.strip_prefix("run_id:"));
    Ok(id.context("INFO without a run_id")?.to_string())
}

/// the first success, or the last error when the time is over. a stranger is not asked again
pub(crate) fn until<T>(timeout: Duration, mut attempt: impl FnMut() -> Result<T>) -> Result<T> {
    let started = Instant::now();
    loop {
        let result = attempt();
        let stranger = result.as_ref().is_err_and(|e| e.is::<Stranger>());
        if result.is_ok() || stranger || started.elapsed() >= timeout {
            return result;
        }
        sleep(Duration::from_millis(2));
    }
}

/// None while somebody has the backend
fn try_lock(dir: &str, number: u16) -> Result<Option<File>> {
    let path = Path::new(dir).join(format!("valkeyraft-backend-{number}.lock"));
    let open = || -> Result<Option<File>> {
        // the file is never removed: all have to lock the same inode
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            // a link that somebody has put there would lead to a file that is not ours to empty
            .custom_flags(OFlags::NOFOLLOW.bits() as i32)
            .open(&path)?;
        // macos deletes from /tmp what was not touched for three days
        file.set_modified(SystemTime::now())?;
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Some(file)),
            Err(Errno::WOULDBLOCK) => Ok(None),
            Err(e) => Err(e.into()),
        }
    };
    open().with_context(|| format!("lock {}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, Seek},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        path::PathBuf,
        sync::{Arc, atomic::AtomicUsize},
    };

    use super::*;

    /// a directory of this test alone
    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Dir {
            static SEQ: AtomicUsize = AtomicUsize::new(0);
            let (pid, n) = (std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed));
            let dir = std::env::temp_dir().join(format!("vr-testbed-{pid}-{n}"));
            std::fs::create_dir(&dir).unwrap();
            Dir(dir)
        }

        fn file(&self, name: &str, text: &str) -> PathBuf {
            let path = self.0.join(name);
            std::fs::write(&path, text).unwrap();
            path
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn profile(env_file: &Path) -> Profile<'_> {
        Profile {
            image: "image",
            platform: "linux/amd64",
            env_file,
            flags: vec!["--save".into(), String::new()],
        }
    }

    #[test]
    fn a_link_in_place_of_the_lock_is_refused() {
        let dir = Dir::new();
        let target = dir.file("target", "not ours");
        let link = dir.0.join("valkeyraft-backend-0.lock");
        std::os::unix::fs::symlink(&target, link).unwrap();
        assert!(try_lock(dir.0.to_str().unwrap(), 0).is_err());
    }

    #[test]
    fn docker_inherits_the_locked_file() {
        let dir = Dir::new();
        let contents = "profile hash";
        dir.file("valkeyraft-backend-0.lock", contents);
        let file = try_lock(dir.0.to_str().unwrap(), 0).unwrap().unwrap();
        let kept = Kept {
            addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            container: String::new(),
            identity: String::new(),
            docker: "cat".into(),
            file,
            args: Vec::new(),
            hash: String::new(),
            proved: AtomicBool::new(false),
        };
        assert_eq!(kept.docker([]).unwrap(), contents);
        assert_eq!(
            (&kept.file).stream_position().unwrap(),
            contents.len() as u64
        );
    }

    /// worktrees share the containers, so the path must not count, and a changed environment must
    #[test]
    fn a_container_is_known_by_the_content_of_the_environment() {
        let dir = Dir::new();
        let args = |name: &str, text: &str| profile(&dir.file(name, text)).args();
        let one = args("one", "# comment\nA=1\n").unwrap();
        assert_eq!(one, args("two", "A=1\n\n").unwrap());
        assert_ne!(one, args("two", "A=2\n").unwrap());
        assert!(one.contains(&"--env=A=1".into()), "{one:?}");
        assert_eq!(one[one.len() - 2..], ["--save", ""]);
        for bad in ["A=1\nHOME\n", "=1\n"] {
            let error = args("bad", bad).unwrap_err().to_string();
            assert!(error.contains("is not NAME=value"), "{error}");
        }
    }

    /// what listens on a port of the test's pool
    #[derive(Clone)]
    enum Server {
        /// answers what a lease asks, and has a new run id for every connection
        Valkey { identity: String },
        /// answers everything with a line that is no RESP
        Other,
    }

    /// a server on the port of a kept backend, and every command that reached it
    struct Listener {
        server: Arc<Mutex<Server>>,
        commands: Arc<Mutex<Vec<String>>>,
    }

    impl Listener {
        fn new(listener: TcpListener, server: Server) -> Listener {
            let server = Arc::new(Mutex::new(server));
            let commands = Arc::default();
            let this = Listener { server, commands };
            let (server, commands) = (this.server.clone(), this.commands.clone());
            // both threads end with the process of the test
            std::thread::spawn(move || {
                for (run, stream) in listener.incoming().enumerate() {
                    let (server, commands) = (server.clone(), commands.clone());
                    std::thread::spawn(move || {
                        let mut stream = stream.unwrap();
                        let mut input = BufReader::new(stream.try_clone().unwrap());
                        while let Some(words) = read_command(&mut input) {
                            let command = words.join(" ");
                            commands.lock().unwrap().push(command.clone());
                            let server = server.lock().unwrap().clone();
                            let Some(reply) = server.reply(run, &command) else {
                                return;
                            };
                            if stream.write_all(reply.as_bytes()).is_err() {
                                return;
                            }
                        }
                    });
                }
            });
            this
        }

        fn received(&self) -> Vec<String> {
            self.commands.lock().unwrap().clone()
        }

        fn assert_unhurt(&self) {
            for command in self.received() {
                let harmless = ["CLIENT SETINFO", "CONFIG GET", "INFO"];
                assert!(harmless.iter().any(|h| command.starts_with(h)), "{command}");
            }
        }
    }

    impl Server {
        /// none is the end of the process
        fn reply(&self, run: usize, command: &str) -> Option<String> {
            let Server::Valkey { identity } = self else {
                return Some("HTTP/1.1 400 Bad Request\r\n\r\n".into());
            };
            let bulk = |s: &str| format!("${}\r\n{s}\r\n", s.len());
            Some(match command.split_once(' ') {
                None => return None,
                Some(("SHUTDOWN", _)) => return None,
                Some(("CONFIG", "GET syslog-ident")) => {
                    format!("*2\r\n{}{}", bulk(IDENTITY), bulk(identity))
                }
                Some(("CONFIG", "GET save")) => format!("*2\r\n{}{}", bulk("save"), bulk("")),
                Some(("INFO", "server")) => bulk(&format!("# Server\r\nrun_id:{run}\r\n")),
                Some(("INFO", "keyspace")) => bulk("# Keyspace\r\n"),
                Some(_) => "+OK\r\n".into(),
            })
        }
    }

    fn read_command(input: &mut impl BufRead) -> Option<Vec<String>> {
        let mut line = || {
            let mut line = String::new();
            let read = input.read_line(&mut line).ok()?;
            (read > 0).then(|| line.trim_end().to_string())
        };
        let words = line()?.strip_prefix('*')?.parse().unwrap();
        // a length and a word that has no line end, for each
        (0..words).map(|_| line().and_then(|_| line())).collect()
    }

    /// two ports in a row
    fn ports() -> [TcpListener; 2] {
        loop {
            let first = TcpListener::bind("127.0.0.1:0").unwrap();
            let next = first.local_addr().unwrap().port().checked_add(1);
            if let Some(Ok(second)) = next.map(|port| TcpListener::bind(("127.0.0.1", port))) {
                return [first, second];
            }
        }
    }

    /// without docker: it finds no container and starts none
    fn pool<'a>(dir: &'a Dir, first: &TcpListener, backends: u16) -> Pool<'a> {
        Pool {
            name: "vr-testbed",
            first_port: first.local_addr().unwrap().port(),
            backends,
            lock_dir: dir.0.to_str().unwrap(),
            docker: "true",
        }
    }

    fn foreign() -> Server {
        Server::Valkey {
            identity: "valkey".into(),
        }
    }

    /// neither when nothing is known about the number, nor when the container that it is known to have
    /// is gone and its port is another server's
    #[test]
    fn a_server_that_is_not_ours_is_left_alone() {
        for (warm, server) in [
            (false, foreign()),
            (true, foreign()),
            (false, Server::Other),
            (true, Server::Other),
        ] {
            let dir = Dir::new();
            let env_file = dir.file("env", "A=1\n");
            let profile = profile(&env_file);
            let [port, _] = ports();
            let pool = pool(&dir, &port, 1);
            let addr = port.local_addr().unwrap().to_string();
            let listener = Listener::new(port, server);
            if warm {
                let hash = hash(&profile.args().unwrap());
                dir.file("valkeyraft-backend-0.lock", &hash);
            }
            let error = Kept::lease_in(&pool, &profile).err().unwrap();
            let error = format!("{error:#}");
            assert!(error.contains("all 1 kept backends are taken"), "{error}");
            assert!(error.contains(&format!("{addr} is taken")), "{error}");
            listener.assert_unhurt();
            // the first case asks nothing, the second whose server it is
            assert_eq!(listener.received().is_empty(), !warm);
        }
    }

    /// one container that somebody left under such a name does not stop every run on the host
    #[test]
    fn a_lease_goes_past_a_taken_name() {
        let dir = Dir::new();
        let env_file = dir.file("env", "A=1\n");
        let profile = profile(&env_file);
        let hash = hash(&profile.args().unwrap());
        let [first, second] = ports();
        let log = dir.0.join("log");
        let docker = format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\necho 'id '\n",
            log.display()
        );
        let docker = dir.file("docker", &docker);
        std::fs::set_permissions(&docker, PermissionsExt::from_mode(0o700)).unwrap();
        let pool = Pool {
            docker: docker.to_str().unwrap(),
            ..pool(&dir, &first, 2)
        };
        let addr = second.local_addr().unwrap().to_string();
        let identity = format!("vr-testbed-1-{hash}");
        let _own = Listener::new(second, Server::Valkey { identity });
        dir.file("valkeyraft-backend-1.lock", &hash);

        let kept = Kept::lease_in(&pool, &profile).unwrap();
        assert_eq!(kept.addr(), addr);
        let calls = std::fs::read_to_string(log).unwrap();
        assert_eq!(calls.lines().count(), 1, "{calls}");
        assert!(calls.starts_with("ps "), "{calls}");
    }

    /// the next number is taken instead. there the port changes hands during the lease
    #[test]
    fn a_lease_goes_past_a_taken_port_and_ends_only_its_own_process() {
        let dir = Dir::new();
        let env_file = dir.file("env", "A=1\n");
        let profile = profile(&env_file);
        let hash = hash(&profile.args().unwrap());
        let [first, second] = ports();
        let pool = pool(&dir, &first, 2);
        let addr = second.local_addr().unwrap().to_string();
        let stranger = Listener::new(first, foreign());
        let identity = format!("vr-testbed-1-{hash}");
        let own = Listener::new(second, Server::Valkey { identity });
        dir.file("valkeyraft-backend-0.lock", &hash);
        dir.file("valkeyraft-backend-1.lock", &hash);

        let kept = Kept::lease_in(&pool, &profile).unwrap();
        assert_eq!(kept.addr(), addr);
        stranger.assert_unhurt();
        let ended = || {
            own.received()
                .iter()
                .filter(|c| *c == "SHUTDOWN NOSAVE")
                .count()
        };
        assert_eq!(ended(), 1);
        kept.restart().unwrap();
        assert_eq!(ended(), 2);

        *own.server.lock().unwrap() = foreign();
        drop(kept);
        assert_eq!(ended(), 2, "the end of a lease");
        *own.server.lock().unwrap() = Server::Valkey {
            identity: format!("vr-testbed-1-{hash}"),
        };
        dir.file("valkeyraft-backend-1.lock", &hash);
        // a process that a test beside this one starts holds the dropped lease too, from its fork
        // to its exec, and a lease goes past a number that is held
        let kept = until(ANSWER, || Kept::lease_in(&pool, &profile)).unwrap();
        assert_eq!(ended(), 3);
        *own.server.lock().unwrap() = foreign();
        let error = format!("{:#}", kept.restart().unwrap_err());
        assert!(error.contains(&format!("{addr} is taken")), "{error}");
        let asked = own.received().len();
        drop(kept);
        assert_eq!(own.received().len(), asked, "nothing is sent any more");
        assert_eq!(ended(), 3);
    }
}
