use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::Path,
    process::Command,
    sync::OnceLock,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, anyhow, ensure};
use rustix::fs::{FlockOperation, flock};

use crate::{Kept, LastWill, Profile, kept::until, output};

// all worktrees on the host use the same locks
pub const LOCK_DIR: &str = "/tmp";
pub const HOST_LOCK: &str = "valkeyraft-e2e.lock";
pub const ALONE_LOCK: &str = "valkeyraft-e2e-alone.lock";
pub const ENV_FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/valkey.env");

const IMAGE: &str =
    "valkey/valkey:9.2.2@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91";
const PLATFORM: &str = "linux/amd64";

pub fn profile() -> Result<Profile<'static>> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/valkey.conf");
    let conf = std::fs::read_to_string(path).with_context(|| format!("read {path}"))?;
    Ok(Profile {
        image: IMAGE,
        platform: PLATFORM,
        env_file: Path::new(ENV_FILE),
        flags: valkey_flags(&conf),
    })
}

/// what a backend of the harness has in place of deploy/valkey.conf. the tests reach it through a port
/// that docker publishes on 127.0.0.1, as no socket passes the border of a docker machine; for valkey
/// such a client is not local
const HARNESS: [(&str, &str); 5] = [
    ("port", "6379"),
    ("unixsocket", ""),
    ("bind", "0.0.0.0"),
    ("protected-mode", "no"),
    ("enable-debug-command", "yes"),
];

/// valkey.conf directives as valkey-server command line flags, and after them those of HARNESS
pub fn valkey_flags(conf: &str) -> Vec<String> {
    let harness = HARNESS.map(|(key, value)| (key, value.to_string()));
    conf.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| {
            let (key, value) = l.split_once(char::is_whitespace).unwrap_or((l, ""));
            let value = value.trim();
            let value = value
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .unwrap_or(value);
            (key, value.to_string())
        })
        .filter(|(key, _)| !HARNESS.iter().any(|(own, _)| own == key))
        .chain(harness)
        .flat_map(|(key, value)| [format!("--{key}"), value])
        .collect()
}

fn lock(dir: &Path, name: &str, operation: FlockOperation) -> Result<File> {
    let path = dir.join(name);
    let file = OpenOptions::new().create(true).append(true).open(&path)?;
    // opening a file does not update its age in /tmp
    file.set_modified(SystemTime::now())?;
    flock(&file, operation).with_context(|| format!("lock {}", path.display()))?;
    Ok(file)
}

type Admission = OnceLock<Result<File, String>>;

fn admit<'a>(suite: &'a Admission, dir: &Path) -> Result<&'a File> {
    let acquire = || -> Result<File> {
        let _gate = lock(dir, ALONE_LOCK, FlockOperation::LockShared)?;
        lock(dir, HOST_LOCK, FlockOperation::LockShared)
    };
    suite
        .get_or_init(|| acquire().map_err(|e| format!("{e:#}")))
        .as_ref()
        .map_err(|e| anyhow!("{e}"))
}

fn admit_suite() -> Result<&'static File> {
    static SUITE: Admission = OnceLock::new();
    ensure!(
        std::env::var("VR_VALKEY_TEST").as_deref() == Ok("1"),
        "set VR_VALKEY_TEST=1"
    );
    // an admitted suite can take another backend while an Alone scenario waits
    admit(&SUITE, Path::new(LOCK_DIR))
}

/// a fresh backend for a docker suite; scenario callers already hold their host lock
pub fn lease() -> Result<Kept> {
    admit_suite()?;
    Kept::lease(&profile()?)
}

/// a private backend of a docker suite with caller-selected settings
pub struct Private {
    id: String,
    addr: String,
    _will: LastWill,
}

impl Private {
    pub fn create(name: &str, options: &[&str], flags: &[String]) -> Result<Self> {
        let mut args = vec!["--platform", PLATFORM, "--name", name];
        args.extend(options);
        args.extend([IMAGE, "valkey-server"]);
        args.extend(flags.iter().map(String::as_str));
        let host = admit_suite()?;
        let mut will = LastWill::new([host.try_clone()?, host.try_clone()?])?;
        let id = will.create(&args)?;
        Ok(Self {
            id,
            addr: String::new(),
            _will: will,
        })
    }

    pub fn start_created(mut self) -> Result<Self> {
        output(Command::new("docker").args(["start", &self.id]))?;
        let published = output(Command::new("docker").args(["port", &self.id, "6379/tcp"]))?;
        let addr: SocketAddr = published
            .lines()
            .next()
            .context("no mapped port")?
            .parse()?;
        until(Duration::from_secs(60), || {
            let timeout = Duration::from_millis(300);
            let mut stream = TcpStream::connect_timeout(&addr, timeout)?;
            stream.set_read_timeout(Some(timeout))?;
            stream.set_write_timeout(Some(timeout))?;
            stream.write_all(b"PING\r\n")?;
            let mut reply = [0; 7];
            stream.read_exact(&mut reply)?;
            ensure!(&reply == b"+PONG\r\n", "PING: {reply:?}");
            Ok(())
        })
        .with_context(|| format!("container {} not ready", self.id))?;
        self.addr = addr.to_string();
        Ok(self)
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }
}

impl Drop for Private {
    fn drop(&mut self) {
        // keep the test's original failure if docker cleanup fails
        let _ = output(Command::new("docker").args(["rm", "-f", "-v", &self.id]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::io::Errno;
    use std::{
        sync::{Arc, mpsc},
        thread,
    };

    #[test]
    fn a_suite_passes_admission_once_and_an_alone_turn_excludes_later_suites() {
        use FlockOperation::{LockExclusive, NonBlockingLockExclusive};

        let dir = std::env::temp_dir().join(format!("vr-suite-locks-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let first = Arc::new(Admission::new());
        let other = Admission::new();
        admit(&first, &dir).unwrap();
        admit(&other, &dir).unwrap();

        let gate = lock(&dir, ALONE_LOCK, LockExclusive).unwrap();
        let no_alone = lock(&dir, HOST_LOCK, NonBlockingLockExclusive).unwrap_err();
        assert_eq!(no_alone.downcast::<Errno>().unwrap(), Errno::WOULDBLOCK);

        let (ready, second) = mpsc::channel();
        let admitted = first.clone();
        let path = dir.clone();
        let second_backend = thread::spawn(move || {
            admit(&admitted, &path).unwrap();
            ready.send(()).unwrap();
        });
        second.recv_timeout(Duration::from_secs(3)).unwrap();
        second_backend.join().unwrap();

        let (ready, late) = mpsc::channel();
        let (starting, started) = mpsc::channel();
        let path = dir.clone();
        let later_suite = thread::spawn(move || {
            let suite = Admission::new();
            starting.send(()).unwrap();
            admit(&suite, &path).unwrap();
            ready.send(()).unwrap();
        });
        started.recv_timeout(Duration::from_secs(3)).unwrap();
        let assert_waiting = || {
            assert_eq!(
                late.recv_timeout(Duration::from_millis(50)),
                Err(mpsc::RecvTimeoutError::Timeout)
            );
        };
        assert_waiting();
        drop(first);
        drop(other);
        // a process that a test beside this one starts holds the dropped locks too, from its fork
        // to its exec
        let alone = until(Duration::from_secs(3), || {
            lock(&dir, HOST_LOCK, NonBlockingLockExclusive)
        })
        .unwrap();
        assert_waiting();
        drop(alone);
        drop(gate);
        late.recv_timeout(Duration::from_secs(3)).unwrap();
        later_suite.join().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
